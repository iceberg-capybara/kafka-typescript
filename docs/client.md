# TypeScript client

Use `KafkaClient` to send and read records, manage consumers, and administer a
Kafka cluster. The [quickstart](../README.md#quickstart) runs the client and
broker from this checkout.

On this page

- [Connect to a broker](#connect-to-a-broker)
- [Produce records](#produce-records)
- [Consume records](#consume-records)
- [Write a transaction](#write-a-transaction)
- [Manage topics and groups](#manage-topics-and-groups)

## Connect to a broker

Use Node.js 22.15 or later. Install the v0.2.0 release archive:

```sh
npm install https://github.com/iceberg-capybara/kafka-typescript/releases/download/v0.2.0/kafka-typescript-0.2.0.tgz
```

To install from this checkout, run `npm ci` and `npm pack` here. Then install
the archive created by `npm pack` in your application:

```sh
npm install /path/to/kafka-typescript-0.2.0.tgz
```

Give the client one or more broker addresses to bootstrap. The client
discovers partition leaders and group coordinators from the cluster.
Metadata refresh uses bootstrap and known broker connections, and the client
refreshes full metadata every 30 seconds by default. Set
`metadataRefreshIntervalMs: 0` to disable periodic refresh; explicit
topic-scoped refreshes retain metadata for other cached topics.

```js
import { KafkaClient } from 'kafka-typescript/client';

const kafka = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  clientId: 'orders-app',
});

await kafka.connect(); // Optional: send() and poll() connect as needed.
```

Use this client for the examples below. Call `kafka.disconnect()` when the
application shuts down. Close each consumer before disconnecting the client.
The client supports TLS and SASL PLAIN, SCRAM-SHA-256, and SCRAM-SHA-512.
[Set up TLS and SCRAM](security.md)

## Produce records

Use the `kafka` client from the previous example and disconnect after your
last operation. On a broker that requires explicit topic creation, create
the topic before sending.
[Create a topic](#manage-topics-and-groups)

```js
const results = await kafka.send({
  topic: 'orders',
  messages: [{
    key: 'order-42',
    value: JSON.stringify({ status: 'created' }),
  }],
});

for (const { partition, baseOffset } of results) {
  console.log(partition, baseOffset?.toString() ?? 'offset unavailable');
}
```

An idempotent retry can be acknowledged without the original batch offset
metadata. In that case, `baseOffset` is `null`.

Keys and values can be strings, bytes, or `null`. Use the same key to route
records to the same partition while the partition count stays fixed. Pass
`partition` on a message to select a partition explicitly. A keyed record
with a null value is a tombstone on a compacted topic.

By default, `send()` uses `acks: -1`, which waits for the broker's
replication acknowledgement. Configure `idempotent: true` on `KafkaClient`
to let the broker recognize retries of the same batch.
The client connects through its bootstrap brokers, refreshes metadata, and
retries eligible transient transport and Produce errors until the
`deliveryTimeoutMs` deadline, which defaults to 120 seconds and can be set on
`KafkaClient`. Each broker request remains bounded by `requestTimeoutMs` and
the remaining delivery time. Idempotent Produce also reuses the same producer
sequence when retrying a batch.

Set `compression` on `KafkaClient` to `gzip`, `snappy`, `lz4`, or `zstd` to
compress produced record batches. The default `none` sends uncompressed
batches.

`batchSizeBytes` defaults to `16 KiB`; a partition batch flushes as soon as its
estimated size reaches that threshold. Set `lingerMs` to hold smaller batches
briefly and combine compatible `send()` calls into one Produce request. The
default `5 ms` matches Apache Kafka 4.0. Set `lingerMs: 0` to send each call
immediately. With linger enabled, `send()` resolves when its buffered records
are acknowledged; call `flush()` to send queued records immediately.
Calls with different topics, acknowledgement settings, or timeouts are sent
in separate requests.

## Consume records

A consumer group shares partitions among its members and stores progress per
partition. Use the same `groupId` across workers that share the work. Use
a different group ID for an independent reader.

```js
const consumer = kafka.consumer({
  groupId: 'orders-reader',
  autoOffsetReset: 'earliest',
});

try {
  consumer.subscribe(['orders']);
  const decoder = new TextDecoder();

  for (const record of await consumer.poll()) {
    const value = record.value === null ? null : decoder.decode(record.value);
    console.log(record.topic, record.partition, record.offset.toString(), value);
  }

  await consumer.commit();
} finally {
  await consumer.close();
}
```

The consumer reads uncompressed, gzip, Snappy, LZ4, and Zstandard batches.
Call `poll()` repeatedly in a long-running worker. It can return an empty
array. Save the batch's work before calling `commit()`. The commit saves the
next position for each assigned partition. If the process restarts before the
commit, Kafka can deliver those records again. Close the consumer before
disconnecting its client to complete its group lifecycle cleanly.
Use `consumer.records({ signal })` to iterate records one at a time. Aborting
the signal cancels a pending broker request and stops the next poll. If a Fetch
response has already arrived, the current records are still delivered. The
consumer remains open, so close it when the worker stops.

Set `autoCommitIntervalMs` to opt into automatic offset commits. The default is
disabled. When the interval has elapsed, the consumer commits its current
positions at the start of a later `poll()`. Finish processing the previous
poll's records before polling again; with `records()`, consume the returned
records before requesting the next item. Manual `commit()` remains available.
When Fetch encounters a transient network, leader, epoch, or topic ID error,
`poll()` refreshes metadata and retries that Fetch once.

Use `seek({ topic, partition }, offset, leaderEpoch?)` to set the next position
for an assigned partition. Outside a rebalance callback, the seek runs between
polls; inside a callback, it takes effect for that partition immediately.
`pause(partitions)` and `resume(partitions)` control which assigned partitions
subsequent polls fetch.

Pass explicit positions to `commit()` when processing partitions at different
rates:

```js
await consumer.commit([
  { topic: 'orders', partition: 0, offset: 42n, leaderEpoch: 3 },
]);
```

Each committed offset is the next record position to consume, and each entry
must identify a currently assigned partition. Explicit commits can include
`leaderEpoch` and `metadata`; the no-argument `commit()` continues to save the
consumer's current position for every assigned partition.

The default `autoOffsetReset` is `'latest'`. Use `'earliest'` to start from
the first retained record when the group has no usable committed offset.
Set `isolationLevel: 'read_committed'` to hide records from uncommitted and
aborted transactions.

### Choose a group protocol

| Setting | Who assigns partitions |
| --- | --- |
| `groupProtocol: 'classic'` (default) | The elected group member |
| `groupProtocol: 'consumer'` | The broker's group coordinator |

Both group protocols support static membership with `groupInstanceId`. With
the classic protocol, the coordinator keeps a static member registered
through `close()`, so the same instance ID can resume its membership before
`sessionTimeoutMs` expires. The consumer protocol also supports rack hints
with `rackId` and an optional `groupRemoteAssignor`. The broker sets heartbeat
and session timing. Use `consumer.subscribePattern('orders-.*')` with the
consumer protocol and ConsumerGroupHeartbeat v1 to subscribe to complete topic
names matching an RE2 pattern. Call `subscribe(topics)` to switch back to an
explicit topic list.

Pass a `rebalanceListener` to `kafka.consumer()` to run async work as
assignments change. `onPartitionsRevoked(partitions)` runs while the previous
assignment and positions are available, so it can await `consumer.commit()`.
`onPartitionsAssigned(partitions)` runs after the new assignment is installed.
`onPartitionsLost(partitions)` reports ownership that expired or was fenced;
use it to clear local state without committing those offsets. The callbacks
receive the partitions affected by each event. Assignment changes and their
callbacks are delivered during `poll()`, so rebalance work runs on the same
consumer flow as record processing.

Use `shareGroupHeartbeat()` and `describeShareGroups()` to manage share group
membership and inspect its state. Use `streamsGroupHeartbeat()` and
`describeStreamsGroups()` to manage Streams group metadata and task assignments.
[Group protocol details](protocol.md#modern-consumer-groups)

## Write a transaction

Configure a stable `transactionalId` for each logical producer. The broker
uses it to fence an older producer when another takes over the ID.

```js
import { KafkaClient } from 'kafka-typescript/client';

const producer = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  transactionalId: 'order-writer',
});

try {
  await producer.connect();
  producer.beginTransaction();

  try {
    await producer.send({
      topic: 'orders',
      messages: [{ key: 'order-43', value: 'Order created' }],
    });
  } catch (error) {
    await producer.abortTransaction();
    throw error;
  }

  await producer.commitTransaction();
} finally {
  producer.disconnect();
}
```

When consuming and producing in the same operation, call
`sendOffsetsToTransaction(groupId, offsets, groupMetadata)` before committing
the transaction. Each offset is the next input position to read. For an
active member, pass its generation or member epoch and member ID as
`KafkaTransactionalGroupMetadata` so the broker can validate membership.

For two-phase commit, set `transaction2PcEnabled: true` on
`KafkaBrokerServer` and `enable2Pc: true` on `KafkaClient`. This mode uses
InitProducerId v6 and a non-expiring transaction timeout.
[Transaction protocol details](protocol.md#transactions)

## Manage topics and groups

Create a topic with an explicit partition count and replication factor.

```js
const result = await kafka.admin.topics.createTopics({
  topics: [{ name: 'orders', numPartitions: 3, replicationFactor: 1 }],
});

for (const topic of result.topics) {
  if (topic.errorCode !== 0) {
    throw new Error(`CreateTopics failed for ${topic.name} (${topic.errorCode})`);
  }
}
```

| Task | Methods |
| --- | --- |
| Inspect topics or paginate partition metadata | `fetchMetadata()`, `admin.topics.describeTopicPartitions()` |
| Fetch each partition's low and high offsets | `admin.topics.fetchOffsetBounds(topic)` |
| Add partitions or delete topics | `admin.topics.createPartitions()`, `admin.topics.deleteTopics()` |
| Inspect or update topic settings | `admin.configs.describeConfigs()`, `admin.configs.incrementalAlterConfigs()`, `admin.configs.alterConfigs()` |
| Find and inspect groups | `admin.groups.listGroups()`, `admin.groups.describeGroups()`, `admin.groups.describeConsumerGroups()` |
| Remove inactive groups or selected offsets | `admin.groups.deleteGroups()`, `admin.groups.deleteOffsets()` |
| Inspect producers and transactions | `admin.topics.describeProducers()`, `admin.transactions.describeTransactions()`, `admin.transactions.listTransactions()` |

Topic changes report a result for each requested topic. Use
`validateOnly: true` on topic creation or partition expansion to check the
request before applying it.

`deleteRecords()` advances the first readable offset on a partition. Pass
`-1n` to advance it to the current high watermark. Each result includes the
partition's low watermark. [Offset behavior](protocol.md#offsets-and-deletion)

After the final client operation, call `kafka.disconnect()`. Close consumers
first so they can finish their group lifecycle.
