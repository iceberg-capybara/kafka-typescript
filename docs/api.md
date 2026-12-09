# TypeScript API reference

The package root provides the supported client, broker, storage, and error APIs
from `kafka-typescript`. Import wire-protocol codecs and constants from
`kafka-typescript/protocol`.

```ts
import { KafkaBrokerServer, KafkaClient } from 'kafka-typescript';
```

For producer and consumer applications, import the client API from
`kafka-typescript/client`:

```ts
import { KafkaClient, KafkaConsumer } from 'kafka-typescript/client';
```

The root entry point continues to expose the full package API. The `client`
entry point groups client classes, their option and result types, SASL options,
and client-facing error classes.

## Client

### `KafkaClient`

Create a client with one or more broker or controller bootstrap addresses:

```ts
const kafka = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  clientId: 'orders-app',
});
```

`KafkaClientOptions` also configures connection and request timeouts, frame
size, compression, producer batching, idempotence, transactions, TLS, and SASL.
The client exposes `connected`, `apiVersions`, and `metadataSnapshot` state.

| Capability | Methods |
| --- | --- |
| Lifecycle and records | `connect()`, `disconnect()`, `send()`, `flush()` |
| Consumers | `consumer(options)` |
| Metadata | `fetchMetadata()`, `describeTopicPartitions()`, `describeCluster()` |
| Producer and replica inspection | `describeProducers()`, `describeLogDirs()` |
| Topics and offsets | `createTopics()`, `createPartitions()`, `deleteTopics()`, `deleteRecords()`, `deleteOffsets()` |
| Transactions | `beginTransaction()`, `sendOffsetsToTransaction()`, `commitTransaction()`, `abortTransaction()` |
| Groups | `listGroups()`, `describeGroups()`, `describeConsumerGroups()`, `describeStreamsGroups()`, `describeShareGroups()`, `deleteGroups()` |
| Group membership and state | `consumerGroupHeartbeat()`, `shareGroupHeartbeat()`, `streamsGroupHeartbeat()`, `streamsGroupTopologyDescriptionUpdate()` |
| Security and quotas | `describeAcls()`, `createAcls()`, `deleteAcls()`, `describeClientQuotas()`, `alterClientQuotas()`, SCRAM credential and delegation token methods |
| Cluster control | `describeMetadataQuorum()`, `addRaftVoter()`, `removeRaftVoter()`, `electLeaders()`, `alterPartitionReassignments()`, `listPartitionReassignments()` |

See the [client guide](client.md) for producer, consumer, transaction, topic,
group, and cluster administration examples.

### `KafkaConsumer`

Create a consumer with `kafka.consumer(options)`. The consumer API includes
`subscribe()`, `subscribePattern()`, `poll()`, `seek()`, `pause()`, `resume()`,
`commit()`, and `close()`. Read `assignment` to inspect the current partition
assignment.

`KafkaConsumerOptions` selects the group ID and protocol, offset reset policy,
fetch behavior, isolation level, static membership, and rebalance callbacks.
`KafkaConsumerRecord` describes returned records. `KafkaConsumerOffsetCommit`
describes an explicit next offset, optional leader epoch, and metadata for one
assigned partition.

See [Consume records](client.md#consume-records) for a complete polling example
and the commit and seek APIs.

## Broker

### `KafkaBrokerServer`

Create an embedded broker with `KafkaBrokerServerOptions`, then call
`start()` to receive its `KafkaBrokerServerAddress` and `close()` to complete
its shutdown lifecycle. The required `logDirectory` identifies the formatted
storage directory. Options cover listeners, cluster membership, storage,
replication, quotas, telemetry, TLS, SASL, ACLs, and resource limits.
Set `onRequest(event)` to receive request API key and version, listener, elapsed
request duration, throttle time, encoded response size, and dispatch status.
Set `onLog(event)` to receive structured storage warnings with their level,
component, message, and cause. The default warning destination is the console.

See the [broker guide](broker.md) for storage setup, multi-node configuration,
security, and embedded startup examples.

## Storage and protocol

The root also exposes storage and connection building blocks for applications
that manage Kafka data directly:

| Area | Main exports |
| --- | --- |
| Storage setup | `formatKafkaStorage()`, `generateKafkaUuid()` |
| Log management | `KafkaLogManager`, `KafkaPartitionLog` |
| Broker connections | `KafkaConnection` |
| Access control | `KafkaAclAuthorizer` and ACL constants and validators |

The `kafka-typescript/protocol` entry point exposes the wire-protocol codecs,
API version tables, request and response types, and constants. The
[protocol guide](protocol.md) documents API versions, wire behavior,
controller quorum, replica administration, and storage recovery.

## Errors

`KafkaBrokerError` carries the Kafka error code and optional topic and
partition context. `KafkaProtocolError` describes invalid Kafka requests or
messages. `KafkaTransportError` describes connection and transport failures.

The main class, option, request, response, record, and error types are exported
from the package root for TypeScript imports.
