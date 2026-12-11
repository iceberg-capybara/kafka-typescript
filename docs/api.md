# TypeScript API reference

The package root provides the client, consumer, broker, security, and error APIs
from `kafka-typescript`. Advanced storage and wire-protocol APIs have dedicated
entry points at `kafka-typescript/storage` and `kafka-typescript/protocol`.

```ts
import { KafkaBrokerServer, KafkaClient, type KafkaAdminClient } from 'kafka-typescript';
```

For producer and consumer applications, import the client API from
`kafka-typescript/client`:

```ts
import { KafkaClient, KafkaConsumer } from 'kafka-typescript/client';
```

The `client` entry point groups client classes, their option and result types,
SASL options, and client-facing error classes. Use the storage entry point for
direct log-manager and partition-log access.

Manage Kafka Connect workers from `kafka-typescript/connect` with
`KafkaConnectRestClient`. It exposes typed connector, task, plugin validation,
topic, and source offset operations over the worker's HTTP REST API. See the
[Kafka Connect guide](connect.md) for examples.

## Client

### `KafkaClient`

Create a client with one or more broker or controller bootstrap addresses:

```ts
const kafka = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  clientId: 'orders-app',
});
```

`KafkaClientOptions` also configures connection, request, and Produce delivery
timeouts, the metadata refresh interval, frame size, compression, producer
batching, idempotence, transactions, TLS, and SASL. The Produce delivery
timeout defaults to 120 seconds. Metadata refresh runs every 30 seconds by
default; set `metadataRefreshIntervalMs: 0` to disable it.
Set `onLog(event)` to receive structured client warnings when periodic metadata
refreshes fail. The client reports once during a continuous failure period and
resumes reporting after metadata refresh succeeds. Client warnings flow through
the supplied callback, so applications can direct them to their logging system.
Set `onRequest(event)` to collect per-request API key and version, request and
response body sizes, elapsed time, outcome, and failure details for client-side
metrics.
The client exposes `connected`, `apiVersions`, and `metadataSnapshot` state.

| Capability | Methods |
| --- | --- |
| Lifecycle and records | `connect()`, `disconnect()`, `send()`, `flush()` |
| Consumers | `consumer(options)` |
| Metadata | `fetchMetadata()` |
| Producer transactions | `beginTransaction()`, `sendOffsetsToTransaction()`, `commitTransaction()`, `abortTransaction()` |
| Topic administration | `admin.topics.*` for topic creation, partition changes, metadata, records, producers, replicas, and leader assignment |
| Group administration | `admin.groups.*` for listing, descriptions, deletion, offsets, and consumer, share, and streams group protocols |
| Security | `admin.security.*` for ACLs, SCRAM credentials, and delegation tokens |
| Cluster administration | `admin.cluster.*` for metadata quorum, voters, broker and controller lifecycle, cluster descriptions, and feature updates |
| Configurations and quotas | `admin.configs.*` and `admin.quotas.*` |
| Telemetry | `admin.telemetry.*` |

Common signatures:

```ts
class KafkaClient {
  constructor(options: KafkaClientOptions);
  readonly connected: boolean;
  readonly apiVersions: readonly KafkaApiVersion[];
  readonly metadataSnapshot: KafkaMetadata | undefined;
  readonly admin: KafkaAdminClient;

  consumer(options: KafkaConsumerOptions): KafkaConsumer;
  connect(): Promise<void>;
  disconnect(): void;
  fetchMetadata(
    topics?: readonly KafkaMetadataTopicInput[],
    requestTimeoutMs?: number,
  ): Promise<KafkaMetadata>;
  send(options: KafkaSendOptions): Promise<readonly KafkaRecordMetadata[]>;
  flush(): Promise<void>;
  beginTransaction(): void;
  sendOffsetsToTransaction(
    groupId: string,
    offsets: readonly KafkaTransactionalOffset[],
    groupMetadata?: KafkaTransactionalGroupMetadata,
  ): Promise<void>;
  commitTransaction(): Promise<void>;
  abortTransaction(): Promise<void>;
}
```

`KafkaClientOptions.batchSizeBytes` defaults to 16 KiB. The producer flushes a
partition batch when its estimated size reaches this threshold; smaller batches
wait up to `lingerMs` (5 ms by default). `maxFrameBytes` remains the request-size
limit.

Administrative operations are grouped by area. For example, create a topic
with `kafka.admin.topics.createTopics(options)` and inspect a group with
`kafka.admin.groups.describeGroups(options)`. `KafkaAdminClient` is available
as a type when an application accepts the admin surface separately. The
following signatures show its topic, group, security, and cluster namespaces.
They include operations that inspect and change cluster resources. Option and
response types come from the client and protocol entry points.

```ts
type KafkaAdminClient = Readonly<{
  topics: Readonly<{
    fetchOffsetBounds(topic: string): Promise<readonly KafkaOffsetBounds[]>;
    describeTopicPartitions(request?: KafkaDescribeTopicPartitionsRequest): Promise<KafkaDescribeTopicPartitionsResponse>;
    describeProducers(request: KafkaDescribeProducersRequest): Promise<KafkaDescribeProducersResponse>;
    describeLogDirs(request?: KafkaDescribeLogDirsOptions): Promise<readonly KafkaDescribeLogDirsBrokerResponse[]>;
    alterReplicaLogDirs(request: KafkaAlterReplicaLogDirsOptions): Promise<readonly KafkaAlterReplicaLogDirsBrokerResponse[]>;
    electLeaders(request?: KafkaElectLeadersOptions): Promise<KafkaElectLeadersResponse>;
    alterPartitionReassignments(request: KafkaAlterPartitionReassignmentsOptions): Promise<KafkaAlterPartitionReassignmentsResponse>;
    listPartitionReassignments(request?: KafkaListPartitionReassignmentsOptions): Promise<KafkaListPartitionReassignmentsResponse>;
    deleteRecords(options: KafkaDeleteRecordsOptions): Promise<readonly KafkaDeleteRecordsResult[]>;
    createTopics(options: KafkaCreateTopicsOptions): Promise<KafkaCreateTopicsResponse>;
    createPartitions(options: KafkaCreatePartitionsOptions): Promise<KafkaCreatePartitionsResponse>;
    deleteTopics(options: KafkaDeleteTopicsOptions): Promise<KafkaDeleteTopicsResponse>;
  }>;
  transactions: Readonly<{
    describeTransactions(request: KafkaDescribeTransactionsOptions): Promise<KafkaDescribeTransactionsResponse>;
    listTransactions(request?: KafkaListTransactionsOptions): Promise<KafkaListTransactionsResponse>;
  }>;
  cluster: Readonly<{
    describeMetadataQuorum(): Promise<KafkaDescribeQuorumResponse>;
    addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<import('kafka-typescript/protocol').KafkaRaftVoterResponse>;
    removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<import('kafka-typescript/protocol').KafkaRaftVoterResponse>;
    unregisterBroker(brokerId: number): Promise<void>;
    registerController(request: KafkaControllerRegistrationRequest): Promise<void>;
    unregisterController(controllerId: number): Promise<void>;
    describeCluster(request?: KafkaDescribeClusterRequest): Promise<KafkaDescribeClusterResponse>;
    updateFeatures(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse>;
  }>;
  security: Readonly<{
    describeAcls(filter: KafkaAclFilter): Promise<KafkaDescribeAclsResponse>;
    createAcls(options: KafkaCreateAclsOptions): Promise<KafkaCreateAclsResponse>;
    deleteAcls(options: KafkaDeleteAclsOptions): Promise<KafkaDeleteAclsResponse>;
    describeUserScramCredentials(users?: readonly string[]): Promise<KafkaDescribeUserScramCredentialsResponse>;
    alterUserScramCredentials(options: KafkaAlterUserScramCredentialsOptions): Promise<KafkaAlterUserScramCredentialsResponse>;
    createDelegationToken(request: KafkaCreateDelegationTokenRequest): Promise<KafkaCreateDelegationTokenResponse>;
    renewDelegationToken(request: KafkaRenewDelegationTokenRequest): Promise<KafkaRenewDelegationTokenResponse>;
    expireDelegationToken(request: KafkaExpireDelegationTokenRequest): Promise<KafkaExpireDelegationTokenResponse>;
    describeDelegationTokens(request?: KafkaDescribeDelegationTokenRequest): Promise<KafkaDescribeDelegationTokenResponse>;
  }>;
  quotas: Readonly<{
    describeClientQuotas(request: KafkaDescribeClientQuotasRequest): Promise<KafkaDescribeClientQuotasResponse>;
    alterClientQuotas(request: KafkaAlterClientQuotasRequest): Promise<KafkaAlterClientQuotasResponse>;
  }>;
  groups: Readonly<{
    listGroups(options?: KafkaListGroupsOptions): Promise<readonly KafkaListedGroup[]>;
    consumerGroupHeartbeat(request: KafkaConsumerGroupHeartbeatRequest): Promise<KafkaConsumerGroupHeartbeatResponse>;
    shareGroupHeartbeat(request: KafkaShareGroupHeartbeatRequest): Promise<KafkaShareGroupHeartbeatResponse>;
    streamsGroupHeartbeat(request: KafkaStreamsGroupHeartbeatRequest): Promise<KafkaStreamsGroupHeartbeatResponse>;
    streamsGroupTopologyDescriptionUpdate(request: KafkaStreamsGroupTopologyDescriptionUpdateRequest): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse>;
    describeShareGroups(options: KafkaShareGroupDescribeRequest): Promise<readonly KafkaDescribedShareGroup[]>;
    alterShareGroupOffsets(request: KafkaAlterShareGroupOffsetsRequest): Promise<KafkaAlterShareGroupOffsetsResponse>;
    deleteShareGroupOffsets(request: KafkaDeleteShareGroupOffsetsRequest): Promise<KafkaDeleteShareGroupOffsetsResponse>;
    describeGroups(options: KafkaDescribeGroupsOptions): Promise<readonly KafkaDescribedGroup[]>;
    describeConsumerGroups(options: KafkaDescribeConsumerGroupsOptions): Promise<readonly KafkaDescribedConsumerGroup[]>;
    describeStreamsGroups(options: KafkaDescribeStreamsGroupsOptions): Promise<readonly KafkaStreamsGroupDescribedGroup[]>;
    deleteGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]>;
    deleteOffsets(options: KafkaDeleteOffsetsOptions): Promise<KafkaOffsetDeleteResponse>;
  }>;
  configs: Readonly<{
    listConfigResources(request?: KafkaListConfigResourcesRequest): Promise<KafkaListConfigResourcesResponse>;
    describeConfigs(options: KafkaDescribeConfigsOptions): Promise<KafkaDescribeConfigsResponse>;
    incrementalAlterConfigs(options: KafkaIncrementalAlterConfigsOptions): Promise<KafkaIncrementalAlterConfigsResponse>;
    alterConfigs(options: KafkaAlterConfigsOptions): Promise<KafkaAlterConfigsResponse>;
  }>;
  telemetry: Readonly<{
    getSubscriptions(request: KafkaGetTelemetrySubscriptionsRequest): Promise<KafkaGetTelemetrySubscriptionsResponse>;
    push(request: KafkaPushTelemetryRequest): Promise<KafkaPushTelemetryResponse>;
  }>;
}>;
```

See the [client guide](client.md) for producer, consumer, transaction, topic,
group, and cluster administration examples.

### `KafkaConsumer`

Create a consumer with `kafka.consumer(options)`. The consumer API includes
`subscribe()`, `subscribePattern()`, `poll()`, `records()`, `seek()`, `pause()`,
`resume()`, `commit()`, and `close()`. Read `assignment` to inspect the current
partition assignment.

`KafkaConsumerOptions` selects the group ID and protocol, offset reset policy,
fetch behavior, isolation level, static membership, rebalance callbacks, and an
optional auto-commit interval. Auto-commit is disabled unless
`autoCommitIntervalMs` is set. `KafkaConsumerPollOptions` carries an optional
`AbortSignal` for polling and record iteration.
`KafkaConsumerRecord` describes returned records. `KafkaConsumerOffsetCommit`
describes an explicit next offset, optional leader epoch, and metadata for one
assigned partition.

```ts
class KafkaConsumer {
  readonly assignment: readonly KafkaConsumerPartition[];
  subscribe(topics: readonly string[]): void;
  subscribePattern(pattern: string): void;
  poll(options?: KafkaConsumerPollOptions): Promise<readonly KafkaConsumerRecord[]>;
  records(options?: KafkaConsumerPollOptions): AsyncGenerator<KafkaConsumerRecord>;
  commit(offsets?: readonly KafkaConsumerOffsetCommit[]): Promise<void>;
  seek(partition: KafkaConsumerPartition, offset: bigint, leaderEpoch?: number): Promise<void>;
  pause(partitions: readonly KafkaConsumerPartition[]): void;
  resume(partitions: readonly KafkaConsumerPartition[]): void;
  close(): Promise<void>;
}
```

See [Consume records](client.md#consume-records) for a complete polling example
and the commit and seek APIs.

## Broker

### `KafkaBrokerServer`

Create an embedded broker with `KafkaBrokerServerOptions`, then call
`start()` to receive its `KafkaBrokerServerAddress` and `close()` to complete
its shutdown lifecycle. The required `logDirectory` identifies the formatted
storage directory. Options cover listeners, cluster membership, storage,
replication, quotas, telemetry, TLS, SASL, ACLs, and resource limits.
Set `groupInitialRebalanceDelayMs` to tune the classic consumer group's initial
rebalance delay; it defaults to 3 seconds.
Set `onRequest(event)` to receive request API key and version, listener, request
payload bytes, elapsed request duration, throttle time, encoded response size,
dispatch status, and any failure cause. Use the events for request counters,
latency distributions, and traffic volume in your metrics backend.
Set `onLog(event)` to receive structured broker, storage, and replica warnings
with their level, component, message, and cause. Replica fetch failures are
reported once per continuous failure period and are reported again after the
worker recovers.
The default broker warning destination is the console.

```ts
class KafkaBrokerServer {
  constructor(options: KafkaBrokerServerOptions);
  readonly address: KafkaBrokerServerAddress | undefined;
  readonly controllerAddress: KafkaBrokerServerAddress | undefined;
  start(): Promise<KafkaBrokerServerAddress>;
  close(): Promise<void>;
}
```

See the [broker guide](broker.md) for storage setup, multi-node configuration,
security, and embedded startup examples.

## Advanced entry points

The storage and protocol entry points group the lower-level APIs for applications
that manage Kafka data or work directly with wire messages:

| Area | Main exports |
| --- | --- |
| Storage setup | `formatKafkaStorage()`, `generateKafkaUuid()` from the root or storage entry point |
| Log management | `KafkaLogManager`, `KafkaPartitionLog` from `kafka-typescript/storage` |
| Protocol codecs | `KafkaDecoder`, `KafkaEncoder`, and API codecs from `kafka-typescript/protocol` |
| Access control | `KafkaAclAuthorizer` and ACL constants and validators from the root |

The `kafka-typescript/protocol` entry point exposes the wire-protocol codecs,
API version tables, request and response types, and constants. The
[protocol guide](protocol.md) documents API versions, wire behavior,
controller quorum, replica administration, and storage recovery.

## Errors

`KafkaBrokerError` carries the Kafka error code and optional topic and
partition context. `KafkaProtocolError` describes invalid Kafka requests or
messages. `KafkaTransportError` describes connection and transport failures.

Core client, broker, configuration, and error types are exported from the package
root for TypeScript imports. Storage and protocol types are available from their
matching entry points.
