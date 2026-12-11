# Run a broker

The [local quickstart](../README.md#quickstart) starts one broker and one
KRaft controller in the same process. The broker serves client requests and
stores records. The controller manages topics, replicas, and cluster metadata.
Use this setup for local development, then follow the multi-node guide to run
brokers and controllers across a cluster.

On this page

- [Configure listeners and storage](#configure-listeners-and-storage)
- [Start a multi-node cluster](#start-a-multi-node-cluster)
- [Set retention and broker defaults](#set-retention-and-broker-defaults)
- [Start a broker from TypeScript](#start-a-broker-from-typescript)
- [Inspect a running broker](#inspect-a-running-broker)

## Configure listeners and storage

Use `kafka-storage format` once per node, with a shared cluster ID, a unique
node ID, and an empty data directory. It writes `meta.properties` and a KRaft
bootstrap snapshot. Start the broker with the same node ID and directories.
On restart, reuse those directories to recover metadata and records.

| Setting | CLI option | Environment variable |
| --- | --- | --- |
| Node ID | `--node-id` | `KAFKA_NODE_ID` |
| Data directory | `--log-dir` | `KAFKA_LOG_DIR` |
| Broker bind address | `--host` | `KAFKA_HOST` |
| Broker port | `--port` | `KAFKA_PORT` |
| Broker hostname returned in metadata | `--advertised-host` | `KAFKA_ADVERTISED_HOST` |
| Controller bind address | `--controller-bind-host` | `KAFKA_CONTROLLER_BIND_HOST` |

The broker and controller bind to `127.0.0.1` by default. Broker clients use
port 9092. To accept connections from other hosts, bind the broker to an
address clients can reach, then enable SASL or mutual TLS. For mutual TLS,
provide a `tlsClientPrincipalMapper` to map each certificate to an ACL
principal. The controller always uses mutual TLS, including on loopback.

Storage formatting saves the controller endpoint. By default it is
`127.0.0.1:9093` with listener name `CONTROLLER`. Set `--controller-host`,
`--controller-port`, and `--controller-listener` to save the endpoint that
cluster peers can reach. Set the broker's advertised hostname to an address
that clients can reach. [Configure TLS](security.md#encrypt-connections-with-tls)

For a multi-node cluster, bind the controller listener to a peer-reachable
address with `--controller-bind-host` and configure controller mutual TLS with
`--controller-tls-cert-file`, `--controller-tls-key-file`, and
`--controller-tls-ca-file`. Peer certificate common names become `User:<CN>`
principals; a TypeScript server can provide a custom
`controllerTlsClientPrincipalMapper`.

Repeat `--log-dir` in the same order when formatting and starting a node
with multiple data directories. The first directory holds the metadata log.
The broker allocates partition logs across the configured directories.

## Start a multi-node cluster

1. Generate a shared cluster ID with `kafka-storage random-uuid`. Generate a
   separate UUID for each initial controller's directory ID.
2. Format each node with its own `--node-id`, `--controller-host`, and
   `--controller-port`. Repeat
   `--controller-voter nodeId,directoryId,host,port` for every initial voter.
   Use the same voter list on every node.
3. Start each broker with the same broker endpoint list. For example, use
   `--broker 1,kafka-1,9092 --broker 2,kafka-2,9092` on both nodes.
   `KAFKA_BROKERS` accepts the same entries separated by semicolons.
4. Set `--default-replication-factor` to the replica count for newly created
   topics. Topic creation can also supply a replication factor or explicit
   partition assignments.

To join an existing quorum as a controller observer, format the node with its
own identity and endpoint and the existing voter list. Use the directory ID
printed by the formatter to add it after it catches up.
[Inspect and change the quorum](protocol.md#controller-quorum)

The first assigned replica starts as partition leader. Followers fetch from
that leader and reconcile leader epochs when Fetch v12 or later is available.
The controller commits changes to the in-sync replica set (ISR). The default
lag threshold is 30 seconds. Set `--replica-lag-time-max-ms` or
`KAFKA_REPLICA_LAG_TIME_MAX_MS` to change it. A Produce request with
`acks: -1` waits for the record to reach the partition high watermark.

Use `alterPartitionReassignments()` and `listPartitionReassignments()` to
move partition replicas and track progress. Use `unregisterBroker(brokerId)`
to remove a broker registration through the controller. The controller
commits ISR and eligible leader replica (ELR) updates before removal.
[Replica administration](protocol.md#replica-administration)

## Set retention and broker defaults

Run `npm start -- --help` for the flags and `node dist/bin/kafka-storage.js --help`
for formatter options. Broker options also have corresponding `KAFKA_*`
environment variables.

| Setting | Default | CLI option |
| --- | --- | --- |
| Automatic topic creation | Enabled | `--auto-create-topics`, `--no-auto-create-topics` |
| Partitions and replicas for new topics | 1 each | `--default-partitions`, `--default-replication-factor` |
| Request, response, and record batch limits | 100 MiB each | `--max-request-bytes`, `--max-response-bytes`, `--max-batch-bytes` |
| Aggregate in-flight request budget | 512 MiB | `--max-buffered-request-bytes` |
| In-flight request budget per IP | Derived from the request frame limit and aggregate budget | `--max-buffered-request-bytes-per-ip` (`KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP`) |
| Aggregate in-flight data response budget | 512 MiB | `--max-buffered-response-bytes` (`KAFKA_MAX_BUFFERED_RESPONSE_BYTES`) |
| In-flight response budget per IP | Derived from the response frame limit and aggregate budget | `--max-buffered-response-bytes-per-ip` (`KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP`) |
| Simultaneous connections | 10,000 total and 1,000 per IP | `--max-connections`, `--max-connections-per-ip` |
| Idle connection timeout | 10 minutes | `--connections-max-idle-ms` (0 disables) |
| Maximum SASL session lifetime | Disabled | `--connections-max-reauth-ms` (`KAFKA_CONNECTIONS_MAX_REAUTH_MS`; 0 disables) |
| Incomplete request frame deadline | 5 minutes | `--request-receive-timeout-ms` (`KAFKA_REQUEST_RECEIVE_TIMEOUT_MS`; 0 disables) |
| Response write deadline | 30 seconds | `--response-write-timeout-ms` (`KAFKA_RESPONSE_WRITE_TIMEOUT_MS`; 0 disables) |
| Idle producer ID expiration | 1 day | `--producer-id-expiration-ms` |
| Segment roll size | 1 GiB | `--log-segment-bytes` |
| Segment roll age and retention age | 7 days each | `--log-segment-ms`, `--log-retention-ms` |
| Retention size per partition | Unlimited | `--log-retention-bytes` |
| Cleanup check interval | 5 minutes | `--log-retention-check-interval-ms` |
| Append sync batching delay | 1 ms | `--log-append-sync-interval-ms` (`KAFKA_LOG_APPEND_SYNC_INTERVAL_MS`; 0 syncs immediately) |
| Metadata snapshot thresholds | 20 MiB of metadata records or 1 hour | `--metadata-snapshot-max-record-bytes-between-snapshots`, `--metadata-snapshot-max-interval-ms` |
| Share state snapshots and pruning | 500 updates; 5 minutes for idle snapshots and pruning | `--share-coordinator-snapshot-update-records-per-snapshot`, `--share-coordinator-cold-partition-snapshot-interval-ms`, `--share-coordinator-state-topic-prune-interval-ms` |
| Share state replication wait | 5 seconds | `--share-coordinator-write-timeout-ms` |

Small concurrent appends can share a data sync during the configured delay.
With the default 1 ms setting, record sets of 8 KiB or larger bypass that delay
for lower latency, while appends arriving together can still share one write
and sync. Acknowledgements wait until their record data is synced. Set the
delay to `0` to sync each append immediately, or choose a longer delay to
extend batching across larger record sets.

Clean shutdowns persist CRC-protected batch indexes and segment metadata.
Startup uses these checkpoints to restore batch, timestamp, producer, and
transaction indexes quickly; recovery after an unclean shutdown validates the
record batches from the segment data.

The aggregate request budget accounts for buffered frame storage and 2 KiB of
request bookkeeping for each decoded frame. This keeps memory predictable for
both large requests and compact request bursts.

The aggregate response budget limits the combined data held while Fetch,
ShareFetch, and controller Fetch responses are prepared and written. Requests
wait in FIFO order for response capacity while their connections stay paused.
A response write that remains backpressured beyond the write deadline closes
that client connection and releases its reserved capacity. The queue is bounded
by the broker's simultaneous connection limit.

Set a retention age or size limit to `-1` to disable that limit. Retention
reclaims complete inactive segments at or below the high watermark. Topics
can override log settings through `createTopics()` or
`incrementalAlterConfigs()`. User topics default to delete retention. The
internal offsets and transaction topics default to compaction.
[Topic settings and compaction](protocol.md#topic-settings-and-compaction)

The share-group state topic uses full snapshots after 500 updates, with an
idle-partition snapshot and safe log pruning every five minutes. Pruning follows
the oldest committed snapshot needed to recover active share partitions. State
writes wait up to five seconds for replication before returning success. Tune
these settings with the `--share-coordinator-*` options when the workload calls
for a different recovery and write-volume balance.

Connection caps apply across broker and controller listeners. Capacity is
reserved as each socket is accepted, and idle sockets close after the
configured timeout when their request queue is clear. Set the matching
`KAFKA_MAX_CONNECTIONS`, `KAFKA_MAX_CONNECTIONS_PER_IP`, and
`KAFKA_CONNECTIONS_MAX_IDLE_MS` environment variables to tune these limits.

| Group settings | Consumer groups | Share groups |
| --- | --- | --- |
| Classic initial rebalance delay | 3 seconds | — |
| Heartbeat interval | 5 seconds | 5 seconds |
| Session timeout | 45 seconds | 45 seconds |
| Assignors | `uniform,range` | `simple` |
| Maximum group size | 2,147,483,647 | 200 |

Use `--group-consumer-heartbeat-interval-ms`,
`--group-consumer-session-timeout-ms`, `--group-consumer-assignors`, and
`--group-consumer-max-size` to tune the consumer protocol. Use
`--group-share-heartbeat-interval-ms`, `--group-share-session-timeout-ms`, and
`--group-share-max-size` for share groups.

Set consumer group migration behavior with
`--group-consumer-migration-policy` or
`KAFKA_GROUP_CONSUMER_MIGRATION_POLICY`. The default, `bidirectional`, enables
classic-to-consumer upgrades and consumer-to-classic downgrades. Choose
`upgrade`, `downgrade`, or `disabled` to select the migration behavior for the
cluster.

Classic consumer groups default to 2,147,483,647 members. Tune that limit with
`--group-classic-max-size` or `KAFKA_GROUP_CLASSIC_MAX_SIZE`.

The classic consumer group initial rebalance delay lets more members join before
the first assignment. It defaults to 3 seconds; set
`--group-initial-rebalance-delay-ms 0` for faster startup when groups start with
a single member. The same setting is available as
`KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS`.

## Start a broker from TypeScript

Run this example with a fresh `./data/embedded` directory and free ports
19092 and 19093. Format the directory once, then use the same directory
when you call `broker.start()` again.

```js
import { readFile } from 'node:fs/promises';
import {
  KafkaBrokerServer,
  formatKafkaStorage,
  generateKafkaUuid,
} from 'kafka-typescript';

const logDirectory = './data/embedded';
const controllerCertificate = await readFile('./data/controller.crt');
await formatKafkaStorage({
  clusterId: generateKafkaUuid(),
  nodeId: 1,
  logDirectory,
  controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: 19093 },
});

const broker = new KafkaBrokerServer({
  logDirectory,
  host: '127.0.0.1',
  port: 19092,
  controllerBindHost: '127.0.0.1',
  controllerTls: {
    cert: controllerCertificate,
    key: await readFile('./data/controller.key'),
    ca: controllerCertificate,
    requestCert: true,
    rejectUnauthorized: true,
  },
});

const address = await broker.start();
console.log(`Kafka broker listening on ${address.host}:${address.port}`);

process.once('SIGINT', async () => {
  await broker.close();
});
```

Call `broker.close()` on application shutdown to close listeners and storage.
For more data directories, pass `logDirectories` alongside `logDirectory`
when formatting and starting the broker.

## Inspect a running broker

- Use `describeCluster()` to check advertised endpoints and
  `describeMetadataQuorum()` to check the metadata leader and voter progress.
- Use `describeLogDirs()` to find a partition on disk. Use
  `alterReplicaLogDirs()` to move it between configured directories.
- Set `NODE_DEBUG=kafka:broker-startup,kafka:broker-request,kafka:replica`
  before starting the broker to log startup timings, request failures, and
  follower replication.
- Configure `clientTelemetryExporter` on `KafkaBrokerServer` to receive
  client telemetry. The callback receives the compressed payload, codec,
  subscription ID, and client context. Use `clientTelemetryMaxBytes` to set
  the payload limit. Manage subscriptions through client-metrics config
  resources with `alterConfigs()` or `incrementalAlterConfigs()`.
  Client instance state uses an LRU cache of up to 16,384 entries. Idle entries
  expire after the longer of 60 seconds or three push intervals.
  [Telemetry protocol](protocol.md#client-telemetry)
