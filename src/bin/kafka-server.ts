#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import {
  KafkaBrokerServer,
  type KafkaBrokerServerOptions,
  type KafkaBrokerTlsOptions,
} from '../broker/server.js';
import type { KafkaScramMechanismName } from '../protocol/scram-admin.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import {
  kafkaConsumerGroupMigrationPolicies,
  type KafkaConsumerGroupMigrationPolicy,
} from '../broker/consumer-group-migration.js';

const parsed = parseArgs({
  options: {
    'log-dir': { type: 'string', multiple: true, default: [process.env.KAFKA_LOG_DIR ?? './data/kafka'] },
    host: { type: 'string', default: process.env.KAFKA_HOST ?? '127.0.0.1' },
    'advertised-host': { type: 'string', default: process.env.KAFKA_ADVERTISED_HOST },
    port: { type: 'string', default: process.env.KAFKA_PORT ?? '9092' },
    'controller-bind-host': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_BIND_HOST ?? '127.0.0.1',
    },
    'tls-cert-file': { type: 'string', default: process.env.KAFKA_TLS_CERT_FILE },
    'tls-key-file': { type: 'string', default: process.env.KAFKA_TLS_KEY_FILE },
    'tls-ca-file': { type: 'string', default: process.env.KAFKA_TLS_CA_FILE },
    'controller-tls-cert-file': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_TLS_CERT_FILE,
    },
    'controller-tls-key-file': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_TLS_KEY_FILE,
    },
    'controller-tls-ca-file': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_TLS_CA_FILE,
    },
    'sasl-mechanisms': { type: 'string', default: process.env.KAFKA_SASL_MECHANISMS },
    'delegation-token-secret-key': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_SECRET_KEY,
    },
    'delegation-token-max-lifetime-ms': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_MAX_LIFETIME_MS,
    },
    'delegation-token-expiry-time-ms': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_EXPIRY_TIME_MS,
    },
    'delegation-token-expiry-check-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_EXPIRY_CHECK_INTERVAL_MS,
    },
    'inter-broker-sasl-mechanism': {
      type: 'string',
      default: process.env.KAFKA_INTER_BROKER_SASL_MECHANISM,
    },
    'inter-broker-sasl-username': {
      type: 'string',
      default: process.env.KAFKA_INTER_BROKER_SASL_USERNAME,
    },
    'inter-broker-sasl-password': {
      type: 'string',
      default: process.env.KAFKA_INTER_BROKER_SASL_PASSWORD,
    },
    'acl-authorizer': {
      type: 'boolean',
      default: process.env.KAFKA_ACL_AUTHORIZER === 'true',
    },
    'allow-everyone-if-no-acl-found': {
      type: 'boolean',
      default: process.env.KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND === 'true',
    },
    'super-users': {
      type: 'string',
      default: process.env.KAFKA_SUPER_USERS,
    },
    'node-id': { type: 'string', default: process.env.KAFKA_NODE_ID ?? '1' },
    'default-partitions': {
      type: 'string',
      default: process.env.KAFKA_DEFAULT_PARTITIONS ?? '1',
    },
    'default-replication-factor': {
      type: 'string',
      default: process.env.KAFKA_DEFAULT_REPLICATION_FACTOR ?? '1',
    },
    'replica-lag-time-max-ms': {
      type: 'string',
      default: process.env.KAFKA_REPLICA_LAG_TIME_MAX_MS ?? '30000',
    },
    broker: { type: 'string', multiple: true },
    'auto-create-topics': {
      type: 'boolean',
      default: process.env.KAFKA_AUTO_CREATE_TOPICS !== 'false',
    },
    'max-request-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_REQUEST_BYTES ?? `${100 * 1024 * 1024}`,
    },
    'max-unauthenticated-request-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_UNAUTHENTICATED_REQUEST_BYTES,
    },
    'max-buffered-request-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_BUFFERED_REQUEST_BYTES ?? `${512 * 1024 * 1024}`,
    },
    'max-buffered-request-bytes-per-ip': {
      type: 'string',
      ...(process.env.KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP === undefined ? {} : {
        default: process.env.KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP,
      }),
    },
    'max-buffered-response-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_BUFFERED_RESPONSE_BYTES ?? `${512 * 1024 * 1024}`,
    },
    'max-buffered-response-bytes-per-ip': {
      type: 'string',
      ...(process.env.KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP === undefined ? {} : {
        default: process.env.KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP,
      }),
    },
    'max-response-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_RESPONSE_BYTES ?? `${100 * 1024 * 1024}`,
    },
    'max-batch-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_BATCH_BYTES ?? `${100 * 1024 * 1024}`,
    },
    'max-connections': {
      type: 'string',
      default: process.env.KAFKA_MAX_CONNECTIONS ?? '10000',
    },
    'max-connections-per-ip': {
      type: 'string',
      default: process.env.KAFKA_MAX_CONNECTIONS_PER_IP ?? '1000',
    },
    'connections-max-idle-ms': {
      type: 'string',
      default: process.env.KAFKA_CONNECTIONS_MAX_IDLE_MS ?? '600000',
    },
    'connections-max-reauth-ms': {
      type: 'string',
      default: process.env.KAFKA_CONNECTIONS_MAX_REAUTH_MS ?? '0',
    },
    'request-receive-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_REQUEST_RECEIVE_TIMEOUT_MS ?? '300000',
    },
    'response-write-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_RESPONSE_WRITE_TIMEOUT_MS ?? '30000',
    },
    'producer-id-expiration-ms': {
      type: 'string',
      default: process.env.KAFKA_PRODUCER_ID_EXPIRATION_MS ?? '86400000',
    },
    'log-segment-bytes': {
      type: 'string',
      default: process.env.KAFKA_LOG_SEGMENT_BYTES ?? `${1024 * 1024 * 1024}`,
    },
    'log-segment-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_SEGMENT_MS ?? '604800000',
    },
    'log-retention-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_RETENTION_MS ?? '604800000',
    },
    'log-retention-bytes': {
      type: 'string',
      default: process.env.KAFKA_LOG_RETENTION_BYTES ?? '-1',
    },
    'log-retention-check-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS ?? '300000',
    },
    'log-append-sync-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_APPEND_SYNC_INTERVAL_MS ?? '1',
    },
    'metadata-snapshot-max-record-bytes-between-snapshots': {
      type: 'string',
      default: process.env.KAFKA_METADATA_SNAPSHOT_MAX_RECORD_BYTES_BETWEEN_SNAPSHOTS ?? `${20 * 1024 * 1024}`,
    },
    'metadata-snapshot-max-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_METADATA_SNAPSHOT_MAX_INTERVAL_MS ?? '3600000',
    },
    'share-coordinator-snapshot-update-records-per-snapshot': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_SNAPSHOT_UPDATE_RECORDS_PER_SNAPSHOT ?? '500',
    },
    'share-coordinator-state-topic-prune-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_STATE_TOPIC_PRUNE_INTERVAL_MS ?? '300000',
    },
    'share-coordinator-cold-partition-snapshot-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_COLD_PARTITION_SNAPSHOT_INTERVAL_MS ?? '300000',
    },
    'share-coordinator-write-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_WRITE_TIMEOUT_MS ?? '5000',
    },
    'group-consumer-heartbeat-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS,
    },
    'group-initial-rebalance-delay-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS ?? '3000',
    },
    'group-consumer-session-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_SESSION_TIMEOUT_MS,
    },
    'group-consumer-assignors': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_ASSIGNORS,
    },
    'group-consumer-migration-policy': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_MIGRATION_POLICY,
    },
    'group-consumer-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_MAX_SIZE,
    },
    'group-classic-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CLASSIC_MAX_SIZE,
    },
    'group-share-heartbeat-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_HEARTBEAT_INTERVAL_MS,
    },
    'group-share-session-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_SESSION_TIMEOUT_MS,
    },
    'group-share-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_MAX_SIZE,
    },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowNegative: true,
  allowPositionals: false,
});

function integerOption(name: string, value: string): number {
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`--${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue)) {
    throw new Error(`--${name} must be an integer`);
  }
  return parsedValue;
}

function bigintOption(name: string, value: string): bigint {
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`--${name} must be an integer`);
  }
  const parsedValue = BigInt(value);
  if (parsedValue < -1n || parsedValue > 0x7fff_ffff_ffff_ffffn) {
    throw new Error(`--${name} is outside the supported INT64 range`);
  }
  return parsedValue;
}

function brokerOption(value: string): { readonly nodeId: number; readonly host: string; readonly port: number } {
  const parts = value.split(',');
  if (parts.length !== 3 || !parts[1]) {
    throw new Error('--broker must use nodeId,host,port');
  }
  return {
    nodeId: integerOption('broker node ID', parts[0] ?? ''),
    host: parts[1],
    port: integerOption('broker port', parts[2] ?? ''),
  };
}

function environmentBrokers(value: string | undefined): readonly string[] | undefined {
  if (!value) {
    return undefined;
  }
  const brokers = value.split(';').map((entry) => entry.trim()).filter(Boolean);
  return brokers.length > 0 ? brokers : undefined;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    printHelp();
    return;
  }

  const { values } = parsed;
  const brokerValues = values.broker ?? environmentBrokers(process.env.KAFKA_BROKERS);
  const tls = await readServerTlsOptions(
    values['tls-cert-file'],
    values['tls-key-file'],
    values['tls-ca-file'],
    'broker',
  );
  const controllerTls = await readServerTlsOptions(
    values['controller-tls-cert-file'],
    values['controller-tls-key-file'],
    values['controller-tls-ca-file'],
    'controller',
  );
  const saslMechanisms = parseSaslMechanisms(values['sasl-mechanisms']);
  const interBrokerSasl = parseInterBrokerSasl(
    values['inter-broker-sasl-mechanism'],
    values['inter-broker-sasl-username'],
    values['inter-broker-sasl-password'],
  );
  const groupConsumerAssignors = parseGroupConsumerAssignors(values['group-consumer-assignors']);
  const groupConsumerMigrationPolicy = parseGroupConsumerMigrationPolicy(values['group-consumer-migration-policy']);
  const superUsers = parseSuperUsers(values['super-users']);
  if (!values['acl-authorizer'] && (superUsers.length > 0 || values['allow-everyone-if-no-acl-found'])) {
    throw new Error('--super-users and --allow-everyone-if-no-acl-found require --acl-authorizer');
  }
  const options = createBrokerServerOptions(
    values,
    brokerValues,
    tls,
    controllerTls,
    saslMechanisms,
    interBrokerSasl,
    groupConsumerAssignors,
    groupConsumerMigrationPolicy,
    superUsers,
  );
  const broker = new KafkaBrokerServer(options);
  const address = await broker.start();
  process.stdout.write(`Kafka broker listening on ${address.host}:${address.port}\n`);
  const controllerAddress = broker.controllerAddress;
  if (controllerAddress) {
    process.stdout.write(`Kafka controller listening on ${controllerAddress.host}:${controllerAddress.port}\n`);
  }

  let closing = false;
  const close = (): void => {
    if (closing) {
      return;
    }
    closing = true;
    void broker.close().catch((error: unknown) => {
      process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
      process.exitCode = 1;
    });
  };
  process.once('SIGINT', close);
  process.once('SIGTERM', close);
}

function createBrokerServerOptions(
  values: typeof parsed.values,
  brokerValues: ReturnType<typeof environmentBrokers>,
  tls: Awaited<ReturnType<typeof readServerTlsOptions>>,
  controllerTls: Awaited<ReturnType<typeof readServerTlsOptions>>,
  saslMechanisms: ReturnType<typeof parseSaslMechanisms>,
  interBrokerSasl: ReturnType<typeof parseInterBrokerSasl>,
  groupConsumerAssignors: ReturnType<typeof parseGroupConsumerAssignors>,
  groupConsumerMigrationPolicy: ReturnType<typeof parseGroupConsumerMigrationPolicy>,
  superUsers: ReturnType<typeof parseSuperUsers>,
): KafkaBrokerServerOptions {
  return {
    logDirectory: values['log-dir'][0] ?? './data/kafka',
    logDirectories: values['log-dir'].slice(1),
    host: values.host,
    port: integerOption('port', values.port),
    controllerBindHost: values['controller-bind-host'],
    nodeId: integerOption('node-id', values['node-id']),
    defaultPartitions: integerOption('default-partitions', values['default-partitions']),
    defaultReplicationFactor: integerOption('default-replication-factor', values['default-replication-factor']),
    replicaLagTimeMaxMs: integerOption('replica-lag-time-max-ms', values['replica-lag-time-max-ms']),
    ...(brokerValues === undefined ? {} : { brokers: brokerValues.map(brokerOption) }),
    autoCreateTopics: values['auto-create-topics'],
    maxRequestBytes: integerOption('max-request-bytes', values['max-request-bytes']),
    ...(values['max-unauthenticated-request-bytes'] === undefined ? {} : {
      maxUnauthenticatedRequestBytes: integerOption(
        'max-unauthenticated-request-bytes',
        values['max-unauthenticated-request-bytes'],
      ),
    }),
    maxBufferedRequestBytes: integerOption('max-buffered-request-bytes', values['max-buffered-request-bytes']),
    ...(values['max-buffered-request-bytes-per-ip'] === undefined ? {} : {
      maxBufferedRequestBytesPerIp: integerOption(
        'max-buffered-request-bytes-per-ip',
        values['max-buffered-request-bytes-per-ip'],
      ),
    }),
    maxBufferedResponseBytes: integerOption('max-buffered-response-bytes', values['max-buffered-response-bytes']),
    ...(values['max-buffered-response-bytes-per-ip'] === undefined ? {} : {
      maxBufferedResponseBytesPerIp: integerOption(
        'max-buffered-response-bytes-per-ip',
        values['max-buffered-response-bytes-per-ip'],
      ),
    }),
    maxResponseBytes: integerOption('max-response-bytes', values['max-response-bytes']),
    maxBatchBytes: integerOption('max-batch-bytes', values['max-batch-bytes']),
    maxConnections: integerOption('max-connections', values['max-connections']),
    maxConnectionsPerIp: integerOption('max-connections-per-ip', values['max-connections-per-ip']),
    connectionsMaxIdleMs: integerOption('connections-max-idle-ms', values['connections-max-idle-ms']),
    connectionsMaxReauthMs: integerOption('connections-max-reauth-ms', values['connections-max-reauth-ms']),
    requestReceiveTimeoutMs: integerOption('request-receive-timeout-ms', values['request-receive-timeout-ms']),
    responseWriteTimeoutMs: integerOption('response-write-timeout-ms', values['response-write-timeout-ms']),
    producerIdExpirationMs: integerOption('producer-id-expiration-ms', values['producer-id-expiration-ms']),
    logSegmentBytes: integerOption('log-segment-bytes', values['log-segment-bytes']),
    logSegmentMs: bigintOption('log-segment-ms', values['log-segment-ms']),
    logRetentionMs: bigintOption('log-retention-ms', values['log-retention-ms']),
    logRetentionBytes: bigintOption('log-retention-bytes', values['log-retention-bytes']),
    logRetentionCheckIntervalMs: integerOption(
      'log-retention-check-interval-ms',
      values['log-retention-check-interval-ms'],
    ),
    logAppendSyncIntervalMs: integerOption(
      'log-append-sync-interval-ms',
      values['log-append-sync-interval-ms'],
    ),
    metadataSnapshotMaxRecordBytesBetweenSnapshots: bigintOption(
      'metadata-snapshot-max-record-bytes-between-snapshots',
      values['metadata-snapshot-max-record-bytes-between-snapshots'],
    ),
    metadataSnapshotMaxIntervalMs: bigintOption(
      'metadata-snapshot-max-interval-ms',
      values['metadata-snapshot-max-interval-ms'],
    ),
    shareCoordinatorSnapshotUpdateRecordsPerSnapshot: integerOption(
      'share-coordinator-snapshot-update-records-per-snapshot',
      values['share-coordinator-snapshot-update-records-per-snapshot'],
    ),
    shareCoordinatorStateTopicPruneIntervalMs: integerOption(
      'share-coordinator-state-topic-prune-interval-ms',
      values['share-coordinator-state-topic-prune-interval-ms'],
    ),
    shareCoordinatorColdPartitionSnapshotIntervalMs: integerOption(
      'share-coordinator-cold-partition-snapshot-interval-ms',
      values['share-coordinator-cold-partition-snapshot-interval-ms'],
    ),
    shareCoordinatorWriteTimeoutMs: integerOption(
      'share-coordinator-write-timeout-ms',
      values['share-coordinator-write-timeout-ms'],
    ),
    groupInitialRebalanceDelayMs: integerOption(
      'group-initial-rebalance-delay-ms',
      values['group-initial-rebalance-delay-ms'],
    ),
    ...(values['group-consumer-heartbeat-interval-ms'] === undefined ? {} : {
      groupConsumerHeartbeatIntervalMs: integerOption(
        'group-consumer-heartbeat-interval-ms',
        values['group-consumer-heartbeat-interval-ms'],
      ),
    }),
    ...(values['group-consumer-session-timeout-ms'] === undefined ? {} : {
      groupConsumerSessionTimeoutMs: integerOption(
        'group-consumer-session-timeout-ms',
        values['group-consumer-session-timeout-ms'],
      ),
    }),
    ...(groupConsumerAssignors === undefined ? {} : { groupConsumerAssignors }),
    ...(groupConsumerMigrationPolicy === undefined ? {} : { groupConsumerMigrationPolicy }),
    ...(values['group-consumer-max-size'] === undefined ? {} : {
      groupConsumerMaxSize: integerOption('group-consumer-max-size', values['group-consumer-max-size']),
    }),
    ...(values['group-classic-max-size'] === undefined ? {} : {
      groupClassicMaxSize: integerOption('group-classic-max-size', values['group-classic-max-size']),
    }),
    ...(values['group-share-heartbeat-interval-ms'] === undefined ? {} : {
      groupShareHeartbeatIntervalMs: integerOption(
        'group-share-heartbeat-interval-ms',
        values['group-share-heartbeat-interval-ms'],
      ),
    }),
    ...(values['group-share-session-timeout-ms'] === undefined ? {} : {
      groupShareSessionTimeoutMs: integerOption(
        'group-share-session-timeout-ms',
        values['group-share-session-timeout-ms'],
      ),
    }),
    ...(values['group-share-max-size'] === undefined ? {} : {
      groupShareMaxSize: integerOption('group-share-max-size', values['group-share-max-size']),
    }),
    ...(tls === undefined ? {} : { tls }),
    ...(controllerTls === undefined ? {} : { controllerTls }),
    ...(saslMechanisms === undefined ? {} : { saslMechanisms }),
    ...(values['delegation-token-secret-key'] === undefined ? {} : {
      delegationTokenSecretKey: values['delegation-token-secret-key'],
    }),
    ...(values['delegation-token-max-lifetime-ms'] === undefined ? {} : {
      delegationTokenMaxLifetimeMs: integerOption(
        'delegation-token-max-lifetime-ms',
        values['delegation-token-max-lifetime-ms'],
      ),
    }),
    ...(values['delegation-token-expiry-time-ms'] === undefined ? {} : {
      delegationTokenExpiryTimeMs: integerOption(
        'delegation-token-expiry-time-ms',
        values['delegation-token-expiry-time-ms'],
      ),
    }),
    ...(values['delegation-token-expiry-check-interval-ms'] === undefined ? {} : {
      delegationTokenExpiryCheckIntervalMs: integerOption(
        'delegation-token-expiry-check-interval-ms',
        values['delegation-token-expiry-check-interval-ms'],
      ),
    }),
    ...(interBrokerSasl === undefined ? {} : { interBrokerSasl }),
    ...(values['acl-authorizer'] ? {
      aclAuthorizer: {
        superUsers,
        allowEveryoneIfNoAclFound: values['allow-everyone-if-no-acl-found'],
      },
    } : {}),
    ...(values['advertised-host'] === undefined ? {} : { advertisedHost: values['advertised-host'] }),
  };
}

function printHelp(): void {
  const lines = [
    'Usage: kafka-server [options]',
    '',
    '  --log-dir <path>                 Persistent data directory (repeat for more)',
    '  --host <host>                    Listener address (default: 127.0.0.1)',
    '  --advertised-host <host>         Host returned to Kafka clients',
    '  --port <number>                  Listener port (default: 9092)',
    '  --controller-bind-host <host>     Controller listener bind address (default: 127.0.0.1)',
    '  --tls-cert-file <path>            Broker listener certificate (PEM)',
    '  --tls-key-file <path>             Broker listener private key (PEM)',
    '  --tls-ca-file <path>              Broker trusted certificate authority (PEM)',
    '  --controller-tls-cert-file <path> Controller listener certificate (PEM)',
    '  --controller-tls-key-file <path>  Controller listener private key (PEM)',
    '  --controller-tls-ca-file <path>   Controller trusted authority (PEM; required for mutual TLS)',
    '  --sasl-mechanisms <names>          Enable SCRAM-SHA-256 and/or SCRAM-SHA-512',
    '  --delegation-token-secret-key <text> Secret used to sign delegation tokens',
    '  --delegation-token-max-lifetime-ms <ms> (default: 604800000)',
    '  --delegation-token-expiry-time-ms <ms> (default: 86400000)',
    '  --delegation-token-expiry-check-interval-ms <ms> (default: 3600000)',
    '  --inter-broker-sasl-mechanism <name> Inter-broker SCRAM mechanism',
    '  --inter-broker-sasl-username <name> Inter-broker SCRAM user',
    '  --inter-broker-sasl-password <text> Inter-broker SCRAM password',
    '  --acl-authorizer                  Enable ACL authorization (default: disabled)',
    '  --allow-everyone-if-no-acl-found  Allow access when a resource has no ACLs',
    '  --super-users <principals>        Semicolon-separated principal names',
    '  --node-id <number>               Broker node ID (default: 1)',
    '  --default-partitions <number>    Partitions for new topics (default: 1)',
    '  --default-replication-factor <number> Replicas for new topics (default: 1)',
    '  --replica-lag-time-max-ms <ms>   Follower lag time before ISR removal (default: 30000)',
    '  --broker <id,host,port>          Static broker endpoint (repeat for each broker)',
    '  --auto-create-topics             Create topics when first requested',
    '  --no-auto-create-topics          Require topics to exist before use',
    '  --max-request-bytes <number>     Maximum request frame size',
    '  --max-unauthenticated-request-bytes <number> Maximum request size before SASL authentication (default: 1048576)',
    '  --max-buffered-request-bytes <number> Aggregate in-flight request budget (default: 536870912)',
    '  --max-buffered-request-bytes-per-ip <number> Per-IP in-flight request budget (default: derived)',
    '  --max-buffered-response-bytes <number> Aggregate in-flight response budget (default: 536870912)',
    '  --max-buffered-response-bytes-per-ip <number> Per-IP in-flight response budget (default: derived)',
    '  --max-response-bytes <number>    Maximum response frame size',
    '  --max-batch-bytes <number>       Maximum record batch size',
    '  --max-connections <number>       Maximum simultaneous connections (default: 10000)',
    '  --max-connections-per-ip <number> Maximum simultaneous connections per IP (default: 1000)',
    '  --connections-max-idle-ms <ms>   Idle connection timeout (default: 600000; 0 disables)',
    '  --connections-max-reauth-ms <ms> Maximum SASL session lifetime (default: 0; 0 disables)',
    '  --request-receive-timeout-ms <ms> Incomplete frame deadline (default: 300000; 0 disables)',
    '  --response-write-timeout-ms <ms> Response write deadline (default: 30000; 0 disables)',
    '  --producer-id-expiration-ms <ms> Producer ID idle expiration (default: one day)',
    '  --log-segment-bytes <number>     Maximum bytes per log segment',
    '  --log-segment-ms <number>        Maximum segment age before rolling',
    '  --log-retention-ms <number>      Retention age in milliseconds (-1 disables)',
    '  --log-retention-bytes <number>   Retention size per partition (-1 disables)',
    '  --log-retention-check-interval-ms <number> Retention check interval',
    '  --log-append-sync-interval-ms <ms> Append sync batching delay (default: 1; set 0 to sync immediately)',
    '  --metadata-snapshot-max-record-bytes-between-snapshots <bytes> (default: 20971520)',
    '  --metadata-snapshot-max-interval-ms <ms> (default: 3600000)',
    '  --share-coordinator-snapshot-update-records-per-snapshot <number> (default: 500)',
    '  --share-coordinator-state-topic-prune-interval-ms <ms> (default: 300000)',
    '  --share-coordinator-cold-partition-snapshot-interval-ms <ms> (default: 300000)',
    '  --share-coordinator-write-timeout-ms <ms> (default: 5000)',
    '  --group-consumer-heartbeat-interval-ms <ms> (default: 5000)',
    '  --group-initial-rebalance-delay-ms <ms> (default: 3000)',
    '  --group-consumer-session-timeout-ms <ms> (default: 45000)',
    '  --group-consumer-assignors <names> (default: uniform,range)',
    '  --group-consumer-migration-policy <policy> (default: bidirectional)',
    '  --group-consumer-max-size <number> (default: 2147483647)',
    '  --group-classic-max-size <number> (default: 2147483647)',
    '  --group-share-heartbeat-interval-ms <ms> (default: 5000)',
    '  --group-share-session-timeout-ms <ms> (default: 45000)',
    '  --group-share-max-size <number> (default: 200)',
    '  -h, --help                       Show this help',
  ];
  process.stdout.write(`${lines.join('\n')}\n`);
}

function parseGroupConsumerAssignors(
  value: string | undefined,
): readonly ('uniform' | 'range')[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  const assignors = value.split(',').map((assignor) => assignor.trim());
  if (assignors.length === 0 || assignors.some((assignor) => assignor !== 'uniform' && assignor !== 'range')) {
    throw new Error('--group-consumer-assignors accepts uniform and range');
  }
  return assignors as ('uniform' | 'range')[];
}

function parseGroupConsumerMigrationPolicy(value: string | undefined): KafkaConsumerGroupMigrationPolicy | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (!kafkaConsumerGroupMigrationPolicies.includes(value as KafkaConsumerGroupMigrationPolicy)) {
    throw new Error(`--group-consumer-migration-policy accepts ${kafkaConsumerGroupMigrationPolicies.join(', ')}`);
  }
  return value as KafkaConsumerGroupMigrationPolicy;
}

function parseSaslMechanisms(value: string | undefined): readonly KafkaScramMechanismName[] | undefined {
  if (value === undefined || value.trim().length === 0) {
    return undefined;
  }
  const mechanisms = value.split(',').map((mechanism) => mechanism.trim().toUpperCase());
  if (mechanisms.some((mechanism) => mechanism !== 'SCRAM-SHA-256' && mechanism !== 'SCRAM-SHA-512')) {
    throw new Error('--sasl-mechanisms accepts SCRAM-SHA-256 and SCRAM-SHA-512');
  }
  return mechanisms as KafkaScramMechanismName[];
}

function parseInterBrokerSasl(
  mechanismValue: string | undefined,
  usernameValue: string | undefined,
  passwordValue: string | undefined,
): KafkaSASLOptions | undefined {
  const mechanism = mechanismValue?.trim().toUpperCase();
  const username = usernameValue;
  const password = passwordValue;
  if (mechanismValue === undefined && usernameValue === undefined && passwordValue === undefined) {
    return undefined;
  }
  if (!mechanism || !username || password === undefined) {
    throw new Error('Inter-broker SASL requires a mechanism, username, and password');
  }
  if (mechanism === 'SCRAM-SHA-256') {
    return { mechanism: 'scram-sha-256', username, password };
  }
  if (mechanism === 'SCRAM-SHA-512') {
    return { mechanism: 'scram-sha-512', username, password };
  }
  throw new Error('--inter-broker-sasl-mechanism accepts SCRAM-SHA-256 or SCRAM-SHA-512');
}

function parseSuperUsers(value: string | undefined): readonly string[] {
  if (value === undefined || value.trim().length === 0) {
    return [];
  }
  const principals = value.split(';').map((principal) => principal.trim()).filter(Boolean);
  if (principals.some((principal) => principal.indexOf(':') <= 0)) {
    throw new Error('--super-users entries must use a principal type and name separated by a colon');
  }
  return principals;
}

async function readServerTlsOptions(
  certificatePath: string | undefined,
  privateKeyPath: string | undefined,
  caPath: string | undefined,
  listener: string,
): Promise<KafkaBrokerTlsOptions | undefined> {
  if (certificatePath === undefined && privateKeyPath === undefined && caPath === undefined) {
    return undefined;
  }
  if (certificatePath === undefined || privateKeyPath === undefined) {
    const optionPrefix = listener === 'broker' ? 'tls' : 'controller-tls';
    throw new Error(`--${optionPrefix}-cert-file and --${optionPrefix}-key-file must be provided together`);
  }
  const [cert, key, ca] = await Promise.all([
    readFile(certificatePath),
    readFile(privateKeyPath),
    caPath === undefined ? undefined : readFile(caPath),
  ]);
  return {
    cert,
    key,
    ...(ca === undefined ? {} : { ca }),
    ...(listener === 'controller' && ca !== undefined ? { requestCert: true, rejectUnauthorized: true } : {}),
  };
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
