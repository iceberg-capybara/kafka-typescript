import { resolve } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { defaultPerIpRequestBufferBytes, defaultPerIpResponseBufferBytes } from './resource-limits.js';
import { clientTlsOptions, validateServerTlsOptions, defaultPort, defaultDelegationTokenMaxLifetimeMs, defaultDelegationTokenExpiryTimeMs, defaultDelegationTokenExpiryCheckIntervalMs, defaultMaxRequestBytes, defaultMaxUnauthenticatedRequestBytes, defaultMaxBufferedRequestBytes, defaultMaxBufferedResponseBytes, defaultMaxResponseBytes, defaultEncodedResponseBytes, defaultMaxConnections, defaultMaxConnectionsPerIp, defaultConnectionsMaxIdleMs, defaultRequestReceiveTimeoutMs, defaultResponseWriteTimeoutMs, defaultReplicaLagTimeMaxMs, isLoopbackBindHost, saslMechanismName } from './server-api-constants.js';
import { defaultShareStateColdPartitionSnapshotIntervalMs, defaultShareStateSnapshotUpdateRecordsPerSnapshot, defaultShareStateTopicPruneIntervalMs, defaultShareStateWriteTimeoutMs } from './share-state-manager.js';
import type { KafkaBrokerServerAddress, KafkaBrokerServerOptions } from './server.js';
import type { KafkaSaslMechanismName } from './scram-authenticator.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';

export interface KafkaBrokerServerSettings {
  readonly host: string;
  readonly port: number;
  readonly controllerBindHost: string;
  readonly advertisedHost: string;
  readonly nodeId: number;
  readonly logDirectories: readonly string[];
  readonly autoCreateTopics: boolean;
  readonly defaultPartitions: number;
  readonly defaultReplicationFactor: number;
  readonly minInSyncReplicas: number;
  readonly replicaLagTimeMaxMs: number;
  readonly brokers: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly maxRequestBytes: number;
  readonly maxUnauthenticatedRequestBytes: number;
  readonly maxBufferedRequestBytes: number;
  readonly maxBufferedRequestBytesPerIp: number;
  readonly maxBufferedResponseBytes: number;
  readonly maxBufferedResponseBytesPerIp: number;
  readonly maxResponseBytes: number;
  readonly maxBatchBytes: number;
  readonly maxConnections: number;
  readonly maxConnectionsPerIp: number;
  readonly connectionsMaxIdleMs: number;
  readonly connectionsMaxReauthMs: number;
  readonly requestReceiveTimeoutMs: number;
  readonly responseWriteTimeoutMs: number;
  readonly producerIdExpirationMs: number;
  readonly maxTransactionTimeoutMs: number;
  readonly transaction2PcEnabled: boolean;
  readonly logSegmentBytes: number;
  readonly logSegmentMs: bigint;
  readonly logRetentionMs: bigint;
  readonly logRetentionBytes: bigint;
  readonly logRetentionCheckIntervalMs: number;
  readonly logAppendSyncIntervalMs: number;
  readonly shareCoordinatorSnapshotUpdateRecordsPerSnapshot: number;
  readonly shareCoordinatorStateTopicPruneIntervalMs: number;
  readonly shareCoordinatorColdPartitionSnapshotIntervalMs: number;
  readonly shareCoordinatorWriteTimeoutMs: number;
  readonly brokerTls: KafkaTLSOptions | undefined;
  readonly controllerTls: KafkaTLSOptions | undefined;
  readonly saslMechanisms: readonly KafkaSaslMechanismName[];
  readonly delegationTokenSecretKey: string | undefined;
  readonly delegationTokenMaxLifetimeMs: number;
  readonly delegationTokenExpiryTimeMs: number;
  readonly delegationTokenExpiryCheckIntervalMs: number;
}

type SettingsFor<Keys extends keyof KafkaBrokerServerSettings> = Pick<KafkaBrokerServerSettings, Keys>;

function createNetworkSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'host' | 'port' | 'controllerBindHost' | 'nodeId' | 'logDirectories' | 'advertisedHost' | 'brokers'
> {
  const host = options.host ?? '127.0.0.1';
  const port = options.port ?? defaultPort;
  const controllerBindHost = options.controllerBindHost ?? '127.0.0.1';
  const nodeId = options.nodeId ?? 1;
  if (options.logDirectories !== undefined && (!Array.isArray(options.logDirectories) ||
    options.logDirectories.length > 999 || options.logDirectories.some((directory) =>
      typeof directory !== 'string' || directory.length === 0))) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  const configuredLogDirectories = [options.logDirectory, ...(options.logDirectories ?? [])];
  if (configuredLogDirectories.length > 1_000 || configuredLogDirectories.some((directory) =>
    typeof directory !== 'string' || directory.length === 0)) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  const logDirectories = configuredLogDirectories.map((directory) => resolve(directory));
  if (new Set(logDirectories).size !== logDirectories.length) {
    throw new KafkaProtocolError('Kafka log directories must not repeat a path');
  }
  const localBroker = options.brokers?.find((broker) => broker.nodeId === nodeId);
  const advertisedHost = options.advertisedHost ?? localBroker?.host ??
    (host === '0.0.0.0' || host === '::' ? '127.0.0.1' : host);
  const brokers = (options.brokers ?? [{ nodeId, host: advertisedHost, port }]).map((broker) => ({ ...broker }));
  return { host, port, controllerBindHost, nodeId, logDirectories, advertisedHost, brokers };
}

function createTopicSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'autoCreateTopics' | 'defaultPartitions' | 'defaultReplicationFactor' | 'minInSyncReplicas' | 'replicaLagTimeMaxMs'
> {
  return {
    autoCreateTopics: options.autoCreateTopics ?? true,
    defaultPartitions: options.defaultPartitions ?? 1,
    defaultReplicationFactor: options.defaultReplicationFactor ?? 1,
    minInSyncReplicas: options.minInSyncReplicas ?? 1,
    replicaLagTimeMaxMs: options.replicaLagTimeMaxMs ?? defaultReplicaLagTimeMaxMs,
  };
}

function createRequestSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'maxRequestBytes' | 'maxUnauthenticatedRequestBytes' | 'maxBufferedRequestBytes' |
  'maxBufferedRequestBytesPerIp' | 'maxBufferedResponseBytes' | 'maxResponseBytes' |
  'maxBufferedResponseBytesPerIp' | 'maxBatchBytes'
> {
  const maxRequestBytes = options.maxRequestBytes ?? defaultMaxRequestBytes;
  const maxUnauthenticatedRequestBytes = options.maxUnauthenticatedRequestBytes ??
    Math.min(defaultMaxUnauthenticatedRequestBytes, maxRequestBytes);
  const maxBufferedRequestBytes = options.maxBufferedRequestBytes ?? defaultMaxBufferedRequestBytes;
  const maxBufferedRequestBytesPerIp = options.maxBufferedRequestBytesPerIp ??
    defaultPerIpRequestBufferBytes(maxBufferedRequestBytes, maxRequestBytes);
  const maxBufferedResponseBytes = options.maxBufferedResponseBytes ?? defaultMaxBufferedResponseBytes;
  const maxResponseBytes = options.maxResponseBytes ?? defaultMaxResponseBytes;
  const maxBufferedResponseBytesPerIp = options.maxBufferedResponseBytesPerIp ??
    defaultPerIpResponseBufferBytes(maxBufferedResponseBytes, Math.min(maxResponseBytes, defaultEncodedResponseBytes) * 2);
  const maxBatchBytes = options.maxBatchBytes ?? defaultMaxRequestBytes;
  return {
    maxRequestBytes,
    maxUnauthenticatedRequestBytes,
    maxBufferedRequestBytes,
    maxBufferedRequestBytesPerIp,
    maxBufferedResponseBytes,
    maxResponseBytes,
    maxBufferedResponseBytesPerIp,
    maxBatchBytes,
  };
}

function createConnectionSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'maxConnections' | 'maxConnectionsPerIp' | 'connectionsMaxIdleMs' | 'connectionsMaxReauthMs' |
  'requestReceiveTimeoutMs' | 'responseWriteTimeoutMs'
> {
  return {
    maxConnections: options.maxConnections ?? defaultMaxConnections,
    maxConnectionsPerIp: options.maxConnectionsPerIp ?? defaultMaxConnectionsPerIp,
    connectionsMaxIdleMs: options.connectionsMaxIdleMs ?? defaultConnectionsMaxIdleMs,
    connectionsMaxReauthMs: options.connectionsMaxReauthMs ?? 0,
    requestReceiveTimeoutMs: options.requestReceiveTimeoutMs ?? defaultRequestReceiveTimeoutMs,
    responseWriteTimeoutMs: options.responseWriteTimeoutMs ?? defaultResponseWriteTimeoutMs,
  };
}

function createStorageSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'producerIdExpirationMs' | 'maxTransactionTimeoutMs' | 'transaction2PcEnabled' | 'logSegmentBytes' |
  'logSegmentMs' | 'logRetentionMs' | 'logRetentionBytes' | 'logRetentionCheckIntervalMs' | 'logAppendSyncIntervalMs'
> {
  return {
    producerIdExpirationMs: options.producerIdExpirationMs ?? 86_400_000,
    maxTransactionTimeoutMs: options.maxTransactionTimeoutMs ?? 900_000,
    transaction2PcEnabled: options.transaction2PcEnabled ?? false,
    logSegmentBytes: options.logSegmentBytes ?? 1024 * 1024 * 1024,
    logSegmentMs: options.logSegmentMs ?? 604_800_000n,
    logRetentionMs: options.logRetentionMs ?? 604_800_000n,
    logRetentionBytes: options.logRetentionBytes ?? -1n,
    logRetentionCheckIntervalMs: options.logRetentionCheckIntervalMs ?? 300_000,
    logAppendSyncIntervalMs: options.logAppendSyncIntervalMs ?? 1,
  };
}

function createShareCoordinatorSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'shareCoordinatorSnapshotUpdateRecordsPerSnapshot' | 'shareCoordinatorStateTopicPruneIntervalMs' |
  'shareCoordinatorColdPartitionSnapshotIntervalMs' | 'shareCoordinatorWriteTimeoutMs'
> {
  return {
    shareCoordinatorSnapshotUpdateRecordsPerSnapshot: options.shareCoordinatorSnapshotUpdateRecordsPerSnapshot ??
      defaultShareStateSnapshotUpdateRecordsPerSnapshot,
    shareCoordinatorStateTopicPruneIntervalMs: options.shareCoordinatorStateTopicPruneIntervalMs ??
      defaultShareStateTopicPruneIntervalMs,
    shareCoordinatorColdPartitionSnapshotIntervalMs: options.shareCoordinatorColdPartitionSnapshotIntervalMs ??
      defaultShareStateColdPartitionSnapshotIntervalMs,
    shareCoordinatorWriteTimeoutMs: options.shareCoordinatorWriteTimeoutMs ?? defaultShareStateWriteTimeoutMs,
  };
}

function createSecuritySettings(options: KafkaBrokerServerOptions): SettingsFor<
  'brokerTls' | 'controllerTls' | 'saslMechanisms' | 'delegationTokenSecretKey' |
  'delegationTokenMaxLifetimeMs' | 'delegationTokenExpiryTimeMs' | 'delegationTokenExpiryCheckIntervalMs'
> {
  return {
    brokerTls: clientTlsOptions(options.tls),
    controllerTls: clientTlsOptions(options.controllerTls ?? options.tls),
    saslMechanisms: [...(options.saslMechanisms ?? [])],
    delegationTokenSecretKey: options.delegationTokenSecretKey || undefined,
    delegationTokenMaxLifetimeMs: options.delegationTokenMaxLifetimeMs ?? defaultDelegationTokenMaxLifetimeMs,
    delegationTokenExpiryTimeMs: options.delegationTokenExpiryTimeMs ?? defaultDelegationTokenExpiryTimeMs,
    delegationTokenExpiryCheckIntervalMs: options.delegationTokenExpiryCheckIntervalMs ??
      defaultDelegationTokenExpiryCheckIntervalMs,
  };
}

export function createKafkaBrokerServerSettings(options: KafkaBrokerServerOptions): KafkaBrokerServerSettings {
  const networkSettings = createNetworkSettings(options);
  const topicSettings = createTopicSettings(options);
  const requestSettings = createRequestSettings(options);
  const connectionSettings = createConnectionSettings(options);
  const storageSettings = createStorageSettings(options);
  const shareCoordinatorSettings = createShareCoordinatorSettings(options);
  validateServerTlsOptions('Kafka broker', options.tls);
  validateServerTlsOptions('Kafka controller', options.controllerTls);
  return {
    ...networkSettings,
    ...topicSettings,
    ...requestSettings,
    ...connectionSettings,
    ...storageSettings,
    ...shareCoordinatorSettings,
    ...createSecuritySettings(options),
  };
}



export function validateKafkaBrokerHostAndDefaults(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (typeof options.logDirectory !== 'string' || options.logDirectory.length === 0) {
      throw new KafkaProtocolError('Kafka log directory must not be empty');
    }
if (settings.host.length === 0 || settings.advertisedHost.length === 0 || settings.controllerBindHost.length === 0) {
      throw new KafkaProtocolError('Kafka listener host names must not be empty');
    }
if (!Number.isSafeInteger(settings.port) || settings.port < 0 || settings.port > 65535) {
      throw new KafkaProtocolError('Kafka broker port must be between 0 and 65535');
    }
if (!Number.isSafeInteger(settings.nodeId) || settings.nodeId < 0 || settings.nodeId > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker node ID must be a non-negative INT32');
    }
if (!Number.isSafeInteger(settings.defaultPartitions) || settings.defaultPartitions < 1 ||
      settings.defaultPartitions > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka default partition count must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.minInSyncReplicas) || settings.minInSyncReplicas < 1 ||
      settings.minInSyncReplicas > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka minimum in-sync replica count must be a positive INT32');
    }
}

export function validateKafkaBrokerMembership(settings: KafkaBrokerServerSettings): void {
if (settings.brokers.length === 0 || new Set(settings.brokers.map(({ nodeId }) => nodeId)).size !== settings.brokers.length ||
      !settings.brokers.some(({ nodeId }) => nodeId === settings.nodeId)) {
      throw new KafkaProtocolError('Kafka broker membership must contain unique IDs and include this node');
    }
for (const broker of settings.brokers) {
      if (!Number.isSafeInteger(broker.nodeId) || broker.nodeId < 0 || broker.nodeId > 0x7fff_ffff ||
        typeof broker.host !== 'string' || broker.host.length === 0 ||
        !Number.isSafeInteger(broker.port) || broker.port < (broker.nodeId === settings.nodeId ? 0 : 1) ||
        broker.port > 65535 ||
        (broker.rack !== undefined && broker.rack !== null && typeof broker.rack !== 'string')) {
        throw new KafkaProtocolError('Kafka broker membership contains an invalid node address');
      }
    }
if (new Set(settings.brokers.map((broker) => `${broker.host}\u0000${broker.port}`)).size !== settings.brokers.length) {
      throw new KafkaProtocolError('Kafka broker membership repeats a listener address');
    }
if (!Number.isSafeInteger(settings.defaultReplicationFactor) || settings.defaultReplicationFactor < 1 ||
      settings.defaultReplicationFactor > settings.brokers.length) {
      throw new KafkaProtocolError('Kafka default replication factor must fit the configured broker set');
    }
}

export function validateKafkaBrokerAddress(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
  validateKafkaBrokerHostAndDefaults(options, settings);
  validateKafkaBrokerMembership(settings);
}

export function validateKafkaTransactionSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.replicaLagTimeMaxMs) || settings.replicaLagTimeMaxMs < 1) {
      throw new KafkaProtocolError('Kafka replica lag time max must be a positive safe integer');
    }
if (!Number.isSafeInteger(settings.maxTransactionTimeoutMs) || settings.maxTransactionTimeoutMs < 1 ||
      settings.maxTransactionTimeoutMs > 0x7fff_ffff || typeof settings.transaction2PcEnabled !== 'boolean') {
      throw new KafkaProtocolError('Kafka transaction coordinator options contain invalid values');
    }
if ((settings.delegationTokenSecretKey !== undefined && typeof settings.delegationTokenSecretKey !== 'string') ||
      !Number.isSafeInteger(settings.delegationTokenMaxLifetimeMs) || settings.delegationTokenMaxLifetimeMs < 1 ||
      !Number.isSafeInteger(settings.delegationTokenExpiryTimeMs) || settings.delegationTokenExpiryTimeMs < 1 ||
      !Number.isSafeInteger(settings.delegationTokenExpiryCheckIntervalMs) ||
      settings.delegationTokenExpiryCheckIntervalMs < 1 || settings.delegationTokenExpiryCheckIntervalMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka delegation token settings contain invalid values');
    }
if (new Set(settings.saslMechanisms).size !== settings.saslMechanisms.length ||
      settings.saslMechanisms.some((mechanism) => mechanism !== 'SCRAM-SHA-256' &&
        mechanism !== 'SCRAM-SHA-512' && mechanism !== 'PLAIN' && mechanism !== 'OAUTHBEARER')) {
      throw new KafkaProtocolError(
        'Kafka SASL mechanisms must be unique SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, or OAUTHBEARER values',
      );
    }
}

export function validateKafkaSaslAuthenticators(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (options.plainSaslAuthenticator !== undefined && typeof options.plainSaslAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka PLAIN SASL authenticator must be a function');
    }
if (options.oauthBearerAuthenticator !== undefined && typeof options.oauthBearerAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka OAUTHBEARER authenticator must be a function');
    }
if (settings.saslMechanisms.includes('PLAIN')) {
      if (options.plainSaslAuthenticator === undefined) {
        throw new KafkaProtocolError('Kafka PLAIN SASL requires a plainSaslAuthenticator callback');
      }
      if (options.tls === undefined) {
        throw new KafkaProtocolError('Kafka PLAIN SASL requires broker TLS');
      }
    }
if (settings.saslMechanisms.includes('OAUTHBEARER')) {
      if (options.oauthBearerAuthenticator === undefined) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER requires an oauthBearerAuthenticator callback');
      }
      if (options.tls === undefined) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER requires broker TLS');
      }
    }
}

export function validateKafkaListenerSecurity(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (options.tlsClientPrincipalMapper !== undefined) {
      if (options.tls === undefined || options.tls.requestCert !== true || options.tls.rejectUnauthorized === false) {
        throw new KafkaProtocolError(
          'Kafka TLS client principal mapping requires broker TLS with verified client certificates',
        );
      }
      if (settings.saslMechanisms.length > 0) {
        throw new KafkaProtocolError('Kafka TLS client principal mapping requires SASL mechanisms to be disabled');
      }
    }
const controllerTlsOptions = options.controllerTls ?? options.tls;
if (options.controllerTlsClientPrincipalMapper !== undefined &&
      (controllerTlsOptions === undefined || controllerTlsOptions.requestCert !== true ||
        controllerTlsOptions.rejectUnauthorized === false || controllerTlsOptions.ca === undefined)) {
      throw new KafkaProtocolError(
        'Kafka controller TLS principal mapping requires a trusted CA and verified client certificates',
      );
    }
const authenticatedBrokerIdentityEnabled = settings.saslMechanisms.length > 0 ||
      options.tlsClientPrincipalMapper !== undefined;
if (!isLoopbackBindHost(settings.host) && !authenticatedBrokerIdentityEnabled) {
      throw new KafkaProtocolError(
        'Kafka broker listeners require SASL or verified client certificate identity for non-loopback access',
      );
    }
const controllerMutualTlsRequired = !isLoopbackBindHost(settings.controllerBindHost) ||
      authenticatedBrokerIdentityEnabled;
if (controllerMutualTlsRequired &&
      (controllerTlsOptions === undefined || controllerTlsOptions.requestCert !== true ||
        controllerTlsOptions.rejectUnauthorized === false || controllerTlsOptions.ca === undefined)) {
      throw new KafkaProtocolError(
        'Kafka controller listeners require mutual TLS with a trusted CA for remote access or authenticated broker configurations',
      );
    }
}

export function validateKafkaInterBrokerSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (options.interBrokerSasl !== undefined) {
      const mechanism = saslMechanismName(options.interBrokerSasl.mechanism);
      if (!mechanism || !settings.saslMechanisms.includes(mechanism)) {
        throw new KafkaProtocolError('Kafka inter-broker SASL must use a mechanism enabled on the broker listener');
      }
    }
if (options.interBrokerPrincipal !== undefined &&
      (typeof options.interBrokerPrincipal !== 'string' || options.interBrokerPrincipal.length === 0)) {
      throw new KafkaProtocolError('Kafka inter-broker principal must not be empty');
    }
if (options.interBrokerSasl?.mechanism === 'oauthbearer' && options.interBrokerPrincipal === undefined) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER inter-broker SASL requires an interBrokerPrincipal');
    }
if (settings.saslMechanisms.length > 0 && settings.brokers.length > 1 && options.interBrokerSasl === undefined) {
      throw new KafkaProtocolError('Kafka inter-broker SASL credentials are required when securing multiple brokers');
    }
}

export function validateKafkaRequestBudgets(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.maxRequestBytes) || settings.maxRequestBytes < 1 ||
      settings.maxRequestBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka request size limit must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.maxUnauthenticatedRequestBytes) || settings.maxUnauthenticatedRequestBytes < 1 ||
      settings.maxUnauthenticatedRequestBytes > settings.maxRequestBytes) {
      throw new KafkaProtocolError(
        'Kafka unauthenticated request size limit must be a positive INT32 no greater than the request size limit',
      );
    }
if (!Number.isSafeInteger(settings.maxBufferedRequestBytes) || settings.maxBufferedRequestBytes < 1 ||
      settings.maxBufferedRequestBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka aggregate buffered request limit must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.maxBufferedRequestBytesPerIp) || settings.maxBufferedRequestBytesPerIp < 1 ||
      settings.maxBufferedRequestBytesPerIp > settings.maxBufferedRequestBytes) {
      throw new KafkaProtocolError(
        'Kafka per-IP buffered request limit must be a positive INT32 no greater than the aggregate limit',
      );
    }
}

export function validateKafkaResponseBudgets(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.maxBufferedResponseBytes) || settings.maxBufferedResponseBytes < 1 ||
      settings.maxBufferedResponseBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka aggregate buffered response limit must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.maxBufferedResponseBytesPerIp) || settings.maxBufferedResponseBytesPerIp < 1 ||
      settings.maxBufferedResponseBytesPerIp > settings.maxBufferedResponseBytes) {
      throw new KafkaProtocolError(
        'Kafka per-IP buffered response limit must be a positive INT32 no greater than the aggregate limit',
      );
    }
if (!Number.isSafeInteger(settings.maxResponseBytes) || settings.maxResponseBytes < 1 ||
      settings.maxResponseBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka response size limit must be a positive INT32');
    }
if (settings.maxBufferedResponseBytes < Math.min(settings.maxResponseBytes, defaultEncodedResponseBytes) * 2) {
      throw new KafkaProtocolError('Kafka aggregate buffered response limit must fit one maximum response');
    }
if (!Number.isSafeInteger(settings.maxBatchBytes) || settings.maxBatchBytes < 61 ||
      settings.maxBatchBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka record batch size limit must be between 61 and INT32_MAX');
    }
}

export function validateKafkaConnectionSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.maxConnections) || settings.maxConnections < 0 ||
      settings.maxConnections > 0x7fff_ffff || !Number.isSafeInteger(settings.maxConnectionsPerIp) ||
      settings.maxConnectionsPerIp < 0 || settings.maxConnectionsPerIp > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.connectionsMaxIdleMs) || settings.connectionsMaxIdleMs < 0 ||
      settings.connectionsMaxIdleMs > 0x7fff_ffff || !Number.isSafeInteger(settings.requestReceiveTimeoutMs) ||
      settings.requestReceiveTimeoutMs < 0 || settings.requestReceiveTimeoutMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.responseWriteTimeoutMs) || settings.responseWriteTimeoutMs < 0 ||
      settings.responseWriteTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka connection limits must be non-negative INT32 values');
    }
if (!Number.isSafeInteger(settings.connectionsMaxReauthMs) || settings.connectionsMaxReauthMs < 0) {
      throw new KafkaProtocolError('Kafka SASL re-authentication lifetime must be a non-negative safe integer');
    }
if (options.groupInitialRebalanceDelayMs !== undefined &&
      (!Number.isSafeInteger(options.groupInitialRebalanceDelayMs) ||
        options.groupInitialRebalanceDelayMs < 0 || options.groupInitialRebalanceDelayMs > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka group initial rebalance delay must be a non-negative INT32');
    }
if (!Number.isSafeInteger(settings.producerIdExpirationMs) || settings.producerIdExpirationMs < 1 ||
      settings.producerIdExpirationMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka producer ID expiration must be a positive INT32');
    }
}

export function validateKafkaLogSegmentBytes(settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.logSegmentBytes) || settings.logSegmentBytes < 1 ||
      settings.logSegmentBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka log segment size must be a positive INT32');
    }
}

export function validateKafkaLogRetention(settings: KafkaBrokerServerSettings): void {
if (settings.logSegmentMs < 1n || settings.logSegmentMs > 0x7fff_ffff_ffff_ffffn ||
      settings.logRetentionMs < -1n || settings.logRetentionMs > 0x7fff_ffff_ffff_ffffn ||
      settings.logRetentionBytes < -1n || settings.logRetentionBytes > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(settings.logRetentionCheckIntervalMs) || settings.logRetentionCheckIntervalMs < 1 ||
      settings.logRetentionCheckIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.logAppendSyncIntervalMs) || settings.logAppendSyncIntervalMs < 0 ||
      settings.logAppendSyncIntervalMs > 1000) {
      throw new KafkaProtocolError('Kafka log segment and retention settings are invalid');
    }
}

export function validateKafkaShareCoordinator(settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot) ||
      settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot < 0 ||
      settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot > 500 ||
      !Number.isSafeInteger(settings.shareCoordinatorStateTopicPruneIntervalMs) ||
      settings.shareCoordinatorStateTopicPruneIntervalMs < 1 ||
      settings.shareCoordinatorStateTopicPruneIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.shareCoordinatorColdPartitionSnapshotIntervalMs) ||
      settings.shareCoordinatorColdPartitionSnapshotIntervalMs < 1 ||
      settings.shareCoordinatorColdPartitionSnapshotIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.shareCoordinatorWriteTimeoutMs) ||
      settings.shareCoordinatorWriteTimeoutMs < 1 || settings.shareCoordinatorWriteTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka share-state snapshot, prune, and write limits are invalid');
    }
}

export function validateKafkaStorageAndConnectionSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
  validateKafkaConnectionSettings(options, settings);
  validateKafkaLogSegmentBytes(settings);
  validateKafkaLogRetention(settings);
  validateKafkaShareCoordinator(settings);
}
