import { KafkaProtocolError } from '../errors.js';
import { type KafkaDescribeTopicPartitionsRequest } from '../protocol/topic-partitions.js';
import { type KafkaDescribeClusterRequest } from '../protocol/describe-cluster.js';
import { type KafkaDescribeProducersRequest } from '../protocol/describe-producers.js';
import { type KafkaUpdateFeaturesOptions } from '../protocol/update-features.js';
import { type KafkaControllerRegistrationRequest } from '../protocol/controller-lifecycle.js';
import { type KafkaCreateDelegationTokenRequest, type KafkaDescribeDelegationTokenRequest, type KafkaExpireDelegationTokenRequest, type KafkaRenewDelegationTokenRequest } from '../protocol/delegation-token.js';
import { type KafkaAddRaftVoterRequest, type KafkaRemoveRaftVoterRequest } from '../protocol/raft-voters.js';
import { type KafkaConsumerGroupHeartbeatRequest } from '../protocol/consumer-group.js';
import { type KafkaShareGroupDescribeRequest, type KafkaShareGroupHeartbeatRequest } from '../protocol/share.js';
import { type KafkaStreamsGroupHeartbeatRequest, type KafkaStreamsGroupTopologyDescriptionUpdateRequest } from '../protocol/streams-group.js';
import { type KafkaAlterShareGroupOffsetsRequest, type KafkaDeleteShareGroupOffsetsRequest } from '../protocol/share-offsets.js';
import { type KafkaListConfigResourcesRequest } from '../protocol/config-resources.js';
import { type KafkaGetTelemetrySubscriptionsRequest, type KafkaPushTelemetryRequest } from '../protocol/telemetry.js';
import { type KafkaAclFilter } from '../protocol/acl.js';
import { type KafkaAlterClientQuotasRequest, type KafkaDescribeClientQuotasRequest } from '../protocol/client-quotas.js';
import { KafkaConsumer, type KafkaConsumerOptions } from './kafka-consumer.js';
import { KafkaAdminApi } from './kafka-admin-api.js';
import { kafkaErrorNames as brokerErrorNames } from '../protocol/error-codes.js';
import { defaultConnectionTimeoutMs, defaultDeliveryTimeoutMs, defaultMaxFrameBytes, defaultMetadataRefreshIntervalMs, defaultProducerBatchSizeBytes, defaultProducerLingerMs, defaultRequestTimeoutMs, deriveScramSaltedPassword, metadataApiKey, metadataRequestBody, parseBrokerAddress, positiveInteger, scramMechanismId, validateScramCredentialInput } from './kafka-client-shared.js';
import type { KafkaAlterConfigsOptions, KafkaAlterPartitionReassignmentsOptions, KafkaAlterReplicaLogDirsOptions, KafkaAlterUserScramCredentialsOptions, KafkaClientOptions, KafkaCreateAclsOptions, KafkaCreatePartitionsOptions, KafkaCreateTopicsOptions, KafkaDeleteAclsOptions, KafkaDeleteGroupsOptions, KafkaDeleteOffsetsOptions, KafkaDeleteRecordsOptions, KafkaDeleteTopicsOptions, KafkaDescribeConfigsOptions, KafkaDescribeConsumerGroupsOptions, KafkaDescribeGroupsOptions, KafkaDescribeLogDirsOptions, KafkaDescribeStreamsGroupsOptions, KafkaDescribeTransactionsOptions, KafkaElectLeadersOptions, KafkaIncrementalAlterConfigsOptions, KafkaListGroupsOptions, KafkaListPartitionReassignmentsOptions, KafkaListTransactionsOptions } from './kafka-client-shared.js';
import { KafkaClientTransactions } from './kafka-client-transactions.js';
export { parseBrokerAddress } from './kafka-client-shared.js';
export type { KafkaBrokerAddress, KafkaClientOptions, KafkaSendOptions, KafkaDeleteRecordsOptions, KafkaDescribeLogDirsOptions, KafkaDescribeLogDirsBrokerResponse, KafkaAlterReplicaLogDirsOptions, KafkaAlterReplicaLogDirsBrokerResponse, KafkaElectLeadersOptions, KafkaAlterPartitionReassignmentsOptions, KafkaListPartitionReassignmentsOptions, KafkaDescribeTransactionsOptions, KafkaListTransactionsOptions, KafkaCreateTopicsOptions, KafkaCreatePartitionsOptions, KafkaDeleteTopicsOptions, KafkaCreateAclsOptions, KafkaDeleteAclsOptions, KafkaListGroupsOptions, KafkaDescribeGroupsOptions, KafkaDescribeConsumerGroupsOptions, KafkaDescribeStreamsGroupsOptions, KafkaDeleteGroupsOptions, KafkaDeleteOffsetsOptions, KafkaDescribeConfigsOptions, KafkaIncrementalAlterConfigsOptions, KafkaAlterConfigsOptions, KafkaAlterUserScramCredentialsOptions, KafkaTransactionalOffset, KafkaTransactionalGroupMetadata, KafkaRecordMetadata, KafkaDeleteRecordsResult, KafkaOffsetBounds } from './kafka-client-shared.js';

function normalizeBootstrapOptions(options: KafkaClientOptions) {
  const brokerAddresses = options.brokers ?? [];
  const controllerAddresses = options.controllers ?? [];
  if (brokerAddresses.length === 0 && controllerAddresses.length === 0) {
    throw new KafkaProtocolError('At least one Kafka bootstrap broker or controller is required');
  }
  const brokers = brokerAddresses.map(parseBrokerAddress);
  const controllers = controllerAddresses.map(parseBrokerAddress);
  const clientId = options.clientId ?? 'kafka-typescript';
  const onLog = options.onLog;
  const onRequest = options.onRequest;
  if (clientId.length === 0) {
    throw new KafkaProtocolError('Kafka client ID must not be empty');
  }
  return { brokers, controllers, clientId, onLog, onRequest };
}

function normalizeTimeoutOptions(options: KafkaClientOptions) {
  const connectionTimeoutMs = positiveInteger(
    options.connectionTimeoutMs ?? defaultConnectionTimeoutMs,
    'connectionTimeoutMs',
  );
  const requestTimeoutMs = positiveInteger(
    options.requestTimeoutMs ?? defaultRequestTimeoutMs,
    'requestTimeoutMs',
  );
  const deliveryTimeoutMs = positiveInteger(
    options.deliveryTimeoutMs ?? defaultDeliveryTimeoutMs,
    'deliveryTimeoutMs',
  );
  const metadataRefreshIntervalMs = options.metadataRefreshIntervalMs ?? defaultMetadataRefreshIntervalMs;
  if (!Number.isSafeInteger(metadataRefreshIntervalMs) || metadataRefreshIntervalMs < 0 ||
    metadataRefreshIntervalMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('metadataRefreshIntervalMs must be a non-negative INT32');
  }
  const maxFrameBytes = positiveInteger(options.maxFrameBytes ?? defaultMaxFrameBytes, 'maxFrameBytes');
  const batchSizeBytes = positiveInteger(
    options.batchSizeBytes ?? defaultProducerBatchSizeBytes,
    'batchSizeBytes',
  );
  return {
    connectionTimeoutMs,
    requestTimeoutMs,
    deliveryTimeoutMs,
    metadataRefreshIntervalMs,
    maxFrameBytes,
    batchSizeBytes,
  };
}

function normalizeProducerOptions(options: KafkaClientOptions) {
  const compression = options.compression ?? 'none';
  if (!(compression === 'none' || compression === 'gzip' || compression === 'snappy' ||
    compression === 'lz4' || compression === 'zstd')) {
    throw new KafkaProtocolError('Kafka producer compression codec must be none, gzip, snappy, lz4, or zstd');
  }
  const lingerMs = options.lingerMs ?? defaultProducerLingerMs;
  if (!Number.isSafeInteger(lingerMs) || lingerMs < 0 || lingerMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka producer linger time must be a non-negative INT32');
  }
  const idempotent = options.idempotent ?? false;
  const transactionalId = options.transactionalId;
  const enable2Pc = options.enable2Pc ?? false;
  if (transactionalId !== undefined && transactionalId.length === 0) {
    throw new KafkaProtocolError('Kafka transactional ID must not be empty');
  }
  if (enable2Pc && transactionalId === undefined) {
    throw new KafkaProtocolError('Kafka two-phase commit requires a transactional ID');
  }
  const tlsOptions = normalizeTlsOptions(options.tls);
  const saslOptions = options.sasl;
  return { compression, lingerMs, idempotent, transactionalId, enable2Pc, tlsOptions, saslOptions };
}

function normalizeTlsOptions(tls: KafkaClientOptions['tls']) {
  if (tls === true) {
    return {};
  }
  if (tls === false || tls === undefined) {
    return undefined;
  }
  return tls;
}

function normalizeKafkaClientOptions(options: KafkaClientOptions) {
  return {
    ...normalizeBootstrapOptions(options),
    ...normalizeTimeoutOptions(options),
    ...normalizeProducerOptions(options),
  };
}

export class KafkaClient extends KafkaClientTransactions {
  readonly admin = Object.freeze({
    topics: Object.freeze({
      fetchOffsetBounds: (topic: string) => this.fetchOffsetBounds(topic),
      describeTopicPartitions: (request?: KafkaDescribeTopicPartitionsRequest) =>
        this.describeTopicPartitions(request),
      describeProducers: (request: KafkaDescribeProducersRequest) => this.describeProducers(request),
      describeLogDirs: (request?: KafkaDescribeLogDirsOptions) => this.describeLogDirs(request),
      alterReplicaLogDirs: (request: KafkaAlterReplicaLogDirsOptions) => this.alterReplicaLogDirs(request),
      electLeaders: (request?: KafkaElectLeadersOptions) => this.electLeaders(request),
      alterPartitionReassignments: (request: KafkaAlterPartitionReassignmentsOptions) =>
        this.alterPartitionReassignments(request),
      listPartitionReassignments: (request?: KafkaListPartitionReassignmentsOptions) =>
        this.listPartitionReassignments(request),
      deleteRecords: (options: KafkaDeleteRecordsOptions) => this.deleteRecords(options),
      createTopics: (options: KafkaCreateTopicsOptions) => this.createTopics(options),
      createPartitions: (options: KafkaCreatePartitionsOptions) => this.createPartitions(options),
      deleteTopics: (options: KafkaDeleteTopicsOptions) => this.deleteTopics(options),
    }),
    transactions: Object.freeze({
      describeTransactions: (request: KafkaDescribeTransactionsOptions) => this.describeTransactions(request),
      listTransactions: (request?: KafkaListTransactionsOptions) => this.listTransactions(request),
    }),
    cluster: Object.freeze({
      describeMetadataQuorum: () => this.describeMetadataQuorum(),
      addRaftVoter: (request: KafkaAddRaftVoterRequest) => this.addRaftVoter(request),
      removeRaftVoter: (request: KafkaRemoveRaftVoterRequest) => this.removeRaftVoter(request),
      unregisterBroker: (brokerId: number) => this.unregisterBroker(brokerId),
      registerController: (request: KafkaControllerRegistrationRequest) => this.registerController(request),
      unregisterController: (controllerId: number) => this.unregisterController(controllerId),
      describeCluster: (request?: KafkaDescribeClusterRequest) => this.describeCluster(request),
      updateFeatures: (options: KafkaUpdateFeaturesOptions) => this.updateFeatures(options),
    }),
    security: Object.freeze({
      describeAcls: (filter: KafkaAclFilter) => this.describeAcls(filter),
      createAcls: (options: KafkaCreateAclsOptions) => this.createAcls(options),
      deleteAcls: (options: KafkaDeleteAclsOptions) => this.deleteAcls(options),
      describeUserScramCredentials: (users?: readonly string[]) => this.describeUserScramCredentials(users),
      alterUserScramCredentials: (options: KafkaAlterUserScramCredentialsOptions) =>
        this.alterUserScramCredentials(options),
      createDelegationToken: (request: KafkaCreateDelegationTokenRequest) => this.createDelegationToken(request),
      renewDelegationToken: (request: KafkaRenewDelegationTokenRequest) => this.renewDelegationToken(request),
      expireDelegationToken: (request: KafkaExpireDelegationTokenRequest) => this.expireDelegationToken(request),
      describeDelegationTokens: (request?: KafkaDescribeDelegationTokenRequest) =>
        this.describeDelegationTokens(request),
    }),
    quotas: Object.freeze({
      describeClientQuotas: (request: KafkaDescribeClientQuotasRequest) => this.describeClientQuotas(request),
      alterClientQuotas: (request: KafkaAlterClientQuotasRequest) => this.alterClientQuotas(request),
    }),
    groups: Object.freeze({
      listGroups: (options: KafkaListGroupsOptions = {}) => this.listGroups(options),
      consumerGroupHeartbeat: (request: KafkaConsumerGroupHeartbeatRequest) =>
        this.consumerGroupHeartbeat(request),
      shareGroupHeartbeat: (request: KafkaShareGroupHeartbeatRequest) => this.shareGroupHeartbeat(request),
      streamsGroupHeartbeat: (request: KafkaStreamsGroupHeartbeatRequest) => this.streamsGroupHeartbeat(request),
      streamsGroupTopologyDescriptionUpdate: (request: KafkaStreamsGroupTopologyDescriptionUpdateRequest) =>
        this.streamsGroupTopologyDescriptionUpdate(request),
      describeShareGroups: (options: KafkaShareGroupDescribeRequest) => this.describeShareGroups(options),
      alterShareGroupOffsets: (request: KafkaAlterShareGroupOffsetsRequest) => this.alterShareGroupOffsets(request),
      deleteShareGroupOffsets: (request: KafkaDeleteShareGroupOffsetsRequest) =>
        this.deleteShareGroupOffsets(request),
      describeGroups: (options: KafkaDescribeGroupsOptions) => this.describeGroups(options),
      describeConsumerGroups: (options: KafkaDescribeConsumerGroupsOptions) => this.describeConsumerGroups(options),
      describeStreamsGroups: (options: KafkaDescribeStreamsGroupsOptions) => this.describeStreamsGroups(options),
      deleteGroups: (options: KafkaDeleteGroupsOptions) => this.deleteGroups(options),
      deleteOffsets: (options: KafkaDeleteOffsetsOptions) => this.deleteOffsets(options),
    }),
    configs: Object.freeze({
      listConfigResources: (request?: KafkaListConfigResourcesRequest) => this.listConfigResources(request),
      describeConfigs: (options: KafkaDescribeConfigsOptions) => this.describeConfigs(options),
      incrementalAlterConfigs: (options: KafkaIncrementalAlterConfigsOptions) =>
        this.incrementalAlterConfigs(options),
      alterConfigs: (options: KafkaAlterConfigsOptions) => this.alterConfigs(options),
    }),
    telemetry: Object.freeze({
      getSubscriptions: (request: KafkaGetTelemetrySubscriptionsRequest) => this.getTelemetrySubscriptions(request),
      push: (request: KafkaPushTelemetryRequest) => this.pushTelemetry(request),
    }),
  });

  constructor(options: KafkaClientOptions) {
    super();
    Object.assign(this, normalizeKafkaClientOptions(options));
    this.adminApi = new KafkaAdminApi({
      requestTimeoutMs: this.requestTimeoutMs,
      metadataApiKey,
      brokerErrorNames,
      metadataRequestBody: (topics, apiVersion) => metadataRequestBody(topics, apiVersion),
      scramMechanismId: (mechanism) => scramMechanismId(mechanism),
      validateScramCredentialInput: (input) => validateScramCredentialInput(input),
      deriveScramSaltedPassword: (password, salt, iterations, mechanism) =>
        deriveScramSaltedPassword(password, salt, iterations, mechanism),
      fetchMetadata: (topics, requestTimeoutMs) => this.fetchMetadata(topics, requestTimeoutMs),
      produceError: (errorCode, topic, partition) => this.produceError(errorCode, topic, partition),
      requestToBroker: (broker, apiKey, versions, body, expectResponse, requestOptions) =>
        this.requestToBroker(broker, apiKey, versions, body, expectResponse, requestOptions),
      requestBootstrapBroker: (apiKey, versions, body, requestOptions) =>
        this.requestBootstrapBroker(apiKey, versions, body, requestOptions),
      requestBroker: (broker, apiKey, versions, body, requestOptions) =>
        this.requestBroker(broker, apiKey, versions, body, requestOptions),
      requestBrokerWithVersion: (broker, apiKey, versions, bodyForVersion, requestOptions) =>
        this.requestBrokerWithVersion(broker, apiKey, versions, bodyForVersion, requestOptions),
      requestAdminBroker: (apiKey, versions, body) => this.requestAdminBroker(apiKey, versions, body),
      requestAdminBrokerWithVersion: (apiKey, versions, bodyForVersion) =>
        this.requestAdminBrokerWithVersion(apiKey, versions, bodyForVersion),
    });
  }

  consumer(options: KafkaConsumerOptions): KafkaConsumer {
    return new KafkaConsumer(this, options);
  }
}

export type KafkaAdminClient = KafkaClient['admin'];
