export {
  KafkaBrokerError,
  KafkaProtocolError,
  KafkaTransportError,
  type KafkaBrokerErrorOptions,
} from './errors.js';
export type { KafkaLogEvent, KafkaLogHandler } from './observability.js';
export type { KafkaSASLOptions } from './client/sasl.js';
export {
  KafkaDecoder,
  KafkaEncoder,
  type TaggedField,
} from './protocol/codec.js';
export {
  KafkaClient,
  parseBrokerAddress,
  type KafkaBrokerAddress,
  type KafkaClientOptions,
  type KafkaCreatePartitionsOptions,
  type KafkaCreateTopicsOptions,
  type KafkaDeleteGroupsOptions,
  type KafkaDeleteOffsetsOptions,
  type KafkaCreateAclsOptions,
  type KafkaDeleteAclsOptions,
  type KafkaDescribeConsumerGroupsOptions,
  type KafkaDescribeStreamsGroupsOptions,
  type KafkaDescribeGroupsOptions,
  type KafkaDeleteTopicsOptions,
  type KafkaDeleteRecordsOptions,
  type KafkaDeleteRecordsResult,
  type KafkaDescribeLogDirsBrokerResponse,
  type KafkaDescribeLogDirsOptions,
  type KafkaAlterReplicaLogDirsBrokerResponse,
  type KafkaAlterReplicaLogDirsOptions,
  type KafkaElectLeadersOptions,
  type KafkaAlterPartitionReassignmentsOptions,
  type KafkaListPartitionReassignmentsOptions,
  type KafkaDescribeTransactionsOptions,
  type KafkaListTransactionsOptions,
  type KafkaListGroupsOptions,
  type KafkaAlterConfigsOptions,
  type KafkaAlterUserScramCredentialsOptions,
  type KafkaDescribeConfigsOptions,
  type KafkaIncrementalAlterConfigsOptions,
  type KafkaRecordMetadata,
  type KafkaSendOptions,
  type KafkaTransactionalOffset,
  type KafkaTransactionalGroupMetadata,
} from './client/kafka-client.js';
export {
  KafkaBrokerServer,
  type KafkaBrokerServerAddress,
  type KafkaBrokerServerOptions,
  type KafkaBrokerRequestEvent,
  type KafkaBrokerTlsOptions,
  type KafkaTlsClientPrincipalMapper,
} from './broker/server.js';
export {
  type KafkaOAuthBearerAuthenticator,
  type KafkaOAuthBearerCredentials,
  type KafkaPlainSaslAuthenticator,
  type KafkaPlainSaslCredentials,
  type KafkaSaslMechanismName,
} from './broker/scram-authenticator.js';
export {
  KafkaClientTelemetryManager,
  validateKafkaClientMetricsSubscription,
  type KafkaClientMetricsSubscription,
  type KafkaClientTelemetryClientContext,
  type KafkaClientTelemetryExporter,
  type KafkaClientTelemetryManagerOptions,
  type KafkaClientTelemetryPush,
} from './broker/client-telemetry-manager.js';
export {
  KafkaStreamsTopologyDescriptionPermanentFailure,
  KafkaStreamsTopologyDescriptionTransientFailure,
  type KafkaStreamsGroupTopologyDescriptionPlugin,
} from './broker/group-coordinator.js';
export {
  KafkaAclAuthorizer,
  kafkaAclOperations,
  kafkaAclPatternTypes,
  kafkaAclPermissions,
  kafkaAclResourceTypes,
  validateKafkaAclBinding,
  validateKafkaAclFilter,
  kafkaAclBindingKey,
  kafkaAclFilterMatches,
} from './broker/acl-authorizer.js';
export type { KafkaAclAuthorizerOptions } from './broker/acl-authorizer.js';
export {
  KafkaLogManager,
  type KafkaLogDirectoryView,
  type KafkaLogManagerOptions,
} from './storage/log-manager.js';
export {
  formatKafkaStorage,
  generateKafkaUuid,
  loadKafkaStorageDirectoryIdentity,
  loadKafkaStorageIdentity,
  type FormatKafkaStorageOptions,
  type KafkaStorageDirectoryIdentity,
  type KafkaStorageIdentity,
} from './storage/storage-format.js';
export type {
  KafkaBootstrapVoter,
  KafkaControllerEndpoint,
} from './storage/bootstrap-snapshot.js';
export {
  decodeKafkaVotersRecord,
  encodeKafkaControlRecordKey,
  encodeKafkaVotersRecord,
  kafkaVotersControlRecordType,
  validateKafkaBootstrapVoters,
} from './storage/bootstrap-snapshot.js';
export {
  KafkaPartitionLog,
  type KafkaFetchedBatches,
  type KafkaPartitionLogRuntimeConfig,
  type KafkaPartitionLogOptions,
} from './storage/partition-log.js';
export {
  KafkaConsumer,
  type KafkaConsumerHeader,
  type KafkaConsumerOptions,
  type KafkaConsumerOffsetCommit,
  type KafkaConsumerPartition,
  type KafkaConsumerRebalanceCallback,
  type KafkaConsumerRebalanceListener,
  type KafkaConsumerRecord,
} from './client/kafka-consumer.js';
export {
  KafkaConnection,
  type KafkaConnectionOptions,
  type KafkaResponse,
  type KafkaRequestOptions,
  type KafkaTLSOptions,
} from './network/kafka-connection.js';
