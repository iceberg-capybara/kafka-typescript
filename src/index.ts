export {
  KafkaBrokerError,
  KafkaProtocolError,
  KafkaTransportError,
  type KafkaBrokerErrorOptions,
} from './errors.js';
export type {
  KafkaClientRequestEvent,
  KafkaClientRequestObserver,
  KafkaLogEvent,
  KafkaLogHandler,
} from './observability.js';
export type { KafkaSASLOptions } from './client/sasl.js';
export {
  KafkaClient,
  parseBrokerAddress,
  type KafkaAdminClient,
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
  type KafkaOAuthBearerAuthenticationResult,
  type KafkaOAuthBearerCredentials,
  type KafkaPlainSaslAuthenticator,
  type KafkaPlainSaslCredentials,
  type KafkaSaslMechanismName,
} from './broker/scram-authenticator.js';
export type { KafkaClientTelemetryExporter } from './broker/client-telemetry-manager.js';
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
  formatKafkaStorage,
  generateKafkaUuid,
  type FormatKafkaStorageOptions,
} from './storage/storage-format.js';
export {
  KafkaConsumer,
  type KafkaConsumerHeader,
  type KafkaConsumerOptions,
  type KafkaConsumerPollOptions,
  type KafkaConsumerOffsetCommit,
  type KafkaConsumerPartition,
  type KafkaConsumerRebalanceCallback,
  type KafkaConsumerRebalanceListener,
  type KafkaConsumerRecord,
} from './client/kafka-consumer.js';
