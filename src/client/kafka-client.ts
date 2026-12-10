import { concurrentTransactions, duplicateSequenceNumber, fencedLeaderEpoch, kafkaStorageError, leaderNotAvailable, networkException, notEnoughReplicas, notEnoughReplicasAfterAppend, notLeaderOrFollower, replicaNotAvailable, requestTimedOut, unknownLeaderEpoch, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { pbkdf2, randomBytes } from 'node:crypto';
import { isAbsolute } from 'node:path';
import { debuglog } from 'node:util';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import {
  requestHeaderVersionForApi as requestHeaderVersion,
  responseHeaderVersionForApi as responseHeaderVersion,
} from '../protocol/frame.js';
import {
  apiVersionsKey,
  decodeApiVersionsBody,
  decodeApiVersionsResponseBody,
  encodeApiVersionsRequestBodyV3,
  negotiateApiVersion,
  type KafkaApiVersion,
} from '../protocol/api-versions.js';
import {
  decodeMetadataResponse,
  decodeMetadataResponseV1,
  encodeMetadataRequest,
  type KafkaMetadata,
  type KafkaMetadataTopicInput,
} from '../protocol/metadata.js';
import {
  decodeDescribeTopicPartitionsResponse,
  describeTopicPartitionsApiKey,
  encodeDescribeTopicPartitionsRequest,
  type KafkaDescribeTopicPartitionsRequest,
  type KafkaDescribeTopicPartitionsResponse,
} from '../protocol/topic-partitions.js';
import {
  decodeDescribeClusterResponse,
  describeClusterApiKey,
  describeClusterBrokerEndpoint,
  describeClusterControllerEndpoint,
  describeClusterMaxVersion,
  describeClusterMinVersion,
  encodeDescribeClusterRequest,
  type KafkaDescribeClusterRequest,
  type KafkaDescribeClusterResponse,
} from '../protocol/describe-cluster.js';
import {
  decodeDescribeProducersResponse,
  describeProducersApiKey,
  encodeDescribeProducersRequest,
  type KafkaDescribeProducersRequest,
  type KafkaDescribeProducersResponse,
} from '../protocol/describe-producers.js';
import {
  decodeDescribeLogDirsResponse,
  describeLogDirsApiKey,
  describeLogDirsMaxVersion,
  describeLogDirsMinVersion,
  encodeDescribeLogDirsRequest,
  type KafkaDescribeLogDirsRequestTopic,
  type KafkaDescribeLogDirsResponse,
} from '../protocol/log-dirs.js';
import {
  alterReplicaLogDirsApiKey,
  alterReplicaLogDirsMaxVersion,
  alterReplicaLogDirsMinVersion,
  decodeAlterReplicaLogDirsResponse,
  encodeAlterReplicaLogDirsRequest,
  type KafkaAlterReplicaLogDirsResponse,
} from '../protocol/alter-replica-log-dirs.js';
import {
  electLeadersApiKey,
  electLeadersMaxVersion,
  electLeadersMinVersion,
  encodeElectLeadersRequest,
  decodeElectLeadersResponse,
  preferredLeaderElection,
  uncleanLeaderElection,
  type KafkaElectLeadersResponse,
} from '../protocol/elect-leaders.js';
import {
  alterPartitionReassignmentsApiKey,
  alterPartitionReassignmentsMaxVersion,
  alterPartitionReassignmentsMinVersion,
  decodeAlterPartitionReassignmentsResponse,
  decodeListPartitionReassignmentsResponse,
  encodeAlterPartitionReassignmentsRequest,
  encodeListPartitionReassignmentsRequest,
  listPartitionReassignmentsApiKey,
  listPartitionReassignmentsMaxVersion,
  listPartitionReassignmentsMinVersion,
  type KafkaAlterPartitionReassignmentsRequest,
  type KafkaAlterPartitionReassignmentsResponse,
  type KafkaListPartitionReassignmentsRequest,
  type KafkaListPartitionReassignmentsResponse,
} from '../protocol/partition-reassignments.js';
import {
  decodeDescribeTransactionsResponse,
  decodeListTransactionsResponse,
  describeTransactionsApiKey,
  describeTransactionsMaxVersion,
  describeTransactionsMinVersion,
  encodeDescribeTransactionsRequest,
  encodeListTransactionsRequest,
  listTransactionsApiKey,
  listTransactionsMaxVersion,
  listTransactionsMinVersion,
  type KafkaDescribeTransactionsRequest,
  type KafkaDescribeTransactionsResponse,
  type KafkaDescribeTransactionState,
  type KafkaListTransactionsRequest,
  type KafkaListTransactionsResponse,
} from '../protocol/transaction-admin.js';
import {
  decodeDescribeQuorumResponse,
  describeQuorumApiKey,
  describeQuorumMaxVersion,
  describeQuorumMinVersion,
  encodeDescribeQuorumRequest,
  type KafkaDescribeQuorumResponse,
} from '../protocol/describe-quorum.js';
import {
  decodeUpdateFeaturesResponse,
  encodeUpdateFeaturesRequest,
  updateFeaturesApiKey,
  updateFeaturesMaxVersion,
  type KafkaUpdateFeaturesOptions,
  type KafkaUpdateFeaturesResponse,
} from '../protocol/update-features.js';
import {
  decodeUnregisterBrokerResponse,
  encodeUnregisterBrokerRequest,
  unregisterBrokerApiKey,
  unregisterBrokerMaxVersion,
} from '../protocol/broker-lifecycle.js';
import {
  decodeControllerLifecycleResponse,
  encodeControllerRegistrationRequest,
  encodeUnregisterControllerRequest,
  controllerRegistrationApiKey,
  controllerRegistrationMaxVersion,
  unregisterControllerApiKey,
  unregisterControllerMaxVersion,
  type KafkaControllerRegistrationRequest,
} from '../protocol/controller-lifecycle.js';
import {
  createDelegationTokenApiKey,
  createDelegationTokenMaxVersion,
  createDelegationTokenMinVersion,
  decodeCreateDelegationTokenResponse,
  decodeDescribeDelegationTokenResponse,
  decodeExpireDelegationTokenResponse,
  decodeRenewDelegationTokenResponse,
  describeDelegationTokenApiKey,
  describeDelegationTokenMaxVersion,
  describeDelegationTokenMinVersion,
  encodeCreateDelegationTokenRequest,
  encodeDescribeDelegationTokenRequest,
  encodeExpireDelegationTokenRequest,
  encodeRenewDelegationTokenRequest,
  expireDelegationTokenApiKey,
  expireDelegationTokenMaxVersion,
  expireDelegationTokenMinVersion,
  renewDelegationTokenApiKey,
  renewDelegationTokenMaxVersion,
  renewDelegationTokenMinVersion,
  type KafkaCreateDelegationTokenRequest,
  type KafkaCreateDelegationTokenResponse,
  type KafkaDescribeDelegationTokenRequest,
  type KafkaDescribeDelegationTokenResponse,
  type KafkaExpireDelegationTokenRequest,
  type KafkaExpireDelegationTokenResponse,
  type KafkaRenewDelegationTokenRequest,
  type KafkaRenewDelegationTokenResponse,
} from '../protocol/delegation-token.js';
import {
  addRaftVoterApiKey,
  addRaftVoterMaxVersion,
  decodeAddRaftVoterResponse,
  decodeRemoveRaftVoterResponse,
  encodeAddRaftVoterRequest,
  encodeRemoveRaftVoterRequest,
  removeRaftVoterApiKey,
  removeRaftVoterMaxVersion,
  type KafkaAddRaftVoterRequest,
  type KafkaAddRaftVoterResponse,
  type KafkaRemoveRaftVoterRequest,
  type KafkaRemoveRaftVoterResponse,
} from '../protocol/raft-voters.js';
import {
  decodeProduceResponse,
  encodeProduceRequest,
  encodeRecordBatch,
  produceApiKey,
  produceApiMaxVersion,
  produceApiVersion,
  type KafkaCompressionCodec,
  type KafkaProduceMessage,
} from '../protocol/produce.js';
import {
  decodeInitProducerIdResponse,
  encodeInitProducerIdRequest,
  initProducerIdApiKey,
  initProducerIdApiMaxVersion,
  initProducerIdApiMinVersion,
} from '../protocol/producer-id.js';
import {
  decodeAddOffsetsToTxnResponse,
  decodeAddPartitionsToTxnResponse,
  decodeEndTxnResponse,
  decodeTxnOffsetCommitResponse,
  encodeAddOffsetsToTxnRequest,
  encodeAddPartitionsToTxnRequest,
  encodeEndTxnRequest,
  encodeTxnOffsetCommitRequest,
  addOffsetsToTxnApiKey,
  addOffsetsToTxnApiMaxVersion,
  addPartitionsToTxnApiKey,
  addPartitionsToTxnApiMaxVersion,
  endTxnApiKey,
  endTxnApiMaxVersion,
  txnOffsetCommitApiKey,
  txnOffsetCommitApiMaxVersion,
  type KafkaTxnOffsetCommitTopic,
} from '../protocol/transaction.js';
import {
  decodeFindCoordinatorResponseV1,
  encodeFindCoordinatorRequestV1,
  findCoordinatorApiKey,
  type KafkaCoordinator,
} from '../protocol/consumer.js';
import {
  consumerGroupHeartbeatApiKey,
  decodeConsumerGroupHeartbeatResponse,
  encodeConsumerGroupHeartbeatRequest,
  type KafkaConsumerGroupHeartbeatRequest,
  type KafkaConsumerGroupHeartbeatResponse,
} from '../protocol/consumer-group.js';
import {
  consumerGroupDescribeApiKey,
  decodeConsumerGroupDescribeResponse,
  encodeConsumerGroupDescribeRequest,
  type KafkaConsumerGroupDescribeResponse,
  type KafkaDescribedConsumerGroup,
} from '../protocol/consumer-group-admin.js';
import {
  decodeShareGroupDescribeResponse,
  decodeShareGroupHeartbeatResponse,
  encodeShareGroupDescribeRequest,
  encodeShareGroupHeartbeatRequest,
  shareGroupDescribeApiKey,
  shareGroupHeartbeatApiKey,
  type KafkaShareGroupDescribeRequest,
  type KafkaShareGroupHeartbeatRequest,
  type KafkaShareGroupHeartbeatResponse,
  type KafkaDescribedShareGroup,
} from '../protocol/share.js';
import {
  decodeStreamsGroupHeartbeatResponse,
  encodeStreamsGroupHeartbeatRequest,
  decodeStreamsGroupDescribeResponse,
  encodeStreamsGroupDescribeRequest,
  decodeStreamsGroupTopologyDescriptionUpdateResponse,
  encodeStreamsGroupTopologyDescriptionUpdateRequest,
  streamsGroupHeartbeatApiKey,
  streamsGroupDescribeApiKey,
  streamsGroupTopologyDescriptionUpdateApiKey,
  type KafkaStreamsGroupHeartbeatRequest,
  type KafkaStreamsGroupHeartbeatResponse,
  type KafkaStreamsGroupDescribeRequest,
  type KafkaStreamsGroupDescribedGroup,
  type KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  type KafkaStreamsGroupTopologyDescriptionUpdateResponse,
} from '../protocol/streams-group.js';
import {
  alterShareGroupOffsetsApiKey,
  decodeAlterShareGroupOffsetsResponse,
  decodeDeleteShareGroupOffsetsResponse,
  deleteShareGroupOffsetsApiKey,
  encodeAlterShareGroupOffsetsRequest,
  encodeDeleteShareGroupOffsetsRequest,
  type KafkaAlterShareGroupOffsetsRequest,
  type KafkaAlterShareGroupOffsetsResponse,
  type KafkaDeleteShareGroupOffsetsRequest,
  type KafkaDeleteShareGroupOffsetsResponse,
} from '../protocol/share-offsets.js';
import {
  createPartitionsApiKey,
  createPartitionsApiVersion,
  createTopicsApiKey,
  createTopicsApiVersion,
  decodeCreatePartitionsResponseV1,
  decodeCreateTopicsResponseV2,
  decodeDeleteRecordsResponseV1,
  decodeDeleteTopicsResponseV1,
  deleteTopicsApiKey,
  deleteTopicsApiVersion,
  deleteRecordsApiKey,
  deleteRecordsApiVersion,
  encodeCreatePartitionsRequestV1,
  encodeCreateTopicsRequestV2,
  encodeDeleteRecordsRequestV1,
  encodeDeleteTopicsRequestV1,
  type KafkaCreatePartitionsRequestTopic,
  type KafkaCreatePartitionsResponse,
  type KafkaCreateTopicsRequestTopic,
  type KafkaCreateTopicsResponse,
  type KafkaDeleteTopicsResponse,
  type KafkaDeleteRecordsRequestTopic,
} from '../protocol/admin.js';
import {
  KafkaConnection,
  type KafkaResponse,
  type KafkaTLSOptions,
} from '../network/kafka-connection.js';
import {
  alterConfigsApiKey,
  alterConfigsMaxVersion,
  alterConfigsMinVersion,
  decodeAlterConfigsResponse,
  decodeDescribeConfigsResponse,
  decodeIncrementalAlterConfigsResponse,
  describeConfigsApiKey,
  describeConfigsMaxVersion,
  describeConfigsMinVersion,
  encodeAlterConfigsRequest,
  encodeDescribeConfigsRequest,
  encodeIncrementalAlterConfigsRequest,
  incrementalAlterConfigsApiKey,
  incrementalAlterConfigsMaxVersion,
  incrementalAlterConfigsMinVersion,
  type KafkaDescribeConfigsRequest,
  type KafkaDescribeConfigsResponse,
  type KafkaAlterConfigsRequest,
  type KafkaAlterConfigsResponse,
  type KafkaIncrementalAlterConfigsRequest,
  type KafkaIncrementalAlterConfigsResponse,
} from '../protocol/configs.js';
import {
  decodeListConfigResourcesResponse,
  encodeListConfigResourcesRequest,
  listConfigResourcesApiKey,
  listConfigResourcesMaxVersion,
  listConfigResourcesMinVersion,
  type KafkaListConfigResourcesRequest,
  type KafkaListConfigResourcesResponse,
} from '../protocol/config-resources.js';
import {
  decodeGetTelemetrySubscriptionsResponse,
  decodePushTelemetryResponse,
  encodeGetTelemetrySubscriptionsRequest,
  encodePushTelemetryRequest,
  getTelemetrySubscriptionsApiKey,
  getTelemetrySubscriptionsMaxVersion,
  getTelemetrySubscriptionsMinVersion,
  pushTelemetryApiKey,
  pushTelemetryMaxVersion,
  pushTelemetryMinVersion,
  type KafkaGetTelemetrySubscriptionsRequest,
  type KafkaGetTelemetrySubscriptionsResponse,
  type KafkaPushTelemetryRequest,
  type KafkaPushTelemetryResponse,
} from '../protocol/telemetry.js';
import {
  alterUserScramCredentialsApiKey,
  decodeAlterUserScramCredentialsResponse,
  decodeDescribeUserScramCredentialsResponse,
  describeUserScramCredentialsApiKey,
  encodeAlterUserScramCredentialsRequest,
  encodeDescribeUserScramCredentialsRequest,
  type KafkaAlterUserScramCredentialsResponse,
  type KafkaDescribeUserScramCredentialsResponse,
  type KafkaScramCredentialDeletionInput,
  type KafkaScramCredentialUpsertionInput,
  type KafkaScramMechanismName,
} from '../protocol/scram-admin.js';
import {
  aclsMaxVersion,
  aclsMinVersion,
  createAclsApiKey,
  decodeCreateAclsResponse,
  decodeDeleteAclsResponse,
  decodeDescribeAclsResponse,
  deleteAclsApiKey,
  describeAclsApiKey,
  encodeCreateAclsRequest,
  encodeDeleteAclsRequest,
  encodeDescribeAclsRequest,
  type KafkaAclBinding,
  type KafkaAclFilter,
  type KafkaCreateAclsResponse,
  type KafkaDeleteAclsResponse,
  type KafkaDescribeAclsResponse,
} from '../protocol/acl.js';
import {
  alterClientQuotasApiKey,
  clientQuotasMaxVersion,
  clientQuotasMinVersion,
  decodeAlterClientQuotasResponse,
  decodeDescribeClientQuotasResponse,
  describeClientQuotasApiKey,
  encodeAlterClientQuotasRequest,
  encodeDescribeClientQuotasRequest,
  type KafkaAlterClientQuotasRequest,
  type KafkaAlterClientQuotasResponse,
  type KafkaDescribeClientQuotasRequest,
  type KafkaDescribeClientQuotasResponse,
} from '../protocol/client-quotas.js';
import type { KafkaBroker } from '../protocol/metadata.js';
import {
  decodeDeleteGroupsResponse,
  decodeDescribeGroupsResponse,
  decodeListGroupsResponse,
  deleteGroupsApiKey,
  describeGroupsApiKey,
  encodeDeleteGroupsRequest,
  encodeDescribeGroupsRequest,
  encodeListGroupsRequest,
  listGroupsApiKey,
  type KafkaDeletedGroup,
  type KafkaDescribedGroup,
  type KafkaListedGroup,
} from '../protocol/group-admin.js';
import {
  decodeOffsetDeleteResponseV0,
  encodeOffsetDeleteRequestV0,
  offsetDeleteApiKey,
  offsetDeleteApiVersion,
  type KafkaOffsetDeleteRequestTopic,
  type KafkaOffsetDeleteResponse,
} from '../protocol/offset-admin.js';
import { KafkaConsumer, type KafkaConsumerOptions } from './kafka-consumer.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from './sasl.js';

const metadataApiKey = 3;












const defaultConnectionTimeoutMs = 10_000;
const defaultRequestTimeoutMs = 30_000;
const defaultDeliveryTimeoutMs = 120_000;
const defaultMetadataRefreshIntervalMs = 30_000;
const defaultMaxFrameBytes = 100 * 1024 * 1024;
const defaultProducerLingerMs = 5;
const initialCoordinatorRetryBackoffMs = 25;
const maxCoordinatorRetryBackoffMs = 1_000;
const topicMetadataRetryIntervalMs = 50;
const retryableProduceErrors: ReadonlySet<number> = new Set([
  unknownTopicOrPartition,
  leaderNotAvailable,
  notLeaderOrFollower,
  replicaNotAvailable,
  networkException,
  notEnoughReplicas,
  concurrentTransactions,
  kafkaStorageError,
  fencedLeaderEpoch,
  unknownLeaderEpoch,
  unknownTopicId,
]);
const retryableIdempotentProduceErrors: ReadonlySet<number> = new Set([
  ...retryableProduceErrors,
  requestTimedOut,
  notEnoughReplicasAfterAppend,
  concurrentTransactions,
]);
const producerLingerTextEncoder = new TextEncoder();
const kafkaClientDebug = debuglog('kafka:client');

class KafkaBrokerConnectionError extends KafkaTransportError {
  constructor(readonly brokerId: number, cause: unknown) {
    super(`Kafka broker ${brokerId} is unavailable`, {
      cause: cause instanceof Error ? cause : new Error(String(cause)),
    });
    this.name = 'KafkaBrokerConnectionError';
  }
}

function waitForAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return operation;
  }
  if (signal.aborted) {
    void operation.catch(() => undefined);
    return Promise.reject(signal.reason ?? new KafkaTransportError('Kafka operation aborted'));
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new KafkaTransportError('Kafka operation aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then((value) => {
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, (cause: unknown) => {
      signal.removeEventListener('abort', onAbort);
      reject(cause);
    });
  });
}

function isRetryableBootstrapConnectionFailure(cause: unknown): boolean {
  if (cause instanceof KafkaTransportError) {
    return true;
  }
  if (!(cause instanceof AggregateError)) {
    return false;
  }
  return cause.errors.length > 0 && cause.errors.every((error: unknown) => error instanceof KafkaTransportError);
}

export interface KafkaBrokerAddress {
  readonly host: string;
  readonly port: number;
}

export interface KafkaClientOptions {
  readonly brokers?: readonly string[];
  readonly controllers?: readonly string[];
  readonly clientId?: string;
  readonly connectionTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly deliveryTimeoutMs?: number;
  readonly metadataRefreshIntervalMs?: number;
  readonly maxFrameBytes?: number;
  readonly compression?: KafkaCompressionCodec;
  readonly lingerMs?: number;
  readonly idempotent?: boolean;
  readonly transactionalId?: string;
  readonly enable2Pc?: boolean;
  readonly tls?: boolean | KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
}

/** @internal */
export interface KafkaBrokerRequestOptions {
  readonly connectionScope?: object;
  readonly connectionTimeoutMs?: number;
  readonly minimumTimeoutMs?: number;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

export interface KafkaSendOptions {
  readonly topic: string;
  readonly messages: readonly KafkaProduceMessage[];
  readonly acks?: 0 | 1 | -1;
  readonly timeoutMs?: number;
}

export interface KafkaDeleteRecordsOptions {
  readonly partitions: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly offset: bigint;
  }[];
  readonly timeoutMs?: number;
}

export interface KafkaDescribeLogDirsOptions {
  readonly brokerIds?: readonly number[];
  readonly topics?: readonly KafkaDescribeLogDirsRequestTopic[] | null;
}

export interface KafkaDescribeLogDirsBrokerResponse {
  readonly brokerId: number;
  readonly response: KafkaDescribeLogDirsResponse;
}

export interface KafkaAlterReplicaLogDirsOptions {
  readonly assignments: readonly {
    readonly brokerId: number;
    readonly topic: string;
    readonly partition: number;
    readonly logDir: string;
  }[];
}

export interface KafkaAlterReplicaLogDirsBrokerResponse {
  readonly brokerId: number;
  readonly response: KafkaAlterReplicaLogDirsResponse;
}

export interface KafkaElectLeadersOptions {
  readonly electionType?: 'preferred' | 'unclean';
  readonly topicPartitions?: readonly {
    readonly topic: string;
    readonly partitions: readonly number[];
  }[] | null;
  readonly timeoutMs?: number;
}

export type KafkaAlterPartitionReassignmentsOptions = KafkaAlterPartitionReassignmentsRequest;

export type KafkaListPartitionReassignmentsOptions = KafkaListPartitionReassignmentsRequest;

export type KafkaDescribeTransactionsOptions = KafkaDescribeTransactionsRequest;

export type KafkaListTransactionsOptions = KafkaListTransactionsRequest;

export interface KafkaCreateTopicsOptions {
  readonly topics: readonly KafkaCreateTopicsRequestTopic[];
  readonly timeoutMs?: number;
  readonly validateOnly?: boolean;
}

export interface KafkaCreatePartitionsOptions {
  readonly topics: readonly KafkaCreatePartitionsRequestTopic[];
  readonly timeoutMs?: number;
  readonly validateOnly?: boolean;
}

export interface KafkaDeleteTopicsOptions {
  readonly topics: readonly string[];
  readonly timeoutMs?: number;
}

export interface KafkaCreateAclsOptions {
  readonly creations: readonly KafkaAclBinding[];
}

export interface KafkaDeleteAclsOptions {
  readonly filters: readonly KafkaAclFilter[];
}

export interface KafkaListGroupsOptions {
  readonly statesFilter?: readonly string[];
  readonly typesFilter?: readonly string[];
}

export interface KafkaDescribeGroupsOptions {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}

export interface KafkaDescribeConsumerGroupsOptions {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}

export interface KafkaDescribeStreamsGroupsOptions {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
  readonly includeTopologyDescription?: boolean;
}

export interface KafkaDeleteGroupsOptions {
  readonly groupIds: readonly string[];
}

export interface KafkaDeleteOffsetsOptions {
  readonly groupId: string;
  readonly topics: readonly KafkaOffsetDeleteRequestTopic[];
}

export interface KafkaDescribeConfigsOptions {
  readonly resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configurationKeys?: readonly string[] | null;
  }[];
  readonly includeSynonyms?: boolean;
  readonly includeDocumentation?: boolean;
}

export interface KafkaIncrementalAlterConfigsOptions {
  readonly resources: KafkaIncrementalAlterConfigsRequest['resources'];
  readonly validateOnly?: boolean;
}

export interface KafkaAlterConfigsOptions {
  readonly resources: KafkaAlterConfigsRequest['resources'];
  readonly validateOnly?: boolean;
}

export interface KafkaAlterUserScramCredentialsOptions {
  readonly deletions?: readonly KafkaScramCredentialDeletionInput[];
  readonly upsertions?: readonly KafkaScramCredentialUpsertionInput[];
}

export interface KafkaTransactionalOffset {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly leaderEpoch?: number;
  readonly metadata?: string | null;
}

export interface KafkaTransactionalGroupMetadata {
  readonly generationIdOrMemberEpoch: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
}

export interface KafkaRecordMetadata {
  readonly topic: string;
  readonly partition: number;
  readonly baseOffset: bigint | null;
}

export interface KafkaDeleteRecordsResult {
  readonly topic: string;
  readonly partition: number;
  readonly lowWatermark: bigint;
}

interface KafkaBrokerConnection {
  readonly connection: KafkaConnection;
  readonly apiVersions: readonly KafkaApiVersion[];
}

interface PendingIdempotentBatch {
  readonly key: string;
  readonly topic: string;
  readonly partition: number;
  readonly recordSet: Uint8Array;
  readonly baseSequence: number;
  readonly recordCount: number;
  readonly timeoutMs: number;
  readonly deliveryDeadlineMs: number;
  readonly transactionalId: string | null;
}

interface BufferedProduceCall {
  readonly messages: readonly KafkaProduceMessage[];
  readonly resolve: (metadata: readonly KafkaRecordMetadata[]) => void;
  readonly reject: (cause: unknown) => void;
}

interface PendingBufferedProduceBatch {
  readonly topic: string;
  readonly acks: 0 | 1 | -1;
  readonly timeoutMs: number;
  deliveryDeadlineMs: number;
  readonly calls: BufferedProduceCall[];
  readonly ready: Promise<void>;
  readonly release: () => void;
  operation: Promise<void>;
  estimatedBytes: number;
  timer: ReturnType<typeof setTimeout> | undefined;
  cancelled: Error | undefined;
}

function snapshotProduceMessage(message: KafkaProduceMessage): KafkaProduceMessage {
  const copyBytes = (value: string | Uint8Array | null) =>
    value instanceof Uint8Array ? new Uint8Array(value) : value;
  return {
    ...message,
    ...(message.key === undefined ? {} : { key: copyBytes(message.key) }),
    value: copyBytes(message.value),
    ...(message.headers === undefined ? {} : {
      headers: message.headers.map((header) => ({
        ...header,
        value: copyBytes(header.value),
      })),
    }),
  };
}

function estimateProduceMessageBytes(message: KafkaProduceMessage): number {
  const byteLength = (value: string | Uint8Array | null | undefined): number => {
    if (value === null || value === undefined) return 0;
    return typeof value === 'string' ? producerLingerTextEncoder.encode(value).byteLength : value.byteLength;
  };
  return 128 + byteLength(message.key) + byteLength(message.value) +
    (message.headers?.reduce((size, header) =>
      size + producerLingerTextEncoder.encode(header.key).byteLength + byteLength(header.value) + 16, 0) ?? 0);
}

const brokerErrorNames = new Map([
  [1, 'OFFSET_OUT_OF_RANGE'],
  [3, 'UNKNOWN_TOPIC_OR_PARTITION'],
  [5, 'LEADER_NOT_AVAILABLE'],
  [6, 'NOT_LEADER_OR_FOLLOWER'],
  [7, 'REQUEST_TIMED_OUT'],
  [10, 'MESSAGE_TOO_LARGE'],
  [14, 'COORDINATOR_LOAD_IN_PROGRESS'],
  [15, 'COORDINATOR_NOT_AVAILABLE'],
  [16, 'NOT_COORDINATOR'],
  [17, 'INVALID_TOPIC_EXCEPTION'],
  [38, 'INVALID_REPLICATION_FACTOR'],
  [39, 'INVALID_REPLICA_ASSIGNMENT'],
  [24, 'INVALID_GROUP_ID'],
  [29, 'TOPIC_AUTHORIZATION_FAILED'],
  [31, 'CLUSTER_AUTHORIZATION_FAILED'],
  [41, 'NOT_CONTROLLER'],
  [42, 'INVALID_REQUEST'],
  [80, 'PREFERRED_LEADER_NOT_AVAILABLE'],
  [83, 'ELIGIBLE_LEADERS_NOT_AVAILABLE'],
  [84, 'ELECTION_NOT_NEEDED'],
  [60, 'REASSIGNMENT_IN_PROGRESS'],
  [85, 'NO_REASSIGNMENT_IN_PROGRESS'],
  [108, 'NEW_LEADER_ELECTED'],
  [109, 'BROKER_ID_NOT_REGISTERED'],
  [68, 'NON_EMPTY_GROUP'],
  [69, 'GROUP_ID_NOT_FOUND'],
  [86, 'GROUP_SUBSCRIBED_TO_TOPIC'],
  [44, 'POLICY_VIOLATION'],
  [45, 'OUT_OF_ORDER_SEQUENCE_NUMBER'],
  [46, 'DUPLICATE_SEQUENCE_NUMBER'],
  [47, 'INVALID_PRODUCER_EPOCH'],
  [48, 'INVALID_TXN_STATE'],
  [53, 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED'],
  [50, 'INVALID_TRANSACTION_TIMEOUT'],
  [51, 'CONCURRENT_TRANSACTIONS'],
  [56, 'KAFKA_STORAGE_ERROR'],
  [33, 'UNSUPPORTED_SASL_MECHANISM'],
  [34, 'ILLEGAL_SASL_STATE'],
  [35, 'UNSUPPORTED_VERSION'],
  [58, 'SASL_AUTHENTICATION_FAILED'],
  [61, 'DELEGATION_TOKEN_AUTH_DISABLED'],
  [62, 'DELEGATION_TOKEN_NOT_FOUND'],
  [63, 'DELEGATION_TOKEN_OWNER_MISMATCH'],
  [64, 'DELEGATION_TOKEN_REQUEST_NOT_ALLOWED'],
  [65, 'DELEGATION_TOKEN_AUTHORIZATION_FAILED'],
  [66, 'DELEGATION_TOKEN_EXPIRED'],
  [67, 'INVALID_PRINCIPAL_TYPE'],
  [91, 'RESOURCE_NOT_FOUND'],
  [105, 'TRANSACTIONAL_ID_NOT_FOUND'],
  [92, 'DUPLICATE_RESOURCE'],
  [93, 'UNACCEPTABLE_CREDENTIAL'],
  [95, 'INVALID_UPDATE_VERSION'],
  [96, 'FEATURE_UPDATE_FAILED'],
  [90, 'PRODUCER_FENCED'],
  [120, 'TRANSACTION_ABORTABLE'],
  [100, 'UNKNOWN_TOPIC_ID'],
  [110, 'FENCED_MEMBER_EPOCH'],
  [111, 'UNRELEASED_INSTANCE_ID'],
  [112, 'UNSUPPORTED_ASSIGNOR'],
  [113, 'STALE_MEMBER_EPOCH'],
  [114, 'MISMATCHED_ENDPOINT_TYPE'],
  [115, 'UNSUPPORTED_ENDPOINT_TYPE'],
  [128, 'INVALID_REGULAR_EXPRESSION'],
  [126, 'DUPLICATE_VOTER'],
  [127, 'VOTER_NOT_FOUND'],
  [136, 'CONTROLLER_ID_NOT_REGISTERED'],
]);

export function parseBrokerAddress(value: string): KafkaBrokerAddress {
  const address = value.trim();
  const ipv6 = /^\[([^\]]+)\]:(\d+)$/u.exec(address);
  const host = ipv6?.[1] ?? address.slice(0, address.lastIndexOf(':'));
  const portValue = ipv6?.[2] ?? address.slice(address.lastIndexOf(':') + 1);
  if (!host || (!ipv6 && (address.indexOf(':') !== address.lastIndexOf(':')))) {
    throw new KafkaProtocolError(`Invalid Kafka bootstrap address: ${value}`);
  }
  const port = Number(portValue);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) {
    throw new KafkaProtocolError(`Invalid Kafka bootstrap port: ${portValue}`);
  }
  return { host, port };
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a positive INT32`);
  }
  return value;
}

function scramMechanismId(mechanism: KafkaScramMechanismName): 1 | 2 {
  return mechanism === 'SCRAM-SHA-256' ? 1 : 2;
}

function validateScramCredentialInput(input: KafkaScramCredentialUpsertionInput): void {
  const iterations = input.iterations ?? 4_096;
  if (input.name.length === 0 || input.name.includes('\0') ||
    typeof input.password !== 'string' || input.password.includes('\0') ||
    !Number.isSafeInteger(iterations) || iterations < 4_096 || iterations > 16_384) {
    throw new KafkaProtocolError('Kafka SCRAM credential name, password, or iteration count is invalid');
  }
}

function deriveScramSaltedPassword(
  password: string,
  salt: Uint8Array,
  iterations: number,
  mechanism: 1 | 2,
): Promise<Buffer> {
  const keyLength = mechanism === 1 ? 32 : 64;
  const digest = mechanism === 1 ? 'sha256' : 'sha512';
  return new Promise((resolve, reject) => {
    pbkdf2(password, salt, iterations, keyLength, digest, (error, derivedKey) => {
      if (error) {
        reject(error);
      } else {
        resolve(derivedKey);
      }
    });
  });
}

function metadataRequestBody(topics: readonly KafkaMetadataTopicInput[] | undefined, apiVersion: number): Uint8Array {
  return encodeMetadataRequest(apiVersion, topics ?? null, true);
}

function assertMetadataSuccess(metadata: KafkaMetadata): void {
  const errorCode = metadata.errorCode ?? 0;
  if (errorCode !== 0) {
    const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
    throw new KafkaBrokerError(errorCode, `Kafka Metadata failed: ${errorName}`);
  }
}

function mergeKafkaMetadata(
  previous: KafkaMetadata | undefined,
  next: KafkaMetadata,
  requestedTopics: readonly KafkaMetadataTopicInput[] | undefined,
): KafkaMetadata {
  let topics = next.topics;
  if (previous !== undefined && requestedTopics !== undefined) {
    const mergedTopics = [...previous.topics];
    for (const replacement of next.topics) {
      const index = mergedTopics.findIndex((current) =>
        (replacement.topicId !== undefined && current.topicId === replacement.topicId) ||
        (replacement.name !== null && current.name === replacement.name));
      if (index < 0) {
        mergedTopics.push(replacement);
      } else {
        mergedTopics[index] = replacement;
      }
    }
    topics = mergedTopics;
  }
  return {
    ...next,
    brokers: next.brokers.length > 0 ? next.brokers : previous?.brokers ?? [],
    topics,
    ...(next.clusterId === undefined && previous?.clusterId !== undefined
      ? { clusterId: previous.clusterId }
      : {}),
    ...(next.controllerId === undefined && previous?.controllerId !== undefined
      ? { controllerId: previous.controllerId }
      : {}),
    ...(next.clusterAuthorizedOperations === undefined && previous?.clusterAuthorizedOperations !== undefined
      ? { clusterAuthorizedOperations: previous.clusterAuthorizedOperations }
      : {}),
  };
}

function canRefreshMetadataFromAnotherBroker(cause: unknown): boolean {
  return cause instanceof KafkaTransportError || cause instanceof AggregateError;
}

async function requestApiVersions(connection: KafkaConnection): Promise<readonly KafkaApiVersion[]> {
  const legacyResponse = await connection.request({
    apiKey: apiVersionsKey,
    apiVersion: 0,
    body: new Uint8Array(0),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  });
  const legacyVersions = decodeApiVersionsBody(legacyResponse.body);
  negotiateApiVersion(legacyVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
  const supportedRange = legacyVersions.find(({ apiKey }) => apiKey === apiVersionsKey);
  if (!supportedRange || supportedRange.maxVersion < 3) {
    return legacyVersions;
  }
  try {
    const response = await connection.request({
      apiKey: apiVersionsKey,
      apiVersion: 3,
      body: encodeApiVersionsRequestBodyV3(),
      requestHeaderVersion: requestHeaderVersion(apiVersionsKey, 3),
      responseHeaderVersion: responseHeaderVersion(apiVersionsKey, 3),
    });
    const versions = decodeApiVersionsResponseBody(3, response.body).versions;
    negotiateApiVersion(versions, apiVersionsKey, { minimum: 0, maximum: 0 });
    return versions;
  } catch (cause) {
    if (connection.connected) {
      return legacyVersions;
    }
    throw cause;
  }
}

function emptyTransactionDescription(
  transactionalId: string,
  errorCode: number,
): KafkaDescribeTransactionState {
  return {
    errorCode,
    transactionalId,
    transactionState: '',
    transactionTimeoutMs: 0,
    transactionStartTimeMs: -1n,
    producerId: -1n,
    producerEpoch: -1,
    topics: [],
  };
}

export class KafkaClient {
  readonly admin = Object.freeze({
    topics: Object.freeze({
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

  private state: 'new' | 'connecting' | 'connected' | 'closed' = 'new';
  private connection: KafkaConnection | undefined;
  private connectionTask: Promise<void> | undefined;
  private controllerBootstrapConnection: KafkaBrokerConnection | undefined;
  private controllerBootstrapTask: Promise<KafkaBrokerConnection> | undefined;
  private apiVersionList: readonly KafkaApiVersion[] = [];
  private metadataValue: KafkaMetadata | undefined;
  private readonly brokers: readonly KafkaBrokerAddress[];
  private readonly controllers: readonly KafkaBrokerAddress[];
  private readonly clientId: string;
  private readonly connectionTimeoutMs: number;
  private readonly requestTimeoutMs: number;
  private readonly deliveryTimeoutMs: number;
  private readonly metadataRefreshIntervalMs: number;
  private readonly maxFrameBytes: number;
  private readonly compression: KafkaCompressionCodec;
  private readonly lingerMs: number;
  private readonly idempotent: boolean;
  private readonly transactionalId: string | undefined;
  private readonly enable2Pc: boolean;
  private readonly tlsOptions: KafkaTLSOptions | undefined;
  private readonly saslOptions: KafkaSASLOptions | undefined;
  private readonly nodeConnections = new Map<number, KafkaBrokerConnection>();
  private readonly pendingNodeConnections = new Map<number, Promise<KafkaBrokerConnection>>();
  private readonly scopedNodeConnections = new Map<object, Map<number, KafkaBrokerConnection>>();
  private readonly pendingScopedNodeConnections = new Map<object, Map<number, Promise<KafkaBrokerConnection>>>();
  private readonly openingNodeConnections = new Set<KafkaConnection>();
  private metadataRefreshTimer: ReturnType<typeof setInterval> | undefined;
  private metadataRefreshTask: Promise<void> | undefined;
  private metadataRequestsInFlight = 0;
  private readonly producerSequences = new Map<string, number>();
  private readonly pendingIdempotentBatches = new Map<string, PendingIdempotentBatch>();
  private readonly bufferedSendPreparations = new Set<Promise<void>>();
  private pendingBufferedProduceBatch: PendingBufferedProduceBatch | undefined;
  private producerId: bigint | undefined;
  private producerEpoch = -1;
  private idempotentSendTail: Promise<void> = Promise.resolve();
  private transactionCoordinator: KafkaCoordinator | undefined;
  private readonly transactionPartitions = new Set<string>();
  private transactionActive = false;
  private transactionProducerIdentity: { readonly producerId: bigint; readonly producerEpoch: number } | undefined;
  private transactionFailure: Error | undefined;
  private nextPartition = 0;

  constructor(options: KafkaClientOptions) {
    const brokers = options.brokers ?? [];
    const controllers = options.controllers ?? [];
    if (brokers.length === 0 && controllers.length === 0) {
      throw new KafkaProtocolError('At least one Kafka bootstrap broker or controller is required');
    }
    this.brokers = brokers.map(parseBrokerAddress);
    this.controllers = controllers.map(parseBrokerAddress);
    this.clientId = options.clientId ?? 'kafka-typescript';
    if (this.clientId.length === 0) {
      throw new KafkaProtocolError('Kafka client ID must not be empty');
    }
    this.connectionTimeoutMs = positiveInteger(
      options.connectionTimeoutMs ?? defaultConnectionTimeoutMs,
      'connectionTimeoutMs',
    );
    this.requestTimeoutMs = positiveInteger(
      options.requestTimeoutMs ?? defaultRequestTimeoutMs,
      'requestTimeoutMs',
    );
    this.deliveryTimeoutMs = positiveInteger(
      options.deliveryTimeoutMs ?? defaultDeliveryTimeoutMs,
      'deliveryTimeoutMs',
    );
    this.metadataRefreshIntervalMs = options.metadataRefreshIntervalMs ?? defaultMetadataRefreshIntervalMs;
    if (!Number.isSafeInteger(this.metadataRefreshIntervalMs) || this.metadataRefreshIntervalMs < 0 ||
      this.metadataRefreshIntervalMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('metadataRefreshIntervalMs must be a non-negative INT32');
    }
    this.maxFrameBytes = positiveInteger(
      options.maxFrameBytes ?? defaultMaxFrameBytes,
      'maxFrameBytes',
    );
    this.compression = options.compression ?? 'none';
    if (!(this.compression === 'none' || this.compression === 'gzip' || this.compression === 'snappy' ||
      this.compression === 'lz4' || this.compression === 'zstd')) {
      throw new KafkaProtocolError('Kafka producer compression codec must be none, gzip, snappy, lz4, or zstd');
    }
    this.lingerMs = options.lingerMs ?? defaultProducerLingerMs;
    if (!Number.isSafeInteger(this.lingerMs) || this.lingerMs < 0 || this.lingerMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka producer linger time must be a non-negative INT32');
    }
    this.idempotent = options.idempotent ?? false;
    this.transactionalId = options.transactionalId;
    this.enable2Pc = options.enable2Pc ?? false;
    if (this.transactionalId !== undefined && this.transactionalId.length === 0) {
      throw new KafkaProtocolError('Kafka transactional ID must not be empty');
    }
    if (this.enable2Pc && this.transactionalId === undefined) {
      throw new KafkaProtocolError('Kafka two-phase commit requires a transactional ID');
    }
    this.tlsOptions = options.tls === true
      ? {}
      : options.tls === false || options.tls === undefined
        ? undefined
        : options.tls;
    this.saslOptions = options.sasl;
  }

  get connected(): boolean {
    return (this.state === 'connected' && this.connection?.connected === true) ||
      this.controllerBootstrapConnection?.connection.connected === true ||
      [...this.nodeConnections.values()].some(({ connection }) => connection.connected);
  }

  get apiVersions(): readonly KafkaApiVersion[] {
    return this.apiVersionList.length > 0
      ? this.apiVersionList
      : this.controllerBootstrapConnection?.apiVersions ??
        [...this.nodeConnections.values()][0]?.apiVersions ?? [];
  }

  get metadataSnapshot(): KafkaMetadata | undefined {
    return this.metadataValue;
  }

  consumer(options: KafkaConsumerOptions): KafkaConsumer {
    return new KafkaConsumer(this, options);
  }

  private isClosed(): boolean {
    return this.state === 'closed';
  }

  private startMetadataRefreshTimer(): void {
    if (this.metadataRefreshIntervalMs === 0 || this.metadataRefreshTimer !== undefined || this.isClosed()) {
      return;
    }
    this.metadataRefreshTimer = setInterval(() => {
      if (this.metadataRequestsInFlight > 0 || this.metadataRefreshTask !== undefined || this.isClosed()) {
        return;
      }
      const task = this.fetchMetadata().then(() => undefined).catch((cause: unknown) => {
        kafkaClientDebug('periodic metadata refresh failed: %O', cause);
      }).finally(() => {
        if (this.metadataRefreshTask === task) {
          this.metadataRefreshTask = undefined;
        }
      });
      this.metadataRefreshTask = task;
    }, this.metadataRefreshIntervalMs);
    this.metadataRefreshTimer.unref?.();
  }

  async connect(): Promise<void> {
    return this.connectInternal();
  }

  private async connectInternal(deadlineMs?: number): Promise<void> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    if (this.brokers.length === 0) {
      throw new KafkaProtocolError('Kafka broker bootstrap addresses are required for broker APIs');
    }
    if (this.state === 'connected' && this.connection?.connected) {
      return;
    }
    if (this.connectionTask) {
      return this.connectionTask;
    }
    this.connection?.close();
    this.connection = undefined;
    const opening = this.connectToBootstrapBroker(deadlineMs);
    this.connectionTask = opening;
    try {
      await opening;
    } finally {
      if (this.connectionTask === opening) {
        this.connectionTask = undefined;
      }
    }
  }

  private async connectToBootstrapBroker(deadlineMs?: number): Promise<void> {
    this.state = 'connecting';
    const failures: Error[] = [];
    for (let brokerIndex = 0; brokerIndex < this.brokers.length; brokerIndex += 1) {
      const broker = this.brokers[brokerIndex];
      if (!broker) {
        continue;
      }
      const remainingMs = deadlineMs === undefined ? undefined : deadlineMs - Date.now();
      if (remainingMs !== undefined && remainingMs <= 0) {
        failures.push(new KafkaTransportError('Kafka Produce delivery deadline expired'));
        break;
      }
      const brokerAttemptTimeoutMs = remainingMs === undefined
        ? undefined
        : Math.max(1, Math.floor(remainingMs / (this.brokers.length - brokerIndex)));
      const connection = new KafkaConnection({
        ...broker,
        clientId: this.clientId,
        connectionTimeoutMs: brokerAttemptTimeoutMs === undefined
          ? this.connectionTimeoutMs
          : Math.max(1, Math.min(this.connectionTimeoutMs, brokerAttemptTimeoutMs)),
        requestTimeoutMs: brokerAttemptTimeoutMs === undefined
          ? this.requestTimeoutMs
          : Math.max(1, Math.min(this.requestTimeoutMs, brokerAttemptTimeoutMs)),
        maxFrameBytes: this.maxFrameBytes,
        ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
      });
      this.connection = connection;
      const deadlineTimer = brokerAttemptTimeoutMs === undefined
        ? undefined
        : setTimeout(() => connection.close(), brokerAttemptTimeoutMs);
      try {
        await connection.connect();
        const apiVersions = await requestApiVersions(connection);
        negotiateApiVersion(apiVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
        await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
        const metadataVersion = negotiateApiVersion(
          apiVersions,
          metadataApiKey,
          { minimum: 0, maximum: 13 },
        );
        const metadataResponse = await connection.request({
          apiKey: metadataApiKey,
          apiVersion: metadataVersion,
          body: metadataRequestBody(undefined, metadataVersion),
          requestHeaderVersion: requestHeaderVersion(metadataApiKey, metadataVersion),
          responseHeaderVersion: responseHeaderVersion(metadataApiKey, metadataVersion),
        });
        const metadata = decodeMetadataResponse(metadataVersion, metadataResponse.body);
        assertMetadataSuccess(metadata);
        if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
          throw new KafkaTransportError('Kafka Produce delivery deadline expired');
        }
        if (this.state !== 'connecting') {
          throw new KafkaTransportError('Kafka client closed during connection setup');
        }
        this.connection = connection;
        this.apiVersionList = apiVersions;
        this.metadataValue = mergeKafkaMetadata(this.metadataValue, metadata, undefined);
        this.cacheMatchingBrokerConnections(connection, apiVersions, this.metadataValue, broker);
        this.state = 'connected';
        this.startMetadataRefreshTimer();
        return;
      } catch (cause) {
        connection.close();
        if (this.connection === connection) {
          this.connection = undefined;
        }
        if (this.isClosed()) {
          throw new KafkaTransportError('Kafka client closed during connection setup', { cause });
        }
        failures.push(cause instanceof Error ? cause : new Error(String(cause)));
        if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
          break;
        }
      } finally {
        if (deadlineTimer !== undefined) {
          clearTimeout(deadlineTimer);
        }
      }
    }
    this.state = 'new';
    throw new AggregateError(failures, 'Unable to connect to any Kafka bootstrap broker');
  }

  private async connectForDeliveryDeadline(deadlineMs: number): Promise<void> {
    let lastFailure: Error | undefined;
    for (let attempt = 0; Date.now() < deadlineMs; attempt += 1) {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        const deadline = new Promise<void>((_resolve, reject) => {
          deadlineTimer = setTimeout(() => {
            reject(new KafkaTransportError('Kafka Produce delivery deadline expired'));
          }, remainingMs);
        });
        await Promise.race([this.connectInternal(deadlineMs), deadline]);
        if (Date.now() >= deadlineMs) {
          throw new KafkaTransportError('Kafka Produce delivery deadline expired');
        }
        return;
      } catch (cause) {
        if (this.isClosed() || !isRetryableBootstrapConnectionFailure(cause)) {
          throw cause;
        }
        lastFailure = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka bootstrap connection failed', { cause });
        const retryRemainingMs = deadlineMs - Date.now();
        if (retryRemainingMs <= 0) {
          break;
        }
        await new Promise((resolve) => {
          setTimeout(resolve, Math.min(25 * (attempt + 1), 250, retryRemainingMs));
        });
      } finally {
        if (deadlineTimer !== undefined) {
          clearTimeout(deadlineTimer);
        }
      }
    }
    throw lastFailure ?? new KafkaTransportError('Kafka Produce delivery deadline expired');
  }

  async fetchMetadata(
    topics?: readonly KafkaMetadataTopicInput[],
    requestTimeoutMs?: number,
  ): Promise<KafkaMetadata> {
    const timeoutMs = requestTimeoutMs === undefined
      ? undefined
      : positiveInteger(requestTimeoutMs, 'requestTimeoutMs');
    this.metadataRequestsInFlight += 1;
    try {
      let bootstrapError: unknown;
      try {
        await this.connect();
        const connection = this.connection;
        if (!connection) {
          throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
        }
        const version = negotiateApiVersion(
          this.apiVersionList,
          metadataApiKey,
          { minimum: 0, maximum: 13 },
        );
        const response = await connection.request({
          apiKey: metadataApiKey,
          apiVersion: version,
          body: metadataRequestBody(topics, version),
          requestHeaderVersion: requestHeaderVersion(metadataApiKey, version),
          responseHeaderVersion: responseHeaderVersion(metadataApiKey, version),
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
        });
        const metadata = decodeMetadataResponse(version, response.body);
        assertMetadataSuccess(metadata);
        const merged = mergeKafkaMetadata(this.metadataValue, metadata, topics);
        this.metadataValue = merged;
        this.cacheMatchingBrokerConnections(connection, this.apiVersionList, merged);
        return merged;
      } catch (cause) {
        if (this.isClosed() || !canRefreshMetadataFromAnotherBroker(cause)) {
          throw cause;
        }
        bootstrapError = cause;
      }

      const knownBrokers = this.metadataValue?.brokers ?? [];
      if (knownBrokers.length === 0) {
        throw bootstrapError;
      }
      const failures: unknown[] = [bootstrapError];
      for (const broker of knownBrokers) {
        try {
          const { response, apiVersion } = await this.requestToBrokerWithVersion(
            broker,
            metadataApiKey,
            { minimum: 0, maximum: 13 },
            (version) => metadataRequestBody(topics, version),
            true,
            timeoutMs === undefined ? {} : { timeoutMs },
          );
          if (!response) {
            throw new KafkaProtocolError('Kafka broker returned no Metadata response');
          }
          const metadata = decodeMetadataResponse(apiVersion, response.body);
          assertMetadataSuccess(metadata);
          const merged = mergeKafkaMetadata(this.metadataValue, metadata, topics);
          this.metadataValue = merged;
          const brokerConnection = this.nodeConnections.get(broker.nodeId);
          if (brokerConnection) {
            this.cacheMatchingBrokerConnections(
              brokerConnection.connection,
              brokerConnection.apiVersions,
              merged,
            );
          }
          return merged;
        } catch (cause) {
          if (!canRefreshMetadataFromAnotherBroker(cause)) {
            throw cause;
          }
          failures.push(cause);
        }
      }
      throw new AggregateError(failures, 'Kafka Metadata failed on the bootstrap and known brokers');
    } finally {
      this.metadataRequestsInFlight -= 1;
    }
  }

  /** @internal */
  async describeTopicPartitions(
    request: KafkaDescribeTopicPartitionsRequest = {},
  ): Promise<KafkaDescribeTopicPartitionsResponse> {
    const response = await this.requestBootstrapBroker(
      describeTopicPartitionsApiKey,
      { minimum: 0, maximum: 0 },
      encodeDescribeTopicPartitionsRequest(request),
    );
    return decodeDescribeTopicPartitionsResponse(response.body);
  }

  /** @internal */
  async describeProducers(
    request: KafkaDescribeProducersRequest,
  ): Promise<KafkaDescribeProducersResponse> {
    if (request.topics.length === 0) {
      return { throttleTimeMs: 0, topics: [] };
    }
    const metadata = await this.fetchMetadata([...new Set(request.topics.map(({ name }) => name))]);
    const metadataTopics = new Map(metadata.topics
      .filter((topic): topic is typeof topic & { readonly name: string } => topic.name !== null)
      .map((topic) => [topic.name, topic]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const brokerRequests = new Map<number, Map<string, Set<number>>>();
    const bootstrapRequests = new Map<string, Set<number>>();
    for (const topicRequest of request.topics) {
      const topicMetadata = metadataTopics.get(topicRequest.name);
      for (const partitionIndex of topicRequest.partitionIndexes) {
        const partitionMetadata = topicMetadata?.errorCode === 0
          ? topicMetadata.partitions.find((candidate) => candidate.partitionIndex === partitionIndex &&
            candidate.errorCode === 0)
          : undefined;
        const broker = partitionMetadata ? brokers.get(partitionMetadata.leaderId) : undefined;
        const target = broker ? brokerRequests.get(broker.nodeId) ?? new Map<string, Set<number>>() :
          bootstrapRequests;
        if (broker) {
          brokerRequests.set(broker.nodeId, target);
        }
        const partitions = target.get(topicRequest.name) ?? new Set<number>();
        partitions.add(partitionIndex);
        target.set(topicRequest.name, partitions);
      }
    }

    const results = new Map<string, Map<number, KafkaDescribeProducersResponse['topics'][number]['partitions'][number]>>();
    const record = (response: KafkaDescribeProducersResponse): void => {
      for (const topic of response.topics) {
        const partitions = results.get(topic.name) ?? new Map();
        for (const partition of topic.partitions) {
          partitions.set(partition.partitionIndex, partition);
        }
        results.set(topic.name, partitions);
      }
    };
    const encodeTopicRequests = (topics: Map<string, Set<number>>) => [...topics.entries()].map(([name, indexes]) => ({
      name,
      partitionIndexes: [...indexes],
    }));
    const brokerResults = await Promise.all([...brokerRequests.entries()].map(async ([nodeId, topics]) => {
      const broker = brokers.get(nodeId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${nodeId}`);
      }
      const { response } = await this.requestToBrokerWithVersion(
        broker,
        describeProducersApiKey,
        { minimum: 0, maximum: 0 },
        (apiVersion) => encodeDescribeProducersRequest(apiVersion, { topics: encodeTopicRequests(topics) }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return a DescribeProducers response');
      }
      return decodeDescribeProducersResponse(0, response.body);
    }));
    let throttleTimeMs = 0;
    for (const response of brokerResults) {
      record(response);
      throttleTimeMs = Math.max(throttleTimeMs, response.throttleTimeMs);
    }
    if (bootstrapRequests.size > 0) {
      const response = await this.requestBootstrapBroker(
        describeProducersApiKey,
        { minimum: 0, maximum: 0 },
        encodeDescribeProducersRequest(0, { topics: encodeTopicRequests(bootstrapRequests) }),
      );
      const decoded = decodeDescribeProducersResponse(0, response.body);
      record(decoded);
      throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    }
    const topics = request.topics.map((topicRequest) => ({
      name: topicRequest.name,
      partitions: topicRequest.partitionIndexes.map((partitionIndex) =>
        results.get(topicRequest.name)?.get(partitionIndex) ?? {
          partitionIndex,
          errorCode: 3,
          errorMessage: null,
          activeProducers: [],
        }),
    }));
    return { throttleTimeMs, topics };
  }

  /** @internal */
  async describeLogDirs(
    request: KafkaDescribeLogDirsOptions = {},
  ): Promise<readonly KafkaDescribeLogDirsBrokerResponse[]> {
    if (request.brokerIds?.length === 0) {
      return [];
    }
    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const brokerIds = request.brokerIds === undefined
      ? metadata.brokers.map(({ nodeId }) => nodeId)
      : [...new Set(request.brokerIds)];
    const targets = brokerIds.map((brokerId) => {
      const broker = brokers.get(brokerId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${brokerId}`);
      }
      return broker;
    });
    const results = await Promise.all(targets.map(async (broker) => {
      const { response, apiVersion } = await this.requestToBrokerWithVersion(
        broker,
        describeLogDirsApiKey,
        { minimum: describeLogDirsMinVersion, maximum: describeLogDirsMaxVersion },
        (version) => encodeDescribeLogDirsRequest(version, { topics: request.topics ?? null }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return a DescribeLogDirs response');
      }
      const decoded = decodeDescribeLogDirsResponse(apiVersion, response.body);
      if (decoded.errorCode !== 0) {
        const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
        throw new KafkaBrokerError(decoded.errorCode, `Kafka DescribeLogDirs failed: ${errorName}`);
      }
      return { brokerId: broker.nodeId, response: decoded };
    }));
    return results.sort((left, right) => left.brokerId - right.brokerId);
  }

  /** @internal */
  async alterReplicaLogDirs(
    request: KafkaAlterReplicaLogDirsOptions,
  ): Promise<readonly KafkaAlterReplicaLogDirsBrokerResponse[]> {
    if (request.assignments.length === 0) {
      return [];
    }
    const byBroker = new Map<number, Map<string, Map<string, Set<number>>>>();
    const requestedPaths = new Map<string, string>();
    for (const assignment of request.assignments) {
      if (!Number.isSafeInteger(assignment.brokerId) || assignment.brokerId < 0 ||
        assignment.brokerId > 0x7fff_ffff || !Number.isSafeInteger(assignment.partition) ||
        assignment.partition < 0 || assignment.partition > 0x7fff_ffff ||
        assignment.topic.length === 0 || !isAbsolute(assignment.logDir)) {
        throw new KafkaProtocolError(
          'AlterReplicaLogDirs assignments require valid broker, topic, partition, and absolute log directory values',
        );
      }
      const replicaKey = `${assignment.brokerId}\u0000${assignment.topic}\u0000${assignment.partition}`;
      const previousPath = requestedPaths.get(replicaKey);
      if (previousPath !== undefined && previousPath !== assignment.logDir) {
        throw new KafkaProtocolError('A Kafka replica cannot be assigned to multiple log directories in one request');
      }
      requestedPaths.set(replicaKey, assignment.logDir);
      const directories = byBroker.get(assignment.brokerId) ?? new Map<string, Map<string, Set<number>>>();
      byBroker.set(assignment.brokerId, directories);
      const topics = directories.get(assignment.logDir) ?? new Map<string, Set<number>>();
      directories.set(assignment.logDir, topics);
      const partitions = topics.get(assignment.topic) ?? new Set<number>();
      topics.set(assignment.topic, partitions);
      partitions.add(assignment.partition);
    }

    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const requests = [...byBroker.entries()].map(([brokerId, directories]) => {
      const broker = brokers.get(brokerId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${brokerId}`);
      }
      const dirs = [...directories.entries()].map(([path, topics]) => ({
        path,
        topics: [...topics.entries()].map(([name, partitions]) => ({ name, partitions: [...partitions] })),
      }));
      return { broker, dirs };
    });
    const results = await Promise.all(requests.map(async ({ broker, dirs }) => {
      const { response, apiVersion } = await this.requestToBrokerWithVersion(
        broker,
        alterReplicaLogDirsApiKey,
        { minimum: alterReplicaLogDirsMinVersion, maximum: alterReplicaLogDirsMaxVersion },
        (version) => encodeAlterReplicaLogDirsRequest(version, { dirs }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return an AlterReplicaLogDirs response');
      }
      return { brokerId: broker.nodeId, response: decodeAlterReplicaLogDirsResponse(apiVersion, response.body) };
    }));
    return results.sort((left, right) => left.brokerId - right.brokerId);
  }

  /** @internal */
  async electLeaders(request: KafkaElectLeadersOptions = {}): Promise<KafkaElectLeadersResponse> {
    const electionType = request.electionType === 'unclean' ? uncleanLeaderElection : preferredLeaderElection;
    const timeoutMs = request.timeoutMs ?? 60_000;
    const topicPartitions = request.topicPartitions ?? null;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('ElectLeaders timeout must be a non-negative INT32');
    }
    if (topicPartitions !== null) {
      for (const topic of topicPartitions) {
        if (typeof topic.topic !== 'string' || topic.topic.length === 0 ||
          topic.partitions.some((partition) => !Number.isSafeInteger(partition) || partition < 0 ||
            partition > 0x7fff_ffff)) {
          throw new KafkaProtocolError(
            'ElectLeaders topic partitions require a topic name and non-negative INT32 partition indexes',
          );
        }
      }
    }
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      electLeadersApiKey,
      {
        minimum: electionType === uncleanLeaderElection ? 1 : electLeadersMinVersion,
        maximum: electLeadersMaxVersion,
      },
      (version) => encodeElectLeadersRequest(version, { electionType, topicPartitions, timeoutMs }),
    );
    const decoded = decodeElectLeadersResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode, `Kafka ElectLeaders failed: ${errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async alterPartitionReassignments(
    request: KafkaAlterPartitionReassignmentsOptions,
  ): Promise<KafkaAlterPartitionReassignmentsResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      alterPartitionReassignmentsApiKey,
      { minimum: alterPartitionReassignmentsMinVersion, maximum: alterPartitionReassignmentsMaxVersion },
      (version) => encodeAlterPartitionReassignmentsRequest(version, request),
    );
    const decoded = decodeAlterPartitionReassignmentsResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(
        decoded.errorCode,
        `Kafka AlterPartitionReassignments failed: ${errorName}`,
      );
    }
    return decoded;
  }

  /** @internal */
  async listPartitionReassignments(
    request: KafkaListPartitionReassignmentsOptions = {},
  ): Promise<KafkaListPartitionReassignmentsResponse> {
    const { response } = await this.requestAdminBrokerWithVersion(
      listPartitionReassignmentsApiKey,
      { minimum: listPartitionReassignmentsMinVersion, maximum: listPartitionReassignmentsMaxVersion },
      () => encodeListPartitionReassignmentsRequest(request),
    );
    const decoded = decodeListPartitionReassignmentsResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(
        decoded.errorCode,
        `Kafka ListPartitionReassignments failed: ${errorName}`,
      );
    }
    return decoded;
  }

  /** @internal */
  async describeTransactions(
    request: KafkaDescribeTransactionsOptions,
  ): Promise<KafkaDescribeTransactionsResponse> {
    const results = await Promise.all(request.transactionalIds.map(async (transactionalId) => {
      if (transactionalId.length === 0) {
        return {
          throttleTimeMs: 0,
          state: emptyTransactionDescription(transactionalId, 42),
        };
      }
      try {
        const { response } = await this.requestTransactionCoordinator(
          transactionalId,
          describeTransactionsApiKey,
          { minimum: describeTransactionsMinVersion, maximum: describeTransactionsMaxVersion },
          () => encodeDescribeTransactionsRequest({ transactionalIds: [transactionalId] }),
          (body) => decodeDescribeTransactionsResponse(body).transactionStates[0]?.errorCode ?? 0,
        );
        const decoded = decodeDescribeTransactionsResponse(response.body);
        const state = decoded.transactionStates.find((candidate) => candidate.transactionalId === transactionalId);
        if (!state) {
          throw new KafkaProtocolError(`DescribeTransactions response omitted ${transactionalId}`);
        }
        return { throttleTimeMs: decoded.throttleTimeMs, state };
      } catch (cause) {
        if (!(cause instanceof KafkaBrokerError)) {
          throw cause;
        }
        return {
          throttleTimeMs: 0,
          state: emptyTransactionDescription(transactionalId, cause.errorCode),
        };
      }
    }));
    return {
      throttleTimeMs: results.reduce((maximum, result) => Math.max(maximum, result.throttleTimeMs), 0),
      transactionStates: results.map(({ state }) => state),
    };
  }

  /** @internal */
  async listTransactions(
    request: KafkaListTransactionsOptions = {},
  ): Promise<KafkaListTransactionsResponse> {
    const metadata = await this.fetchMetadata(['__transaction_state']);
    const stateTopic = metadata.topics.find(({ name }) => name === '__transaction_state');
    const leaders = new Set((stateTopic?.errorCode === 0 ? stateTopic.partitions : [])
      .filter(({ leaderId }) => leaderId >= 0)
      .map(({ leaderId }) => leaderId));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const targets = [...leaders].map((nodeId) => brokers.get(nodeId)).filter((broker) => broker !== undefined);
    const responses = targets.length === 0
      ? [await this.requestAdminBrokerWithVersion(
        listTransactionsApiKey,
        { minimum: listTransactionsMinVersion, maximum: listTransactionsMaxVersion },
        (version) => encodeListTransactionsRequest(version, request),
      ).then(({ response }) => decodeListTransactionsResponse(response.body))]
      : await Promise.all(targets.map(async (broker) => {
        const { response } = await this.requestToBrokerWithVersion(
          broker,
          listTransactionsApiKey,
          { minimum: listTransactionsMinVersion, maximum: listTransactionsMaxVersion },
          (version) => encodeListTransactionsRequest(version, request),
        );
        if (!response) {
          throw new KafkaProtocolError('Kafka broker did not return a ListTransactions response');
        }
        return decodeListTransactionsResponse(response.body);
      }));
    const failed = responses.find(({ errorCode }) => errorCode !== 0);
    if (failed) {
      const errorName = brokerErrorNames.get(failed.errorCode) ?? `Kafka error ${failed.errorCode}`;
      throw new KafkaBrokerError(failed.errorCode, `Kafka ListTransactions failed: ${errorName}`);
    }
    const transactionStates = new Map(responses.flatMap(({ transactionStates: states }) =>
      states.map((state) => [state.transactionalId, state] as const)));
    return {
      throttleTimeMs: responses.reduce((maximum, response) => Math.max(maximum, response.throttleTimeMs), 0),
      errorCode: 0,
      unknownStateFilters: [...new Set(responses.flatMap(({ unknownStateFilters }) => unknownStateFilters))],
      transactionStates: [...transactionStates.values()].sort((left, right) =>
        left.transactionalId.localeCompare(right.transactionalId)),
    };
  }

  /** @internal */
  async describeMetadataQuorum(): Promise<KafkaDescribeQuorumResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      describeQuorumApiKey,
      { minimum: describeQuorumMinVersion, maximum: describeQuorumMaxVersion },
      (version) => encodeDescribeQuorumRequest(version, {
        topics: [{ name: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] }],
      }),
    );
    const decoded = decodeDescribeQuorumResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka DescribeQuorum failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<KafkaAddRaftVoterResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      addRaftVoterApiKey,
      { minimum: 0, maximum: addRaftVoterMaxVersion },
      (version) => encodeAddRaftVoterRequest(version, request),
    );
    const decoded = decodeAddRaftVoterResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka AddRaftVoter failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<KafkaRemoveRaftVoterResponse> {
    const { response } = await this.requestAdminBrokerWithVersion(
      removeRaftVoterApiKey,
      { minimum: 0, maximum: removeRaftVoterMaxVersion },
      () => encodeRemoveRaftVoterRequest(request),
    );
    const decoded = decodeRemoveRaftVoterResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka RemoveRaftVoter failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async unregisterBroker(brokerId: number): Promise<void> {
    const { response } = await this.requestAdminBrokerWithVersion(
      unregisterBrokerApiKey,
      { minimum: 0, maximum: unregisterBrokerMaxVersion },
      (version) => encodeUnregisterBrokerRequest(version, { brokerId }),
    );
    const decoded = decodeUnregisterBrokerResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka UnregisterBroker failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async registerController(request: KafkaControllerRegistrationRequest): Promise<void> {
    const controllerConnection = await this.connectionForControllerBootstrap();
    const apiVersion = negotiateApiVersion(controllerConnection.apiVersions, controllerRegistrationApiKey, {
      minimum: 0,
      maximum: controllerRegistrationMaxVersion,
    });
    const response = await controllerConnection.connection.request({
      apiKey: controllerRegistrationApiKey,
      apiVersion,
      body: encodeControllerRegistrationRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersion(controllerRegistrationApiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(controllerRegistrationApiKey, apiVersion),
    });
    const decoded = decodeControllerLifecycleResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka ControllerRegistration failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async unregisterController(controllerId: number): Promise<void> {
    const { response } = await this.requestAdminBrokerWithVersion(
      unregisterControllerApiKey,
      { minimum: 0, maximum: unregisterControllerMaxVersion },
      (version) => encodeUnregisterControllerRequest(version, { controllerId }),
    );
    const decoded = decodeControllerLifecycleResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka UnregisterController failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async describeCluster(
    request: KafkaDescribeClusterRequest = {},
  ): Promise<KafkaDescribeClusterResponse> {
    const endpointType = request.endpointType ?? describeClusterBrokerEndpoint;
    const useControllerEndpoint = endpointType === describeClusterControllerEndpoint;
    let connection: KafkaConnection;
    let apiVersions: readonly KafkaApiVersion[];
    if (useControllerEndpoint) {
      const controllerConnection = await this.connectionForControllerBootstrap();
      connection = controllerConnection.connection;
      apiVersions = controllerConnection.apiVersions;
    } else {
      await this.connect();
      const brokerConnection = this.connection;
      if (!brokerConnection) {
        throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
      }
      connection = brokerConnection;
      apiVersions = this.apiVersionList;
    }
    const apiVersion = negotiateApiVersion(apiVersions, describeClusterApiKey, {
      minimum: describeClusterMinVersion,
      maximum: describeClusterMaxVersion,
    });
    const response = await connection.request({
      apiKey: describeClusterApiKey,
      apiVersion,
      body: encodeDescribeClusterRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersion(describeClusterApiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(describeClusterApiKey, apiVersion),
    });
    const result = decodeDescribeClusterResponse(apiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode,
        `Kafka DescribeCluster failed: ${result.errorMessage ?? errorName}`);
    }
    return result;
  }

  /** @internal */
  async requestBootstrapBroker(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const connection = this.connection;
    if (!connection) {
      throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    return connection.request({
      apiKey,
      apiVersion,
      body,
      requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      ...(requestOptions.timeoutMs === undefined ? {} : { timeoutMs: requestOptions.timeoutMs }),
      ...(requestOptions.signal === undefined ? {} : { signal: requestOptions.signal }),
    });
  }

  /** @internal */
  async requestBroker(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const response = await this.requestToBroker(broker, apiKey, supportedVersions, body, true, requestOptions);
    if (!response) {
      throw new KafkaProtocolError('Kafka broker did not return a response');
    }
    return response;
  }

  /** @internal */
  async requestBrokerWithVersion(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const brokerConnection = await waitForAbort(this.connectionForBroker(
      broker,
      requestOptions.connectionScope,
      requestOptions.connectionTimeoutMs,
    ), requestOptions.signal);
    const apiVersion = negotiateApiVersion(brokerConnection.apiVersions, apiKey, supportedVersions);
    try {
      const response = await brokerConnection.connection.request({
        apiKey,
        apiVersion,
        body: bodyForVersion(apiVersion),
        requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
        ...(requestOptions.minimumTimeoutMs === undefined
          ? {}
          : { minimumTimeoutMs: requestOptions.minimumTimeoutMs }),
        ...(requestOptions.timeoutMs === undefined ? {} : { timeoutMs: requestOptions.timeoutMs }),
        ...(requestOptions.signal === undefined ? {} : { signal: requestOptions.signal }),
      });
      return { response, apiVersion };
    } catch (cause) {
      if (!brokerConnection.connection.connected) {
        this.removeBrokerConnection(broker.nodeId, requestOptions.connectionScope);
      }
      throw cause;
    }
  }

  private async requestAdminBroker(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
  ): Promise<KafkaResponse> {
    return (await this.requestAdminBrokerWithVersion(apiKey, supportedVersions, () => body)).response;
  }

  private async requestAdminBrokerWithVersion(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    const metadataResponse = await this.requestBootstrapBroker(
      metadataApiKey,
      { minimum: 1, maximum: 1 },
      metadataRequestBody([], 1),
    );
    const metadata = decodeMetadataResponseV1(metadataResponse.body);
    const controller = metadata.brokers.find(({ nodeId }) => nodeId === metadata.controllerId);
    if (controller) {
      const brokerConnection = await this.connectionForBroker(controller);
      const apiVersion = negotiateApiVersion(brokerConnection.apiVersions, apiKey, supportedVersions);
      const response = await brokerConnection.connection.request({
        apiKey,
        apiVersion,
        body: bodyForVersion(apiVersion),
        requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      });
      return { response, apiVersion };
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    const response = await this.requestBootstrapBroker(
      apiKey,
      { minimum: apiVersion, maximum: apiVersion },
      bodyForVersion(apiVersion),
    );
    return { response, apiVersion };
  }

  async send(options: KafkaSendOptions): Promise<readonly KafkaRecordMetadata[]> {
    const deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs;
    const timeoutMs = this.validateSendOptions(options);
    if (this.lingerMs > 0) {
      return this.sendBuffered(options, timeoutMs, deliveryDeadlineMs);
    }
    await this.connectForDeliveryDeadline(deliveryDeadlineMs);
    return this.sendImmediately(options, timeoutMs, false, deliveryDeadlineMs);
  }

  async flush(): Promise<void> {
    while (this.bufferedSendPreparations.size > 0) {
      await Promise.all([...this.bufferedSendPreparations]);
    }
    await this.flushPendingBufferedProduceBatch();
    await this.idempotentSendTail;
  }

  private validateSendOptions(options: KafkaSendOptions): number {
    if (!options.topic || options.topic.length > 249) {
      throw new KafkaProtocolError('Kafka topic name must contain between 1 and 249 characters');
    }
    if (options.messages.length === 0) {
      throw new KafkaProtocolError('At least one Kafka record is required');
    }
    const acks = options.acks ?? -1;
    const timeoutMs = options.timeoutMs ?? this.requestTimeoutMs;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Produce timeout must be a non-negative INT32');
    }
    if (this.idempotent || this.transactionalId !== undefined) {
      if (acks !== -1) {
        throw new KafkaProtocolError('Idempotent Kafka produce requires acks=-1');
      }
      if (this.transactionalId !== undefined && !this.transactionActive) {
        throw new KafkaProtocolError('Begin a Kafka transaction before sending transactional records');
      }
      if (this.transactionFailure) {
        throw this.transactionFailure;
      }
    }
    return timeoutMs;
  }

  private async sendImmediately(
    options: KafkaSendOptions,
    timeoutMs: number,
    alreadySerialized = false,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
  ): Promise<readonly KafkaRecordMetadata[]> {
    const acks = options.acks ?? -1;
    if (this.idempotent || this.transactionalId !== undefined) {
      if (acks !== -1) {
        throw new KafkaProtocolError('Idempotent Kafka produce requires acks=-1');
      }
      if (this.transactionalId !== undefined && !this.transactionActive) {
        throw new KafkaProtocolError('Begin a Kafka transaction before sending transactional records');
      }
      if (this.transactionFailure) {
        throw this.transactionFailure;
      }
      if (alreadySerialized) {
        return this.sendIdempotently(options, timeoutMs, deliveryDeadlineMs);
      }
      const operation = this.idempotentSendTail.then(async () => {
        try {
          return await this.sendIdempotently(options, timeoutMs, deliveryDeadlineMs);
        } catch (cause) {
          if (this.transactionalId !== undefined) {
            this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
          }
          throw cause;
        }
      });
      this.idempotentSendTail = operation.then(() => undefined, () => undefined);
      return operation;
    }
    const metadata = await this.topicMetadata(options.topic, deliveryDeadlineMs);
    const partitions = [...metadata.partitions].sort((left, right) =>
      left.partitionIndex - right.partitionIndex);
    if (partitions.length === 0) {
      throw new KafkaBrokerError(3, `Kafka topic ${options.topic} has no partitions`, {
        topic: options.topic,
      });
    }

    const recordsByPartition = new Map<number, KafkaProduceMessage[]>();
    for (const message of options.messages) {
      const partition = this.selectPartition(message, partitions, options.topic);
      const records = recordsByPartition.get(partition.partitionIndex) ?? [];
      records.push(message);
      recordsByPartition.set(partition.partitionIndex, records);
    }

    let currentMetadata = this.metadataValue;
    if (!currentMetadata) {
      throw new KafkaTransportError('Kafka metadata is unavailable for Produce');
    }
    let pendingPartitions = new Map<number, KafkaProduceMessage[]>(recordsByPartition);
    const resultsByPartition = new Map<number, KafkaRecordMetadata>();
    let lastRetriableError: Error | undefined;
    const retryDeadline = deliveryDeadlineMs;
    const waitBeforeRetry = async (attempt: number): Promise<boolean> => {
      const remainingMs = retryDeadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(25 * (attempt + 1), 250, remainingMs)));
      return true;
    };
    for (let attempt = 0; pendingPartitions.size > 0; attempt += 1) {
      const remainingMs = retryDeadline - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      if (attempt > 0) {
        try {
          currentMetadata = await this.fetchMetadata([options.topic], Math.min(this.requestTimeoutMs, remainingMs));
        } catch (cause) {
          lastRetriableError = cause instanceof Error
            ? cause
            : new KafkaTransportError('Kafka metadata refresh failed', { cause });
          await waitBeforeRetry(attempt);
          continue;
        }
      }
      const currentTopic = currentMetadata.topics.find((candidate) => candidate.name === options.topic);
      if (!currentTopic) {
        lastRetriableError = this.produceError(unknownTopicOrPartition, options.topic);
        if (!await waitBeforeRetry(attempt)) {
          break;
        }
        continue;
      }
      if (currentTopic.errorCode !== 0) {
        const cause = this.produceError(currentTopic.errorCode, options.topic);
        if (!retryableProduceErrors.has(currentTopic.errorCode)) {
          throw cause;
        }
        lastRetriableError = cause;
        if (!await waitBeforeRetry(attempt)) {
          break;
        }
        continue;
      }
      const brokers = new Map(currentMetadata.brokers.map((broker) => [broker.nodeId, broker]));
      const retryPartitions = new Map<number, KafkaProduceMessage[]>();
      const requestsByBroker = new Map<number, {
        readonly broker: typeof currentMetadata.brokers[number];
        readonly partitions: Array<{ partition: number; messages: readonly KafkaProduceMessage[] }>;
      }>();
      for (const [partitionIndex, messages] of pendingPartitions) {
        const partition = currentTopic.partitions.find((candidate) => candidate.partitionIndex === partitionIndex);
        if (!partition) {
          throw new KafkaProtocolError(`Kafka metadata omitted partition ${partitionIndex}`);
        }
        if (partition.errorCode !== 0) {
          const cause = this.produceError(partition.errorCode, options.topic, partitionIndex);
          if (!retryableProduceErrors.has(partition.errorCode)) {
            throw cause;
          }
          retryPartitions.set(partitionIndex, messages);
          lastRetriableError = cause;
          continue;
        }
        if (partition.leaderId < 0) {
          retryPartitions.set(partitionIndex, messages);
          lastRetriableError = this.produceError(5, options.topic, partitionIndex);
          continue;
        }
        const broker = brokers.get(partition.leaderId);
        if (!broker) {
          throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partition.leaderId}`);
        }
        const request = requestsByBroker.get(broker.nodeId) ?? { broker, partitions: [] };
        request.partitions.push({ partition: partitionIndex, messages });
        requestsByBroker.set(broker.nodeId, request);
      }

      const brokerResults = await Promise.all([...requestsByBroker.values()].map(async ({ broker, partitions: data }) => {
        try {
          const requestRemainingMs = retryDeadline - Date.now();
          if (requestRemainingMs <= 0) {
            lastRetriableError = new KafkaTransportError('Kafka Produce delivery deadline expired');
            for (const { partition, messages } of data) {
              retryPartitions.set(partition, [...messages]);
            }
            return {
              partitions: data,
              results: [],
              retry: undefined as KafkaBrokerConnectionError | undefined,
            };
          }
          const { response, apiVersion } = await this.requestToBrokerWithVersion(
            broker,
            produceApiKey,
            { minimum: produceApiVersion, maximum: produceApiMaxVersion },
            (version) => encodeProduceRequest(version, {
              acks,
              timeoutMs,
              topics: [{
                name: options.topic,
                ...(currentTopic.topicId === undefined ? {} : { topicId: currentTopic.topicId }),
                partitions: data.map(({ partition, messages }) => ({
                  partitionIndex: partition,
                  records: messages,
                  batchOptions: { compression: this.compression },
                })),
              }],
            }, this.maxFrameBytes),
            acks !== 0,
            {
              connectionTimeoutMs: Math.min(this.connectionTimeoutMs, requestRemainingMs),
              timeoutMs: Math.min(this.requestTimeoutMs, requestRemainingMs),
            },
          );
          if (acks === 0) {
            return {
              partitions: data,
              results: data.map(({ partition }) => ({ partition, errorCode: 0, baseOffset: null })),
              retry: undefined as KafkaBrokerConnectionError | undefined,
            };
          }
          if (!response) {
            throw new KafkaProtocolError('Kafka broker returned no Produce response');
          }
          const decoded = decodeProduceResponse(apiVersion, response.body);
          const topicResponse = decoded.topics.find(({ name, topicId }) =>
            currentTopic.topicId !== undefined && topicId !== undefined
              ? topicId === currentTopic.topicId
              : name === options.topic);
          return {
            partitions: data,
            results: data.map(({ partition }) => {
              const partitionResponse = topicResponse?.partitions.find(
                ({ partitionIndex }) => partitionIndex === partition,
              );
              if (!partitionResponse) {
                throw new KafkaProtocolError(
                  `Kafka Produce response omitted ${options.topic} partition ${partition}`,
                );
              }
              return {
                partition,
                errorCode: partitionResponse.errorCode,
                baseOffset: partitionResponse.baseOffset,
              };
            }),
            retry: undefined as KafkaBrokerConnectionError | undefined,
          };
        } catch (cause) {
          if (cause instanceof KafkaBrokerConnectionError) {
            return { partitions: data, results: [], retry: cause };
          }
          throw cause;
        }
      }));
      for (const brokerResult of brokerResults) {
        if (brokerResult.retry) {
          for (const { partition, messages } of brokerResult.partitions) {
            retryPartitions.set(partition, [...messages]);
          }
          lastRetriableError = brokerResult.retry;
          continue;
        }
        for (const result of brokerResult.results) {
        if (result.errorCode === 0) {
          resultsByPartition.set(result.partition, {
            topic: options.topic,
            partition: result.partition,
            baseOffset: result.baseOffset,
          });
        } else if (acks !== 0 && retryableProduceErrors.has(result.errorCode)) {
          retryPartitions.set(result.partition, pendingPartitions.get(result.partition) ?? []);
          lastRetriableError = this.produceError(result.errorCode, options.topic, result.partition);
        } else {
          throw this.produceError(result.errorCode, options.topic, result.partition);
        }
        }
      }
      pendingPartitions = retryPartitions;
      if (pendingPartitions.size > 0 && !await waitBeforeRetry(attempt)) {
        break;
      }
    }
    if (pendingPartitions.size > 0) {
      throw lastRetriableError ?? new KafkaTransportError('Kafka Produce delivery deadline expired');
    }
    return [...recordsByPartition.keys()].map((partition) => {
      const result = resultsByPartition.get(partition);
      if (!result) {
        throw new KafkaProtocolError(`Kafka Produce response omitted ${options.topic} partition ${partition}`);
      }
      return result;
    });
  }

  private async enqueueBufferedSend(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
    onEnqueued: () => void,
  ): Promise<readonly KafkaRecordMetadata[]> {
    const metadata = await this.topicMetadata(options.topic, deliveryDeadlineMs);
    const partitions = [...metadata.partitions].sort((left, right) =>
      left.partitionIndex - right.partitionIndex);
    if (partitions.length === 0) {
      throw new KafkaBrokerError(3, `Kafka topic ${options.topic} has no partitions`, {
        topic: options.topic,
      });
    }

    const messages = options.messages.map((message) => {
      const selectedPartition = this.selectPartition(message, partitions, options.topic);
      return snapshotProduceMessage({ ...message, partition: selectedPartition.partitionIndex });
    });
    const estimatedBytes = messages.reduce(
      (total, message) => total + estimateProduceMessageBytes(message),
      0,
    );
    const acks = options.acks ?? -1;
    let batch = this.pendingBufferedProduceBatch;
    if (batch && (batch.topic !== options.topic || batch.acks !== acks || batch.timeoutMs !== timeoutMs ||
      batch.estimatedBytes + estimatedBytes > this.maxFrameBytes)) {
      void this.flushPendingBufferedProduceBatch().catch(() => undefined);
      batch = undefined;
    }

    let resolveCall!: (result: readonly KafkaRecordMetadata[]) => void;
    let rejectCall!: (cause: unknown) => void;
    const result = new Promise<readonly KafkaRecordMetadata[]>((resolve, reject) => {
      resolveCall = resolve;
      rejectCall = reject;
    });
    const call: BufferedProduceCall = { messages, resolve: resolveCall, reject: rejectCall };

    if (!batch) {
      let release!: () => void;
      const ready = new Promise<void>((resolve) => { release = resolve; });
      batch = {
        topic: options.topic,
        acks,
        timeoutMs,
        deliveryDeadlineMs,
        calls: [],
        ready,
        release,
        operation: Promise.resolve(),
        estimatedBytes: 0,
        timer: undefined,
        cancelled: undefined,
      };
      const scheduledBatch = batch;
      const operation = this.idempotentSendTail.then(async () => {
        await scheduledBatch.ready;
        try {
          if (scheduledBatch.cancelled) {
            throw scheduledBatch.cancelled;
          }
          const calls = [...scheduledBatch.calls];
          const combinedMessages = calls.flatMap((pendingCall) => pendingCall.messages);
          const produced = await this.sendImmediately({
            topic: scheduledBatch.topic,
            acks: scheduledBatch.acks,
            messages: combinedMessages,
          }, scheduledBatch.timeoutMs, true, scheduledBatch.deliveryDeadlineMs);
          const producedByPartition = new Map(produced.map((entry) => [entry.partition, entry]));
          const recordsBeforeCall = new Map<number, number>();
          for (const pendingCall of calls) {
            const recordsByPartition = new Map<number, number>();
            for (const message of pendingCall.messages) {
              if (message.partition === undefined) {
                throw new KafkaProtocolError('Buffered Kafka record is missing its selected partition');
              }
              recordsByPartition.set(
                message.partition,
                (recordsByPartition.get(message.partition) ?? 0) + 1,
              );
            }
            const callMetadata: KafkaRecordMetadata[] = [];
            for (const partition of recordsByPartition.keys()) {
              const baseMetadata = producedByPartition.get(partition);
              if (!baseMetadata) {
                throw new KafkaProtocolError(
                  `Kafka Produce response omitted ${scheduledBatch.topic} partition ${partition}`,
                );
              }
              const recordsBefore = recordsBeforeCall.get(partition) ?? 0;
              callMetadata.push({
                ...baseMetadata,
                baseOffset: baseMetadata.baseOffset === null
                  ? null
                  : baseMetadata.baseOffset + BigInt(recordsBefore),
              });
            }
            pendingCall.resolve(callMetadata);
            for (const [partition, count] of recordsByPartition) {
              recordsBeforeCall.set(partition, (recordsBeforeCall.get(partition) ?? 0) + count);
            }
          }
        } catch (cause) {
          if (this.transactionalId !== undefined) {
            this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
          }
          for (const pendingCall of scheduledBatch.calls) {
            pendingCall.reject(cause);
          }
          throw cause;
        } finally {
          if (scheduledBatch.timer !== undefined) {
            clearTimeout(scheduledBatch.timer);
            scheduledBatch.timer = undefined;
          }
        }
      });
      scheduledBatch.operation = operation;
      this.idempotentSendTail = operation.then(() => undefined, () => undefined);
      scheduledBatch.timer = setTimeout(() => {
        void this.flushPendingBufferedProduceBatch().catch(() => undefined);
      }, this.lingerMs);
      this.pendingBufferedProduceBatch = scheduledBatch;
      batch = scheduledBatch;
    }

    batch.calls.push(call);
    batch.deliveryDeadlineMs = Math.min(batch.deliveryDeadlineMs, deliveryDeadlineMs);
    batch.estimatedBytes += estimatedBytes;
    onEnqueued();
    if (batch.estimatedBytes >= this.maxFrameBytes) {
      void this.flushPendingBufferedProduceBatch().catch(() => undefined);
    }
    return result;
  }

  private async sendBuffered(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
  ): Promise<readonly KafkaRecordMetadata[]> {
    let markPrepared!: () => void;
    const preparation = new Promise<void>((resolve) => { markPrepared = resolve; });
    this.bufferedSendPreparations.add(preparation);
    try {
      await this.connectForDeliveryDeadline(deliveryDeadlineMs);
      return await this.enqueueBufferedSend(options, timeoutMs, deliveryDeadlineMs, () => {
        markPrepared();
        this.bufferedSendPreparations.delete(preparation);
      });
    } finally {
      markPrepared();
      this.bufferedSendPreparations.delete(preparation);
    }
  }

  private flushPendingBufferedProduceBatch(): Promise<void> {
    const batch = this.pendingBufferedProduceBatch;
    if (!batch) {
      return Promise.resolve();
    }
    this.pendingBufferedProduceBatch = undefined;
    if (batch.timer !== undefined) {
      clearTimeout(batch.timer);
      batch.timer = undefined;
    }
    batch.release();
    return batch.operation;
  }

  /** @internal */
  async deleteRecords(options: KafkaDeleteRecordsOptions): Promise<readonly KafkaDeleteRecordsResult[]> {
    const timeoutMs = options.timeoutMs ?? this.requestTimeoutMs;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('DeleteRecords timeout must be a non-negative INT32');
    }
    const seen = new Set<string>();
    for (const partition of options.partitions) {
      if (!partition.topic || partition.topic.length > 249 || !/^[a-zA-Z0-9._-]+$/u.test(partition.topic) ||
        partition.topic === '.' || partition.topic === '..' ||
        !Number.isSafeInteger(partition.partition) || partition.partition < 0 ||
        partition.offset < -1n || partition.offset > 0x7fff_ffff_ffff_ffffn) {
        throw new KafkaProtocolError('DeleteRecords contains an invalid topic, partition, or offset');
      }
      const key = JSON.stringify([partition.topic, partition.partition]);
      if (seen.has(key)) {
        throw new KafkaProtocolError(
          `DeleteRecords contains duplicate ${partition.topic} partition ${partition.partition}`,
        );
      }
      seen.add(key);
    }
    if (options.partitions.length === 0) {
      return [];
    }

    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const requestsByBroker = new Map<number, {
      readonly broker: KafkaBroker;
      readonly topics: Map<string, Array<{ readonly partitionIndex: number; readonly offset: bigint }>>;
    }>();
    for (const requested of options.partitions) {
      const topicMetadata = metadata.topics.find(({ name }) => name === requested.topic);
      if (!topicMetadata) {
        throw this.produceError(3, requested.topic, requested.partition);
      }
      if (topicMetadata.errorCode !== 0) {
        throw this.produceError(topicMetadata.errorCode, requested.topic, requested.partition);
      }
      const partitionMetadata = topicMetadata.partitions.find(({ partitionIndex }) =>
        partitionIndex === requested.partition);
      if (!partitionMetadata) {
        throw this.produceError(3, requested.topic, requested.partition);
      }
      if (partitionMetadata.errorCode !== 0) {
        throw this.produceError(partitionMetadata.errorCode, requested.topic, requested.partition);
      }
      if (partitionMetadata.leaderId < 0) {
        throw this.produceError(5, requested.topic, requested.partition);
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const request = requestsByBroker.get(broker.nodeId) ?? { broker, topics: new Map() };
      const topicPartitions = request.topics.get(requested.topic) ?? [];
      topicPartitions.push({ partitionIndex: requested.partition, offset: requested.offset });
      request.topics.set(requested.topic, topicPartitions);
      requestsByBroker.set(broker.nodeId, request);
    }

    const resultsByPartition = new Map<string, KafkaDeleteRecordsResult>();
    await Promise.all([...requestsByBroker.values()].map(async ({ broker, topics }) => {
      const requestTopics: KafkaDeleteRecordsRequestTopic[] = [...topics].map(([name, partitions]) => ({
        name,
        partitions,
      }));
      const response = await this.requestToBroker(
        broker,
        deleteRecordsApiKey,
        { minimum: deleteRecordsApiVersion, maximum: deleteRecordsApiVersion },
        encodeDeleteRecordsRequestV1(requestTopics, timeoutMs),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker returned no DeleteRecords response');
      }
      const decoded = decodeDeleteRecordsResponseV1(response.body);
      for (const topic of decoded.topics) {
        for (const partition of topic.partitions) {
          if (partition.errorCode !== 0) {
            throw this.produceError(partition.errorCode, topic.name, partition.partitionIndex);
          }
          const key = JSON.stringify([topic.name, partition.partitionIndex]);
          resultsByPartition.set(key, {
            topic: topic.name,
            partition: partition.partitionIndex,
            lowWatermark: partition.lowWatermark,
          });
        }
      }
    }));
    return options.partitions.map(({ topic, partition }) => {
      const result = resultsByPartition.get(JSON.stringify([topic, partition]));
      if (!result) {
        throw new KafkaProtocolError(`DeleteRecords response omitted ${topic} partition ${partition}`);
      }
      return result;
    });
  }

  /** @internal */
  async createTopics(options: KafkaCreateTopicsOptions): Promise<KafkaCreateTopicsResponse> {
    const timeoutMs = options.timeoutMs ?? this.requestTimeoutMs;
    const body = encodeCreateTopicsRequestV2(options.topics, {
      timeoutMs,
      validateOnly: options.validateOnly ?? false,
    });
    const response = await this.requestAdminBroker(
      createTopicsApiKey,
      { minimum: createTopicsApiVersion, maximum: createTopicsApiVersion },
      body,
    );
    return decodeCreateTopicsResponseV2(response.body);
  }

  /** @internal */
  async createPartitions(
    options: KafkaCreatePartitionsOptions,
  ): Promise<KafkaCreatePartitionsResponse> {
    const timeoutMs = options.timeoutMs ?? this.requestTimeoutMs;
    const body = encodeCreatePartitionsRequestV1(options.topics, {
      timeoutMs,
      validateOnly: options.validateOnly ?? false,
    });
    const response = await this.requestAdminBroker(
      createPartitionsApiKey,
      { minimum: 0, maximum: createPartitionsApiVersion },
      body,
    );
    return decodeCreatePartitionsResponseV1(response.body);
  }

  /** @internal */
  async deleteTopics(options: KafkaDeleteTopicsOptions): Promise<KafkaDeleteTopicsResponse> {
    const timeoutMs = options.timeoutMs ?? this.requestTimeoutMs;
    const body = encodeDeleteTopicsRequestV1(options.topics, timeoutMs);
    const response = await this.requestAdminBroker(
      deleteTopicsApiKey,
      { minimum: 1, maximum: deleteTopicsApiVersion },
      body,
    );
    return decodeDeleteTopicsResponseV1(response.body);
  }

  /** @internal */
  async describeAcls(filter: KafkaAclFilter): Promise<KafkaDescribeAclsResponse> {
    const result = await this.requestAdminBrokerWithVersion(describeAclsApiKey, {
      minimum: aclsMinVersion,
      maximum: aclsMaxVersion,
    }, (apiVersion) => encodeDescribeAclsRequest(apiVersion, { filter }));
    const response = decodeDescribeAclsResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka DescribeAcls failed: ${response.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async describeClientQuotas(
    request: KafkaDescribeClientQuotasRequest,
  ): Promise<KafkaDescribeClientQuotasResponse> {
    const result = await this.requestAdminBrokerWithVersion(describeClientQuotasApiKey, {
      minimum: clientQuotasMinVersion,
      maximum: clientQuotasMaxVersion,
    }, (apiVersion) => encodeDescribeClientQuotasRequest(apiVersion, request));
    const response = decodeDescribeClientQuotasResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka DescribeClientQuotas failed: ${response.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async alterClientQuotas(request: KafkaAlterClientQuotasRequest): Promise<KafkaAlterClientQuotasResponse> {
    const result = await this.requestAdminBrokerWithVersion(alterClientQuotasApiKey, {
      minimum: clientQuotasMinVersion,
      maximum: clientQuotasMaxVersion,
    }, (apiVersion) => encodeAlterClientQuotasRequest(apiVersion, request));
    return decodeAlterClientQuotasResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async createAcls(options: KafkaCreateAclsOptions): Promise<KafkaCreateAclsResponse> {
    const result = await this.requestAdminBrokerWithVersion(createAclsApiKey, {
      minimum: aclsMinVersion,
      maximum: aclsMaxVersion,
    }, (apiVersion) => encodeCreateAclsRequest(apiVersion, { creations: options.creations }));
    return decodeCreateAclsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async deleteAcls(options: KafkaDeleteAclsOptions): Promise<KafkaDeleteAclsResponse> {
    const result = await this.requestAdminBrokerWithVersion(deleteAclsApiKey, {
      minimum: aclsMinVersion,
      maximum: aclsMaxVersion,
    }, (apiVersion) => encodeDeleteAclsRequest(apiVersion, { filters: options.filters }));
    return decodeDeleteAclsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async updateFeatures(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse> {
    const result = await this.requestAdminBrokerWithVersion(updateFeaturesApiKey, {
      minimum: 0,
      maximum: updateFeaturesMaxVersion,
    }, (apiVersion) => encodeUpdateFeaturesRequest(apiVersion, {
      timeoutMs: options.timeoutMs ?? this.requestTimeoutMs,
      featureUpdates: options.featureUpdates,
      validateOnly: options.validateOnly ?? false,
    }));
    const response = decodeUpdateFeaturesResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka UpdateFeatures failed: ${response.errorMessage ?? errorName}`);
    }
    const failedFeature = response.results.find(({ errorCode }) => errorCode !== 0);
    if (failedFeature) {
      const errorName = brokerErrorNames.get(failedFeature.errorCode) ?? `Kafka error ${failedFeature.errorCode}`;
      throw new KafkaBrokerError(failedFeature.errorCode,
        `Kafka UpdateFeatures failed for ${failedFeature.feature}: ${failedFeature.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async describeUserScramCredentials(
    users?: readonly string[],
  ): Promise<KafkaDescribeUserScramCredentialsResponse> {
    const result = await this.requestAdminBrokerWithVersion(describeUserScramCredentialsApiKey, {
      minimum: 0,
      maximum: 0,
    }, () => encodeDescribeUserScramCredentialsRequest(0, { users: users ?? null }));
    const response = decodeDescribeUserScramCredentialsResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka DescribeUserScramCredentials failed: ${response.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async alterUserScramCredentials(
    options: KafkaAlterUserScramCredentialsOptions,
  ): Promise<KafkaAlterUserScramCredentialsResponse> {
    const deletions = (options.deletions ?? []).map(({ name, mechanism }) => ({
      name,
      mechanism: scramMechanismId(mechanism),
    }));
    const upsertions = [];
    for (const upsertion of options.upsertions ?? []) {
      validateScramCredentialInput(upsertion);
      const iterations = upsertion.iterations ?? 4_096;
      const salt = randomBytes(32);
      const mechanism = scramMechanismId(upsertion.mechanism);
      const saltedPassword = await deriveScramSaltedPassword(upsertion.password, salt, iterations, mechanism);
      upsertions.push({
        name: upsertion.name,
        mechanism,
        iterations,
        salt,
        saltedPassword,
      });
    }
    let body: Uint8Array;
    try {
      body = encodeAlterUserScramCredentialsRequest(0, { deletions, upsertions });
    } finally {
      for (const upsertion of upsertions) {
        upsertion.saltedPassword.fill(0);
      }
    }
    try {
      const result = await this.requestAdminBrokerWithVersion(alterUserScramCredentialsApiKey, {
        minimum: 0,
        maximum: 0,
      }, () => body);
      return decodeAlterUserScramCredentialsResponse(result.apiVersion, result.response.body);
    } finally {
      body.fill(0);
    }
  }

  /** @internal */
  async createDelegationToken(
    request: KafkaCreateDelegationTokenRequest,
  ): Promise<KafkaCreateDelegationTokenResponse> {
    const result = await this.requestAdminBrokerWithVersion(createDelegationTokenApiKey, {
      minimum: createDelegationTokenMinVersion,
      maximum: createDelegationTokenMaxVersion,
    }, (apiVersion) => encodeCreateDelegationTokenRequest(apiVersion, request));
    const response = decodeCreateDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka CreateDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async renewDelegationToken(
    request: KafkaRenewDelegationTokenRequest,
  ): Promise<KafkaRenewDelegationTokenResponse> {
    const result = await this.requestAdminBrokerWithVersion(renewDelegationTokenApiKey, {
      minimum: renewDelegationTokenMinVersion,
      maximum: renewDelegationTokenMaxVersion,
    }, (apiVersion) => encodeRenewDelegationTokenRequest(apiVersion, request));
    const response = decodeRenewDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka RenewDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async expireDelegationToken(
    request: KafkaExpireDelegationTokenRequest,
  ): Promise<KafkaExpireDelegationTokenResponse> {
    const result = await this.requestAdminBrokerWithVersion(expireDelegationTokenApiKey, {
      minimum: expireDelegationTokenMinVersion,
      maximum: expireDelegationTokenMaxVersion,
    }, (apiVersion) => encodeExpireDelegationTokenRequest(apiVersion, request));
    const response = decodeExpireDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka ExpireDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async describeDelegationTokens(
    request: KafkaDescribeDelegationTokenRequest = { owners: null },
  ): Promise<KafkaDescribeDelegationTokenResponse> {
    const result = await this.requestAdminBrokerWithVersion(describeDelegationTokenApiKey, {
      minimum: describeDelegationTokenMinVersion,
      maximum: describeDelegationTokenMaxVersion,
    }, (apiVersion) => encodeDescribeDelegationTokenRequest(apiVersion, request));
    const response = decodeDescribeDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka DescribeDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async listGroups(options: KafkaListGroupsOptions = {}): Promise<readonly KafkaListedGroup[]> {
    const metadata = await this.fetchMetadata();
    const groupsById = new Map<string, KafkaListedGroup>();
    await Promise.all(metadata.brokers.map(async (broker) => {
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        broker,
        listGroupsApiKey,
        { minimum: 0, maximum: 5 },
        (version) => encodeListGroupsRequest(version, options),
      );
      const result = decodeListGroupsResponse(apiVersion, response.body);
      if (result.errorCode !== 0) {
        const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
        throw new KafkaBrokerError(result.errorCode, `Kafka ListGroups failed: ${errorName}`);
      }
      for (const group of result.groups) {
        groupsById.set(group.groupId, group);
      }
    }));
    return [...groupsById.values()].sort((left, right) => left.groupId.localeCompare(right.groupId));
  }

  /** @internal */
  async consumerGroupHeartbeat(
    request: KafkaConsumerGroupHeartbeatRequest,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka consumer group ID must not be empty');
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka consumer group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      lookup.coordinator,
      consumerGroupHeartbeatApiKey,
      { minimum: 0, maximum: 1 },
      (version) => encodeConsumerGroupHeartbeatRequest(version, request),
    );
    return decodeConsumerGroupHeartbeatResponse(apiVersion, response.body);
  }

  /** @internal */
  async shareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka share group ID must not be empty');
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      lookup.coordinator,
      shareGroupHeartbeatApiKey,
      { minimum: 1, maximum: 1 },
      (version) => encodeShareGroupHeartbeatRequest(version, request),
    );
    return decodeShareGroupHeartbeatResponse(apiVersion, response.body);
  }

  /** @internal */
  async streamsGroupHeartbeat(
    request: KafkaStreamsGroupHeartbeatRequest,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka streams group ID must not be empty');
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka streams group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      lookup.coordinator,
      streamsGroupHeartbeatApiKey,
      { minimum: 0, maximum: 1 },
      (version) => encodeStreamsGroupHeartbeatRequest(version, request),
    );
    return decodeStreamsGroupHeartbeatResponse(apiVersion, response.body);
  }

  /** @internal */
  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka streams group ID must not be empty');
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka streams group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      lookup.coordinator,
      streamsGroupTopologyDescriptionUpdateApiKey,
      { minimum: 0, maximum: 0 },
      (version) => encodeStreamsGroupTopologyDescriptionUpdateRequest(version, request),
    );
    return decodeStreamsGroupTopologyDescriptionUpdateResponse(apiVersion, response.body);
  }

  /** @internal */
  async describeShareGroups(
    options: KafkaShareGroupDescribeRequest,
  ): Promise<readonly KafkaDescribedShareGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaDescribedShareGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const requestOptions: KafkaShareGroupDescribeRequest = {
        groupIds,
        ...(options.includeAuthorizedOperations === undefined
          ? {}
          : { includeAuthorizedOperations: options.includeAuthorizedOperations }),
      };
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        coordinator,
        shareGroupDescribeApiKey,
        { minimum: 1, maximum: 1 },
        (version) => encodeShareGroupDescribeRequest(version, requestOptions),
      );
      const result = decodeShareGroupDescribeResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`ShareGroupDescribe response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka share group ID must not be empty');
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      lookup.coordinator,
      alterShareGroupOffsetsApiKey,
      { minimum: 0, maximum: 0 },
      (version) => encodeAlterShareGroupOffsetsRequest(version, request),
    );
    return decodeAlterShareGroupOffsetsResponse(apiVersion, response.body);
  }

  /** @internal */
  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka share group ID must not be empty');
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      lookup.coordinator,
      deleteShareGroupOffsetsApiKey,
      { minimum: 0, maximum: 0 },
      (version) => encodeDeleteShareGroupOffsetsRequest(version, request),
    );
    return decodeDeleteShareGroupOffsetsResponse(apiVersion, response.body);
  }

  /** @internal */
  async describeGroups(options: KafkaDescribeGroupsOptions): Promise<readonly KafkaDescribedGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaDescribedGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        coordinator,
        describeGroupsApiKey,
        { minimum: 0, maximum: 6 },
        (version) => encodeDescribeGroupsRequest(version, {
          groupIds,
          ...(options.includeAuthorizedOperations === undefined
            ? {}
            : { includeAuthorizedOperations: options.includeAuthorizedOperations }),
        }),
      );
      const result = decodeDescribeGroupsResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`DescribeGroups response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async describeConsumerGroups(
    options: KafkaDescribeConsumerGroupsOptions,
  ): Promise<readonly KafkaDescribedConsumerGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka consumer group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaDescribedConsumerGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        coordinator,
        consumerGroupDescribeApiKey,
        { minimum: 0, maximum: 1 },
        (version) => encodeConsumerGroupDescribeRequest(version, {
          groupIds,
          ...(options.includeAuthorizedOperations === undefined
            ? {}
            : { includeAuthorizedOperations: options.includeAuthorizedOperations }),
        }),
      );
      const result: KafkaConsumerGroupDescribeResponse = decodeConsumerGroupDescribeResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`ConsumerGroupDescribe response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async describeStreamsGroups(
    options: KafkaDescribeStreamsGroupsOptions,
  ): Promise<readonly KafkaStreamsGroupDescribedGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka streams group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaStreamsGroupDescribedGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const request: KafkaStreamsGroupDescribeRequest = {
        groupIds,
        includeAuthorizedOperations: options.includeAuthorizedOperations ?? false,
        ...(options.includeTopologyDescription === undefined
          ? {}
          : { includeTopologyDescription: options.includeTopologyDescription }),
      };
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        coordinator,
        streamsGroupDescribeApiKey,
        {
          minimum: options.includeTopologyDescription ? 1 : 0,
          maximum: 1,
        },
        (version) => encodeStreamsGroupDescribeRequest(version, request),
      );
      const result = decodeStreamsGroupDescribeResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`StreamsGroupDescribe response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async deleteGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]> {
    const groupIds = [...new Set(options.groupIds)];
    if (groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    const results = new Map<string, KafkaDeletedGroup>();
    await Promise.all(groupIds.map(async (groupId) => {
      const lookupResponse = await this.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        results.set(groupId, { groupId, errorCode: lookup.errorCode });
        return;
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds: coordinatorGroupIds }) => {
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        coordinator,
        deleteGroupsApiKey,
        { minimum: 0, maximum: 3 },
        (version) => encodeDeleteGroupsRequest(version, { groupIds: coordinatorGroupIds }),
      );
      const decoded = decodeDeleteGroupsResponse(apiVersion, response.body);
      for (const result of decoded.results) {
        results.set(result.groupId, result);
      }
    }));
    return groupIds.map((groupId) => results.get(groupId) ?? {
      groupId,
      errorCode: 15,
    });
  }

  /** @internal */
  async deleteOffsets(options: KafkaDeleteOffsetsOptions): Promise<KafkaOffsetDeleteResponse> {
    if (options.groupId.length === 0) {
      return { errorCode: 24, throttleTimeMs: 0, topics: [] };
    }
    const lookupResponse = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(options.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      return { errorCode: lookup.errorCode, throttleTimeMs: lookup.throttleTimeMs, topics: [] };
    }
    const response = await this.requestBroker(
      lookup.coordinator,
      offsetDeleteApiKey,
      { minimum: offsetDeleteApiVersion, maximum: offsetDeleteApiVersion },
      encodeOffsetDeleteRequestV0(options),
    );
    return decodeOffsetDeleteResponseV0(response.body);
  }

  /** @internal */
  async listConfigResources(
    request: KafkaListConfigResourcesRequest = {},
  ): Promise<KafkaListConfigResourcesResponse> {
    const result = await this.requestAdminBrokerWithVersion(listConfigResourcesApiKey, {
      minimum: listConfigResourcesMinVersion,
      maximum: listConfigResourcesMaxVersion,
    }, (apiVersion) => encodeListConfigResourcesRequest(apiVersion, request));
    const response = decodeListConfigResourcesResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka ListConfigResources failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async getTelemetrySubscriptions(
    request: KafkaGetTelemetrySubscriptionsRequest,
  ): Promise<KafkaGetTelemetrySubscriptionsResponse> {
    const response = await this.requestBootstrapBroker(
      getTelemetrySubscriptionsApiKey,
      { minimum: getTelemetrySubscriptionsMinVersion, maximum: getTelemetrySubscriptionsMaxVersion },
      encodeGetTelemetrySubscriptionsRequest(0, request),
    );
    return decodeGetTelemetrySubscriptionsResponse(0, response.body);
  }

  /** @internal */
  async pushTelemetry(request: KafkaPushTelemetryRequest): Promise<KafkaPushTelemetryResponse> {
    const response = await this.requestBootstrapBroker(
      pushTelemetryApiKey,
      { minimum: pushTelemetryMinVersion, maximum: pushTelemetryMaxVersion },
      encodePushTelemetryRequest(0, request),
    );
    return decodePushTelemetryResponse(0, response.body);
  }

  /** @internal */
  async describeConfigs(options: KafkaDescribeConfigsOptions): Promise<KafkaDescribeConfigsResponse> {
    const request: KafkaDescribeConfigsRequest = {
      resources: options.resources.map((resource) => ({
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configurationKeys: resource.configurationKeys ?? null,
      })),
      includeSynonyms: options.includeSynonyms ?? false,
      includeDocumentation: options.includeDocumentation ?? false,
    };
    const brokerResources = request.resources.map((resource, index) => ({ resource, index }))
      .filter(({ resource }) => resource.resourceType === 4);
    if (brokerResources.length === 0) {
      const result = await this.requestAdminBrokerWithVersion(describeConfigsApiKey, {
        minimum: describeConfigsMinVersion,
        maximum: describeConfigsMaxVersion,
      }, (apiVersion) => encodeDescribeConfigsRequest(apiVersion, request));
      return decodeDescribeConfigsResponse(result.apiVersion, result.response.body);
    }

    type DescribeConfigResult = KafkaDescribeConfigsResponse['results'][number];
    const results: (DescribeConfigResult | undefined)[] = new Array(request.resources.length);
    let throttleTimeMs = 0;
    const nonBrokerResources = request.resources.map((resource, index) => ({ resource, index }))
      .filter(({ resource }) => resource.resourceType !== 4);
    if (nonBrokerResources.length > 0) {
      const nonBrokerRequest: KafkaDescribeConfigsRequest = {
        ...request,
        resources: nonBrokerResources.map(({ resource }) => resource),
      };
      const result = await this.requestAdminBrokerWithVersion(describeConfigsApiKey, {
        minimum: describeConfigsMinVersion,
        maximum: describeConfigsMaxVersion,
      }, (apiVersion) => encodeDescribeConfigsRequest(apiVersion, nonBrokerRequest));
      const decoded = decodeDescribeConfigsResponse(result.apiVersion, result.response.body);
      throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
      decoded.results.forEach((config, index) => {
        const requestIndex = nonBrokerResources[index]?.index;
        if (requestIndex !== undefined) {
          results[requestIndex] = config;
        }
      });
    }

    const metadataResponse = await this.requestBootstrapBroker(
      metadataApiKey,
      { minimum: 1, maximum: 1 },
      metadataRequestBody([], 1),
    );
    const metadata = decodeMetadataResponseV1(metadataResponse.body);
    const brokersById = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const resourcesByBroker = new Map<number, {
      readonly broker: KafkaBroker;
      readonly resources: { readonly resource: KafkaDescribeConfigsRequest['resources'][number]; readonly index: number }[];
    }>();
    for (const { resource, index } of brokerResources) {
      if (!/^\d+$/.test(resource.resourceName)) {
        results[index] = {
          errorCode: 42,
          errorMessage: `Broker ID '${resource.resourceName}' is invalid.`,
          resourceType: resource.resourceType,
          resourceName: resource.resourceName,
          configs: [],
        };
        continue;
      }
      const brokerId = Number(resource.resourceName);
      if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff) {
        results[index] = {
          errorCode: 42,
          errorMessage: `Broker ID '${resource.resourceName}' is invalid.`,
          resourceType: resource.resourceType,
          resourceName: resource.resourceName,
          configs: [],
        };
        continue;
      }
      const broker = brokersById.get(brokerId);
      if (!broker) {
        results[index] = {
          errorCode: 8,
          errorMessage: `Broker ${resource.resourceName} is not available.`,
          resourceType: resource.resourceType,
          resourceName: resource.resourceName,
          configs: [],
        };
        continue;
      }
      const brokerResourcesForNode = resourcesByBroker.get(brokerId) ?? { broker, resources: [] };
      brokerResourcesForNode.resources.push({ resource, index });
      resourcesByBroker.set(brokerId, brokerResourcesForNode);
    }

    await Promise.all([...resourcesByBroker.values()].map(async ({ broker, resources: indexedResources }) => {
      const brokerRequest: KafkaDescribeConfigsRequest = {
        ...request,
        resources: indexedResources.map(({ resource }) => resource),
      };
      const result = await this.requestBrokerWithVersion(broker, describeConfigsApiKey, {
        minimum: describeConfigsMinVersion,
        maximum: describeConfigsMaxVersion,
      }, (apiVersion) => encodeDescribeConfigsRequest(apiVersion, brokerRequest));
      const decoded = decodeDescribeConfigsResponse(result.apiVersion, result.response.body);
      throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
      decoded.results.forEach((config, index) => {
        const requestIndex = indexedResources[index]?.index;
        if (requestIndex !== undefined) {
          results[requestIndex] = config;
        }
      });
    }));

    return {
      throttleTimeMs,
      results: results.map((config, index) => config ?? {
        errorCode: 8,
        errorMessage: `Configuration for resource '${request.resources[index]?.resourceName ?? ''}' is not available.`,
        resourceType: request.resources[index]?.resourceType ?? 0,
        resourceName: request.resources[index]?.resourceName ?? '',
        configs: [],
      }),
    };
  }

  /** @internal */
  async incrementalAlterConfigs(
    options: KafkaIncrementalAlterConfigsOptions,
  ): Promise<KafkaIncrementalAlterConfigsResponse> {
    const request: KafkaIncrementalAlterConfigsRequest = {
      resources: options.resources,
      validateOnly: options.validateOnly ?? false,
    };
    const result = await this.requestAdminBrokerWithVersion(incrementalAlterConfigsApiKey, {
      minimum: incrementalAlterConfigsMinVersion,
      maximum: incrementalAlterConfigsMaxVersion,
    }, (apiVersion) => encodeIncrementalAlterConfigsRequest(apiVersion, request));
    return decodeIncrementalAlterConfigsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async alterConfigs(options: KafkaAlterConfigsOptions): Promise<KafkaAlterConfigsResponse> {
    const request: KafkaAlterConfigsRequest = {
      resources: options.resources,
      validateOnly: options.validateOnly ?? false,
    };
    const result = await this.requestAdminBrokerWithVersion(alterConfigsApiKey, {
      minimum: alterConfigsMinVersion,
      maximum: alterConfigsMaxVersion,
    }, (apiVersion) => encodeAlterConfigsRequest(apiVersion, request));
    return decodeAlterConfigsResponse(result.apiVersion, result.response.body);
  }

  private async sendIdempotently(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
  ): Promise<readonly KafkaRecordMetadata[]> {
    if (Date.now() >= deliveryDeadlineMs) {
      throw new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
    }
    await this.ensureProducerIdentity(deliveryDeadlineMs);
    await this.flushPendingIdempotentBatches();
    const metadata = await this.topicMetadata(options.topic, deliveryDeadlineMs);
    const partitions = [...metadata.partitions].sort((left, right) =>
      left.partitionIndex - right.partitionIndex);
    if (partitions.length === 0) {
      throw new KafkaBrokerError(3, `Kafka topic ${options.topic} has no partitions`, {
        topic: options.topic,
      });
    }
    const recordsByPartition = new Map<number, KafkaProduceMessage[]>();
    for (const message of options.messages) {
      const partition = this.selectPartition(message, partitions, options.topic);
      const records = recordsByPartition.get(partition.partitionIndex) ?? [];
      records.push(message);
      recordsByPartition.set(partition.partitionIndex, records);
    }

    const results: KafkaRecordMetadata[] = [];
    for (const [partition, messages] of recordsByPartition) {
      if (Date.now() >= deliveryDeadlineMs) {
        throw new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
      }
      results.push(await this.produceIdempotentPartition(
        options.topic,
        partition,
        messages,
        timeoutMs,
        deliveryDeadlineMs,
      ));
    }
    return results;
  }

  beginTransaction(): void {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    if (this.transactionActive) {
      throw new KafkaProtocolError('A Kafka transaction is already active');
    }
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionActive = true;
    this.transactionProducerIdentity = this.producerId === undefined
      ? undefined
      : { producerId: this.producerId, producerEpoch: this.producerEpoch };
  }

  sendOffsetsToTransaction(
    groupId: string,
    offsets: readonly KafkaTransactionalOffset[],
    groupMetadata?: KafkaTransactionalGroupMetadata,
  ): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    if (!this.transactionActive) {
      throw new KafkaProtocolError('Begin a Kafka transaction before sending offsets');
    }
    if (!groupId || offsets.length === 0) {
      throw new KafkaProtocolError('Transactional offset commit requires a group ID and at least one offset');
    }
    if (groupMetadata !== undefined && (
      !Number.isSafeInteger(groupMetadata.generationIdOrMemberEpoch) ||
      groupMetadata.generationIdOrMemberEpoch < 0 || groupMetadata.generationIdOrMemberEpoch > 0x7fff_ffff ||
      typeof groupMetadata.memberId !== 'string' || groupMetadata.memberId.length === 0 ||
      (groupMetadata.groupInstanceId !== undefined && groupMetadata.groupInstanceId !== null &&
        (typeof groupMetadata.groupInstanceId !== 'string' || groupMetadata.groupInstanceId.length === 0))
    )) {
      throw new KafkaProtocolError('Transactional group metadata contains an invalid generation or member identity');
    }
    const groupedOffsets = new Map<string, Array<{
      partitionIndex: number;
      committedOffset: bigint;
      committedLeaderEpoch: number;
      committedMetadata: string | null;
    }>>();
    const seen = new Set<string>();
    for (const offset of offsets) {
      if (!offset.topic || offset.topic.length > 249 ||
        !Number.isSafeInteger(offset.partition) || offset.partition < 0 ||
        offset.offset < 0n || offset.offset > 0x7fff_ffff_ffff_ffffn ||
        (offset.leaderEpoch !== undefined &&
          (!Number.isSafeInteger(offset.leaderEpoch) || offset.leaderEpoch < -1 ||
            offset.leaderEpoch > 0x7fff_ffff)) ||
        (offset.metadata !== undefined && offset.metadata !== null && typeof offset.metadata !== 'string')) {
        throw new KafkaProtocolError('Transactional offset contains an invalid topic, partition, offset, or metadata');
      }
      const key = JSON.stringify([offset.topic, offset.partition]);
      if (seen.has(key)) {
        throw new KafkaProtocolError(`Transactional offset list contains duplicate ${offset.topic} partition ${offset.partition}`);
      }
      seen.add(key);
      const topicOffsets = groupedOffsets.get(offset.topic) ?? [];
      topicOffsets.push({
        partitionIndex: offset.partition,
        committedOffset: offset.offset,
        committedLeaderEpoch: offset.leaderEpoch ?? -1,
        committedMetadata: offset.metadata ?? null,
      });
      groupedOffsets.set(offset.topic, topicOffsets);
    }
    const topics = [...groupedOffsets].map(([name, partitions]) => ({ name, partitions }));
    void this.flushPendingBufferedProduceBatch().catch(() => undefined);
    const operation = this.idempotentSendTail.then(async () => {
      if (!this.transactionActive) {
        throw new KafkaProtocolError('No Kafka transaction is active');
      }
      if (this.transactionFailure) {
        throw this.transactionFailure;
      }
      try {
        await this.ensureProducerIdentity();
        const transactionalId = this.transactionalId;
        if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
          throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
        }
        const producerId = this.producerId;
        const producerEpoch = this.producerEpoch;
        const addOffsetsApiVersion = negotiateApiVersion(this.apiVersionList, addOffsetsToTxnApiKey, {
          minimum: 0,
          maximum: addOffsetsToTxnApiMaxVersion,
        });
        const { response: addOffsetsResponse } = await this.requestTransactionCoordinator(
          transactionalId,
          addOffsetsToTxnApiKey,
          { minimum: addOffsetsApiVersion, maximum: addOffsetsApiVersion },
          (apiVersion) => encodeAddOffsetsToTxnRequest(apiVersion, {
            transactionalId,
            producerId,
            producerEpoch,
            groupId,
          }),
          (body, apiVersion) => decodeAddOffsetsToTxnResponse(apiVersion, body).errorCode,
        );
        const addOffsetsResult = decodeAddOffsetsToTxnResponse(addOffsetsApiVersion, addOffsetsResponse.body);
        if (addOffsetsResult.errorCode !== 0) {
          const errorName = brokerErrorNames.get(addOffsetsResult.errorCode) ??
            `Kafka error ${addOffsetsResult.errorCode}`;
          throw new KafkaBrokerError(
            addOffsetsResult.errorCode,
            `Kafka AddOffsetsToTxn failed: ${errorName}`,
          );
        }

        const groupCoordinatorResponse = await this.requestBootstrapBroker(
          findCoordinatorApiKey,
          { minimum: 1, maximum: 1 },
          encodeFindCoordinatorRequestV1(groupId, 0),
        );
        const groupCoordinatorResult = decodeFindCoordinatorResponseV1(groupCoordinatorResponse.body);
        if (groupCoordinatorResult.errorCode !== 0) {
          const errorName = brokerErrorNames.get(groupCoordinatorResult.errorCode) ??
            `Kafka error ${groupCoordinatorResult.errorCode}`;
          throw new KafkaBrokerError(
            groupCoordinatorResult.errorCode,
            `Kafka group coordinator lookup failed: ${errorName}`,
          );
        }

        const txnOffsetCommitApiVersion = negotiateApiVersion(this.apiVersionList, txnOffsetCommitApiKey, {
          minimum: groupMetadata !== undefined
            ? 3
            : offsets.some((offset) => offset.leaderEpoch !== undefined && offset.leaderEpoch !== -1) ? 2 : 0,
          maximum: txnOffsetCommitApiMaxVersion,
        });
        let txnOffsetTopics: readonly KafkaTxnOffsetCommitTopic[] = topics;
        const topicNamesById = new Map<string, string>();
        if (txnOffsetCommitApiVersion >= 6) {
          const metadata = await this.fetchMetadata(topics.map(({ name }) => name));
          const metadataByName = new Map(metadata.topics
            .filter((topic) => topic.name !== null)
            .map((topic) => [topic.name!, topic]));
          txnOffsetTopics = topics.map(({ name, partitions }) => {
            const topicMetadata = metadataByName.get(name);
            if (topicMetadata?.errorCode) {
              const errorName = brokerErrorNames.get(topicMetadata.errorCode) ??
                `Kafka error ${topicMetadata.errorCode}`;
              throw new KafkaBrokerError(
                topicMetadata.errorCode,
                `Kafka Metadata failed for transactional offset topic ${name}: ${errorName}`,
              );
            }
            const topicId = topicMetadata?.topicId;
            if (!topicId || topicId === 'AAAAAAAAAAAAAAAAAAAAAA') {
              throw new KafkaProtocolError(`Kafka Metadata omitted a valid topic ID for transactional offset topic ${name}`);
            }
            topicNamesById.set(topicId, name);
            return { topicId, partitions };
          });
        }
        const commitResponse = await this.requestBroker(
          groupCoordinatorResult.coordinator,
          txnOffsetCommitApiKey,
          { minimum: txnOffsetCommitApiVersion, maximum: txnOffsetCommitApiVersion },
          encodeTxnOffsetCommitRequest(txnOffsetCommitApiVersion, {
            transactionalId,
            groupId,
            producerId: this.producerId,
            producerEpoch: this.producerEpoch,
            ...(groupMetadata === undefined ? {} : {
              generationIdOrMemberEpoch: groupMetadata.generationIdOrMemberEpoch,
              memberId: groupMetadata.memberId,
              groupInstanceId: groupMetadata.groupInstanceId ?? null,
            }),
            topics: txnOffsetTopics,
          }),
        );
        const commitResult = decodeTxnOffsetCommitResponse(txnOffsetCommitApiVersion, commitResponse.body);
        for (const topic of commitResult.topics) {
          const failed = topic.partitions.find((partition) => partition.errorCode !== 0);
          if (failed) {
            const errorName = brokerErrorNames.get(failed.errorCode) ?? `Kafka error ${failed.errorCode}`;
            const topicName = 'name' in topic ? topic.name : topicNamesById.get(topic.topicId) ?? topic.topicId;
            throw new KafkaBrokerError(
              failed.errorCode,
              `Kafka TxnOffsetCommit failed for ${topicName} partition ${failed.partitionIndex}: ${errorName}`,
              { topic: topicName, partition: failed.partitionIndex },
            );
          }
        }
      } catch (cause) {
        this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
        throw cause;
      }
    });
    this.idempotentSendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  commitTransaction(): Promise<void> {
    return this.endTransaction(true);
  }

  abortTransaction(): Promise<void> {
    return this.endTransaction(false);
  }

  private async endTransaction(committed: boolean): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    const transactionalId = this.transactionalId;
    if (!this.transactionActive) {
      throw new KafkaProtocolError('No Kafka transaction is active');
    }
    await this.flushPendingBufferedProduceBatch().catch(() => undefined);
    await this.idempotentSendTail;
    if (committed && this.transactionFailure) {
      throw this.transactionFailure;
    }
    if (committed && this.producerId === undefined && this.transactionProducerIdentity !== undefined) {
      throw this.transactionFailure ?? new KafkaProtocolError(
        'Cannot commit a Kafka transaction after its producer identity was reset; abort the transaction',
      );
    }
    let transactionProducerIdentity = this.transactionProducerIdentity;
    if (transactionProducerIdentity === undefined) {
      await this.ensureProducerIdentity();
      if (this.producerId === undefined) {
        throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
      }
      transactionProducerIdentity = { producerId: this.producerId, producerEpoch: this.producerEpoch };
      this.transactionProducerIdentity = transactionProducerIdentity;
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, endTxnApiKey, {
      minimum: 0,
      maximum: endTxnApiMaxVersion,
    });
    const { response } = await this.requestTransactionCoordinator(
      transactionalId,
      endTxnApiKey,
      { minimum: apiVersion, maximum: apiVersion },
      (requestApiVersion) => encodeEndTxnRequest(requestApiVersion, {
        transactionalId,
        producerId: transactionProducerIdentity.producerId,
        producerEpoch: transactionProducerIdentity.producerEpoch,
        committed,
      }),
      (body, responseApiVersion) => decodeEndTxnResponse(responseApiVersion, body).errorCode,
    );
    const result = decodeEndTxnResponse(apiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka EndTxn failed: ${errorName}`);
    }
    if (apiVersion >= 5) {
      const identityChanged = this.producerId !== result.producerId || this.producerEpoch !== result.producerEpoch;
      this.producerId = result.producerId;
      this.producerEpoch = result.producerEpoch;
      if (identityChanged) {
        this.producerSequences.clear();
      }
    }
    this.transactionActive = false;
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionProducerIdentity = undefined;
  }

  private async findTransactionCoordinator(forceRefresh = false): Promise<KafkaCoordinator> {
    return this.lookupTransactionCoordinator(this.transactionalId, forceRefresh);
  }

  private async lookupTransactionCoordinator(
    transactionalId: string | undefined,
    forceRefresh = false,
    timeoutMs = this.requestTimeoutMs,
  ): Promise<KafkaCoordinator> {
    const canUseCache = transactionalId !== undefined && transactionalId === this.transactionalId;
    if (forceRefresh && canUseCache) {
      this.refreshTransactionCoordinator(transactionalId);
    }
    if (canUseCache && this.transactionCoordinator) {
      return this.transactionCoordinator;
    }
    if (transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    const response = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(transactionalId, 1),
      { timeoutMs },
    );
    const result = decodeFindCoordinatorResponseV1(response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka transaction coordinator lookup failed: ${errorName}`);
    }
    if (canUseCache) {
      this.transactionCoordinator = result.coordinator;
    }
    return result.coordinator;
  }

  private async requestTransactionCoordinator(
    transactionalId: string,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    coordinatorErrorCode: (body: Uint8Array, apiVersion: number) => number,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
    retryableResponseError?: (errorCode: number) => boolean,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    let lastRetryableError: KafkaBrokerError | undefined;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      const remainingTimeoutMs = Math.max(1, Math.floor(deliveryDeadlineMs - Date.now()));
      let coordinator: KafkaCoordinator;
      try {
        coordinator = await this.lookupTransactionCoordinator(
          transactionalId,
          false,
          Math.min(this.requestTimeoutMs, remainingTimeoutMs),
        );
      } catch (cause) {
        if (!(cause instanceof KafkaBrokerError) || !this.isTransactionCoordinatorError(cause.errorCode)) {
          throw cause;
        }
        lastRetryableError = cause;
        await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
        continue;
      }
      const response = await this.requestBroker(
        coordinator,
        apiKey,
        { minimum: apiVersion, maximum: apiVersion },
        bodyForVersion(apiVersion),
        { timeoutMs: Math.min(this.requestTimeoutMs, remainingTimeoutMs) },
      );
      const errorCode = coordinatorErrorCode(response.body, apiVersion);
      const isCoordinatorError = this.isTransactionCoordinatorError(errorCode);
      if (!isCoordinatorError && retryableResponseError?.(errorCode) !== true) {
        return { response, apiVersion };
      }
      lastRetryableError = new KafkaBrokerError(errorCode,
        `Kafka transaction coordinator returned ${brokerErrorNames.get(errorCode) ?? `error ${errorCode}`}`);
      if (isCoordinatorError) {
        this.refreshTransactionCoordinator(transactionalId);
      }
      await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
    }
    throw lastRetryableError ?? new KafkaTransportError('Kafka transaction coordinator delivery deadline expired');
  }

  private async waitForCoordinatorRetry(attempt: number, deliveryDeadlineMs: number): Promise<void> {
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      return;
    }
    const backoffMs = Math.min(
      maxCoordinatorRetryBackoffMs,
      initialCoordinatorRetryBackoffMs * 2 ** Math.min(attempt, 6),
    );
    await new Promise((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs)));
  }

  private isTransactionCoordinatorError(errorCode: number): boolean {
    return errorCode === 14 || errorCode === 15 || errorCode === 16;
  }

  private refreshTransactionCoordinator(transactionalId?: string): void {
    if (transactionalId === undefined || transactionalId === this.transactionalId) {
      this.transactionCoordinator = undefined;
    }
  }

  private async addTransactionalPartition(
    topic: string,
    partition: number,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
  ): Promise<void> {
    const key = JSON.stringify([topic, partition]);
    if (this.transactionPartitions.has(key)) {
      return;
    }
    const transactionalId = this.transactionalId;
    if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
      throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
    }
    const producerId = this.producerId;
    const producerEpoch = this.producerEpoch;
    const apiVersion = negotiateApiVersion(this.apiVersionList, addPartitionsToTxnApiKey, {
      minimum: 0,
      maximum: addPartitionsToTxnApiMaxVersion,
    });
    const { response } = await this.requestTransactionCoordinator(
      transactionalId,
      addPartitionsToTxnApiKey,
      { minimum: apiVersion, maximum: apiVersion },
      (requestApiVersion) => encodeAddPartitionsToTxnRequest(requestApiVersion, {
        transactionalId,
        producerId,
        producerEpoch,
        topics: [{ name: topic, partitions: [partition] }],
      }),
      (body, responseApiVersion) => decodeAddPartitionsToTxnResponse(responseApiVersion, body).topics
        .find((entry) => entry.name === topic)?.partitions
        .find((entry) => entry.partitionIndex === partition)?.errorCode ?? 0,
      deliveryDeadlineMs,
      (errorCode) => errorCode === concurrentTransactions,
    );
    const result = decodeAddPartitionsToTxnResponse(apiVersion, response.body);
    const partitionResult = result.topics
      .find((entry) => entry.name === topic)?.partitions
      .find((entry) => entry.partitionIndex === partition);
    if (!partitionResult) {
      throw new KafkaProtocolError(`AddPartitionsToTxn response omitted ${topic} partition ${partition}`);
    }
    if (partitionResult.errorCode !== 0) {
      throw this.produceError(partitionResult.errorCode, topic, partition);
    }
    this.transactionPartitions.add(key);
  }

  private async ensureProducerIdentity(deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs): Promise<void> {
    if (this.producerId !== undefined) {
      if (this.transactionActive && this.transactionProducerIdentity === undefined) {
        this.transactionProducerIdentity = { producerId: this.producerId, producerEpoch: this.producerEpoch };
      }
      return;
    }
    if (this.transactionActive && this.transactionProducerIdentity !== undefined) {
      throw this.transactionFailure ?? new KafkaProtocolError(
        'Kafka transaction producer identity was reset and cannot be reinitialized while the transaction is active',
      );
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, initProducerIdApiKey, {
      minimum: initProducerIdApiMinVersion,
      maximum: initProducerIdApiMaxVersion,
    });
    if (this.enable2Pc && apiVersion < 6) {
      throw new KafkaProtocolError('Kafka broker does not support InitProducerId v6 two-phase commit');
    }
    const requestBody = (requestApiVersion: number) => encodeInitProducerIdRequest(requestApiVersion, {
        transactionalId: this.transactionalId ?? null,
        transactionTimeoutMs: 60_000,
        enable2Pc: this.enable2Pc,
      });
    const { response } = this.transactionalId === undefined
      ? { response: await this.requestBootstrapBroker(
        initProducerIdApiKey,
        { minimum: apiVersion, maximum: apiVersion },
        requestBody(apiVersion),
      ) }
      : await this.requestTransactionCoordinator(
        this.transactionalId,
        initProducerIdApiKey,
        { minimum: apiVersion, maximum: apiVersion },
        requestBody,
        (body, responseApiVersion) => decodeInitProducerIdResponse(responseApiVersion, body).errorCode,
        deliveryDeadlineMs,
      );
    const result = decodeInitProducerIdResponse(apiVersion, response.body);
    if (result.errorCode !== 0 || result.producerId < 0n || result.producerEpoch < 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(
        result.errorCode,
        `Kafka broker could not initialize an idempotent producer: ${errorName}`,
      );
    }
    this.producerId = result.producerId;
    this.producerEpoch = result.producerEpoch;
    if (this.transactionActive && this.transactionProducerIdentity === undefined) {
      this.transactionProducerIdentity = { producerId: result.producerId, producerEpoch: result.producerEpoch };
    }
  }

  private async produceIdempotentPartition(
    topic: string,
    partition: number,
    messages: readonly KafkaProduceMessage[],
    timeoutMs: number,
    deliveryDeadlineMs: number,
  ): Promise<KafkaRecordMetadata> {
    await this.ensureProducerIdentity(deliveryDeadlineMs);
    const transactionalId = this.transactionalId ?? null;
    if (transactionalId !== null) {
      await this.addTransactionalPartition(topic, partition, deliveryDeadlineMs);
    }
    const key = JSON.stringify([topic, partition]);
    const baseSequence = this.producerSequences.get(key) ?? 0;
    const recordSet = encodeRecordBatch(messages, this.maxFrameBytes, {
      producerId: this.producerId!,
      producerEpoch: this.producerEpoch,
      baseSequence,
      compression: this.compression,
      ...(transactionalId === null ? {} : { isTransactional: true }),
    });
    const pending: PendingIdempotentBatch = {
      key,
      topic,
      partition,
      recordSet,
      baseSequence,
      recordCount: messages.length,
      timeoutMs,
      deliveryDeadlineMs,
      transactionalId,
    };
    this.pendingIdempotentBatches.set(key, pending);
    return this.flushIdempotentBatch(pending);
  }

  private async flushPendingIdempotentBatches(): Promise<void> {
    for (const pending of [...this.pendingIdempotentBatches.values()]) {
      await this.flushIdempotentBatch(pending);
    }
  }

  private async flushIdempotentBatch(pending: PendingIdempotentBatch): Promise<KafkaRecordMetadata> {
    let lastError: Error | undefined;
    const deliveryDeadlineMs = Number.isSafeInteger(pending.deliveryDeadlineMs)
      ? pending.deliveryDeadlineMs
      : Date.now() + this.deliveryTimeoutMs;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      try {
        const metadata = await this.topicMetadata(pending.topic, deliveryDeadlineMs);
        const partitionMetadata = metadata.partitions.find((entry) =>
          entry.partitionIndex === pending.partition);
        if (!partitionMetadata) {
          throw new KafkaBrokerError(3, `Kafka topic ${pending.topic} has no partition ${pending.partition}`, {
            topic: pending.topic,
            partition: pending.partition,
          });
        }
        if (partitionMetadata.errorCode !== 0) {
          throw this.produceError(partitionMetadata.errorCode, pending.topic, pending.partition);
        }
        const broker = this.metadataValue?.brokers.find((entry) =>
          entry.nodeId === partitionMetadata.leaderId);
        if (!broker) {
          throw new KafkaBrokerError(5, `Kafka topic ${pending.topic} partition ${pending.partition} has no leader`, {
            topic: pending.topic,
            partition: pending.partition,
          });
        }
        const maxProduceVersion = pending.transactionalId === null ? produceApiMaxVersion : 11;
        const remainingMs = deliveryDeadlineMs - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        const { response, apiVersion } = await this.requestToBrokerWithVersion(
          broker,
          produceApiKey,
          { minimum: produceApiVersion, maximum: maxProduceVersion },
          (version) => encodeProduceRequest(version, {
            acks: -1,
            timeoutMs: pending.timeoutMs,
            transactionalId: pending.transactionalId,
            topics: [{
              name: pending.topic,
              ...(metadata.topicId === undefined ? {} : { topicId: metadata.topicId }),
              partitions: [{
                partitionIndex: pending.partition,
                records: [],
                recordSet: pending.recordSet,
              }],
            }],
          }, this.maxFrameBytes),
          true,
          {
            connectionTimeoutMs: Math.min(this.connectionTimeoutMs, remainingMs),
            timeoutMs: Math.min(this.requestTimeoutMs, remainingMs),
          },
        );
        if (!response) {
          throw new KafkaProtocolError('Kafka broker returned no Produce response');
        }
        const decoded = decodeProduceResponse(apiVersion, response.body);
        const partitionResponse = decoded.topics
          .find((entry) => metadata.topicId !== undefined && entry.topicId !== undefined
            ? entry.topicId === metadata.topicId
            : entry.name === pending.topic)?.partitions
          .find((entry) => entry.partitionIndex === pending.partition);
        if (!partitionResponse) {
          throw new KafkaProtocolError(
            `Kafka Produce response omitted ${pending.topic} partition ${pending.partition}`,
          );
        }
        if (partitionResponse.errorCode === 0 || partitionResponse.errorCode === duplicateSequenceNumber) {
          this.pendingIdempotentBatches.delete(pending.key);
          this.producerSequences.set(
            pending.key,
            (pending.baseSequence + pending.recordCount) % 0x8000_0000,
          );
          return {
            topic: pending.topic,
            partition: pending.partition,
            baseOffset: partitionResponse.errorCode === duplicateSequenceNumber
              ? null
              : partitionResponse.baseOffset,
          };
        }
        const error = this.produceError(partitionResponse.errorCode, pending.topic, pending.partition);
        if (!isRetriableIdempotentError(error)) {
          this.resetIdempotentProducer();
          throw error;
        }
        lastError = error;
      } catch (cause) {
        const error = cause instanceof Error ? cause : new Error(String(cause));
        if (!isRetriableIdempotentError(error)) {
          this.pendingIdempotentBatches.delete(pending.key);
          this.resetIdempotentProducer();
          throw error;
        }
        lastError = error;
      }
      const remainingMs = deliveryDeadlineMs - Date.now();
      if (remainingMs > 0) {
        try {
          await this.fetchMetadata([pending.topic], Math.min(this.requestTimeoutMs, remainingMs));
        } catch (cause) {
          lastError ??= cause instanceof Error ? cause : new Error(String(cause));
        }
        const retryDelayMs = Math.min(25 * (2 ** Math.min(attempt, 5)), 800, deliveryDeadlineMs - Date.now());
        if (retryDelayMs > 0) {
          await new Promise<void>((resolve) => setTimeout(resolve, retryDelayMs));
        }
      }
    }
    const error = lastError ?? new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
    this.pendingIdempotentBatches.delete(pending.key);
    this.resetIdempotentProducer();
    throw error;
  }

  private resetIdempotentProducer(): void {
    this.producerId = undefined;
    this.producerEpoch = -1;
    this.producerSequences.clear();
    this.pendingIdempotentBatches.clear();
    this.transactionPartitions.clear();
    this.transactionCoordinator = undefined;
  }

  disconnect(): void {
    if (this.state === 'closed') {
      return;
    }
    this.state = 'closed';
    if (this.metadataRefreshTimer !== undefined) {
      clearInterval(this.metadataRefreshTimer);
      this.metadataRefreshTimer = undefined;
    }
    const pendingBatch = this.pendingBufferedProduceBatch;
    if (pendingBatch) {
      this.pendingBufferedProduceBatch = undefined;
      pendingBatch.cancelled = new KafkaTransportError(
        'Kafka client disconnected before buffered Produce was sent',
      );
      if (pendingBatch.timer !== undefined) {
        clearTimeout(pendingBatch.timer);
        pendingBatch.timer = undefined;
      }
      for (const call of pendingBatch.calls) {
        call.reject(pendingBatch.cancelled);
      }
      pendingBatch.release();
    }
    this.connection?.close();
    this.connection = undefined;
    this.controllerBootstrapConnection?.connection.close();
    this.controllerBootstrapConnection = undefined;
    for (const connection of this.openingNodeConnections) {
      connection.close();
    }
    this.openingNodeConnections.clear();
    for (const { connection } of this.nodeConnections.values()) {
      connection.close();
    }
    this.nodeConnections.clear();
    for (const connections of this.scopedNodeConnections.values()) {
      for (const { connection } of connections.values()) {
        connection.close();
      }
    }
    this.scopedNodeConnections.clear();
    this.pendingScopedNodeConnections.clear();
  }

  /** @internal */
  releaseConsumerConnections(connectionScope: object): void {
    for (const { connection } of this.scopedNodeConnections.get(connectionScope)?.values() ?? []) {
      connection.close();
    }
    this.scopedNodeConnections.delete(connectionScope);
    this.pendingScopedNodeConnections.delete(connectionScope);
  }

  private async topicMetadata(topic: string, deliveryDeadlineMs?: number) {
    let metadata = this.metadataValue?.topics.find((candidate) => candidate.name === topic);
    if (metadata?.errorCode === 0) {
      return metadata;
    }

    const deadline = Math.min(
      Date.now() + this.requestTimeoutMs,
      deliveryDeadlineMs ?? Number.POSITIVE_INFINITY,
    );
    while (true) {
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        throw this.produceError(unknownTopicOrPartition, topic);
      }
      await this.fetchMetadata([topic], Math.min(this.requestTimeoutMs, remainingMs));
      metadata = this.metadataValue?.topics.find((candidate) => candidate.name === topic);
      if (metadata?.errorCode === 0) {
        return metadata;
      }
      if (metadata && metadata.errorCode !== unknownTopicOrPartition) {
        throw this.produceError(metadata.errorCode, topic);
      }
      const retryWaitMs = deadline - Date.now();
      if (retryWaitMs <= 0) {
        throw this.produceError(unknownTopicOrPartition, topic);
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(topicMetadataRetryIntervalMs, retryWaitMs)));
    }
  }

  private selectPartition(
    message: KafkaProduceMessage,
    partitions: readonly KafkaMetadata['topics'][number]['partitions'][number][],
    topic: string,
  ): KafkaMetadata['topics'][number]['partitions'][number] {
    let partitionIndex: number;
    if (message.partition !== undefined) {
      if (!Number.isSafeInteger(message.partition) || message.partition < 0) {
        throw new KafkaProtocolError('Kafka record partition must be a non-negative safe integer');
      }
      partitionIndex = message.partition;
    } else {
      const key = typeof message.key === 'string'
        ? new TextEncoder().encode(message.key)
        : message.key;
      if (key !== undefined && key !== null) {
        partitionIndex = positiveMurmur2(key) % partitions.length;
      } else {
        const available = partitions.filter((candidate) =>
          candidate.errorCode === 0 && candidate.leaderId >= 0);
        if (available.length === 0) {
          throw new KafkaBrokerError(5, `Kafka topic ${topic} has no available partition leaders`, {
            topic,
          });
        }
        partitionIndex = available[this.nextPartition % available.length]?.partitionIndex ?? 0;
        this.nextPartition += 1;
      }
    }
    const partition = partitions.find((candidate) => candidate.partitionIndex === partitionIndex);
    if (!partition) {
      throw new KafkaProtocolError(`Kafka topic ${topic} has no partition ${partitionIndex}`);
    }
    if (partition.errorCode !== 0) {
      throw this.produceError(partition.errorCode, topic, partitionIndex);
    }
    return partition;
  }

  private produceError(errorCode: number, topic: string, partition?: number): KafkaBrokerError {
    const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
    const destination = partition === undefined ? `topic ${topic}` : `${topic} partition ${partition}`;
    const options = partition === undefined ? { topic } : { topic, partition };
    return new KafkaBrokerError(errorCode, `Kafka broker returned ${errorName} for ${destination}`, {
      ...options,
    });
  }

  private async requestToBrokerWithVersion(
    broker: KafkaMetadata['brokers'][number],
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    expectResponse = true,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<{ readonly response: KafkaResponse | undefined; readonly apiVersion: number }> {
    let brokerConnection: KafkaBrokerConnection;
    try {
      brokerConnection = await waitForAbort(this.connectionForBroker(
        broker,
        requestOptions.connectionScope,
        requestOptions.connectionTimeoutMs,
      ), requestOptions.signal);
    } catch (cause) {
      if (requestOptions.signal?.aborted) {
        throw requestOptions.signal.reason ?? cause;
      }
      if (cause instanceof KafkaTransportError) {
        throw new KafkaBrokerConnectionError(broker.nodeId, cause);
      }
      throw cause;
    }
    const apiVersion = negotiateApiVersion(
      brokerConnection.apiVersions,
      apiKey,
      supportedVersions,
    );
    const request = {
      apiKey,
      apiVersion,
      body: bodyForVersion(apiVersion),
      requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      ...(requestOptions.minimumTimeoutMs === undefined
        ? {}
        : { minimumTimeoutMs: requestOptions.minimumTimeoutMs }),
      ...(requestOptions.timeoutMs === undefined ? {} : { timeoutMs: requestOptions.timeoutMs }),
      ...(requestOptions.signal === undefined ? {} : { signal: requestOptions.signal }),
    };
    try {
      if (!expectResponse) {
        await brokerConnection.connection.send(request);
        return { response: undefined, apiVersion };
      }
      return { response: await brokerConnection.connection.request(request), apiVersion };
    } catch (cause) {
      if (!brokerConnection.connection.connected) {
        this.removeBrokerConnection(broker.nodeId, requestOptions.connectionScope);
      }
      throw cause;
    }
  }

  private async requestToBroker(
    broker: KafkaMetadata['brokers'][number],
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    expectResponse = true,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse | undefined> {
    return (await this.requestToBrokerWithVersion(
      broker,
      apiKey,
      supportedVersions,
      () => body,
      expectResponse,
      requestOptions,
    )).response;
  }

  private async connectionForBroker(
    broker: KafkaMetadata['brokers'][number],
    connectionScope?: object,
    connectionTimeoutMs = this.connectionTimeoutMs,
  ): Promise<KafkaBrokerConnection> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    let connections = this.nodeConnections;
    let pendingConnections = this.pendingNodeConnections;
    if (connectionScope !== undefined) {
      connections = this.scopedNodeConnections.get(connectionScope) ?? new Map<number, KafkaBrokerConnection>();
      this.scopedNodeConnections.set(connectionScope, connections);
      pendingConnections = this.pendingScopedNodeConnections.get(connectionScope) ??
        new Map<number, Promise<KafkaBrokerConnection>>();
      this.pendingScopedNodeConnections.set(connectionScope, pendingConnections);
    }
    const cached = connections.get(broker.nodeId);
    if (cached?.connection.connected) {
      return cached;
    }
    if (cached) {
      cached.connection.close();
      connections.delete(broker.nodeId);
    }
    const pending = pendingConnections.get(broker.nodeId);
    if (pending) {
      return pending;
    }
    const opening = (async () => {
      const connection = new KafkaConnection({
        host: broker.host,
        port: broker.port,
        clientId: this.clientId,
        connectionTimeoutMs: positiveInteger(connectionTimeoutMs, 'connectionTimeoutMs'),
        requestTimeoutMs: this.requestTimeoutMs,
        maxFrameBytes: this.maxFrameBytes,
        ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
      });
      this.openingNodeConnections.add(connection);
      try {
        await connection.connect();
        const apiVersions = await requestApiVersions(connection);
        if (this.state === 'closed') {
          throw new KafkaTransportError('Kafka client closed while opening a broker connection');
        }
        await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
        if (this.isClosed()) {
          throw new KafkaTransportError('Kafka client closed while authenticating a broker connection');
        }
        if (connectionScope !== undefined && this.scopedNodeConnections.get(connectionScope) !== connections) {
          throw new KafkaTransportError('Kafka consumer closed while opening a broker connection');
        }
        connections.set(broker.nodeId, { connection, apiVersions });
        return { connection, apiVersions };
      } catch (cause) {
        connection.close();
        throw cause;
      } finally {
        this.openingNodeConnections.delete(connection);
      }
    })();
    pendingConnections.set(broker.nodeId, opening);
    try {
      return await opening;
    } finally {
      if (pendingConnections.get(broker.nodeId) === opening) {
        pendingConnections.delete(broker.nodeId);
      }
      if (connectionScope !== undefined && pendingConnections.size === 0 &&
        this.pendingScopedNodeConnections.get(connectionScope) === pendingConnections) {
        this.pendingScopedNodeConnections.delete(connectionScope);
      }
    }
  }

  private removeBrokerConnection(brokerId: number, connectionScope?: object): void {
    if (connectionScope === undefined) {
      this.nodeConnections.delete(brokerId);
    } else {
      this.scopedNodeConnections.get(connectionScope)?.delete(brokerId);
    }
  }

  private async connectionForControllerBootstrap(): Promise<KafkaBrokerConnection> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    if (this.controllers.length === 0) {
      throw new KafkaProtocolError('Controller bootstrap addresses are required for controller APIs');
    }
    const cached = this.controllerBootstrapConnection;
    if (cached?.connection.connected) {
      return cached;
    }
    cached?.connection.close();
    this.controllerBootstrapConnection = undefined;
    if (this.controllerBootstrapTask) {
      return this.controllerBootstrapTask;
    }
    const opening = (async () => {
      const failures: Error[] = [];
      for (const controller of this.controllers) {
        const connection = new KafkaConnection({
          host: controller.host,
          port: controller.port,
          clientId: this.clientId,
          connectionTimeoutMs: this.connectionTimeoutMs,
          requestTimeoutMs: this.requestTimeoutMs,
          maxFrameBytes: this.maxFrameBytes,
          ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
        });
        this.openingNodeConnections.add(connection);
        try {
          await connection.connect();
          const apiVersions = await requestApiVersions(connection);
          negotiateApiVersion(apiVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
          await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
          if (this.isClosed()) {
            throw new KafkaTransportError('Kafka client closed while opening a controller connection');
          }
          const controllerConnection = { connection, apiVersions };
          this.controllerBootstrapConnection = controllerConnection;
          return controllerConnection;
        } catch (cause) {
          connection.close();
          if (this.isClosed()) {
            throw cause instanceof Error ? cause : new KafkaTransportError(String(cause));
          }
          failures.push(cause instanceof Error ? cause : new Error(String(cause)));
        } finally {
          this.openingNodeConnections.delete(connection);
        }
      }
      throw new AggregateError(failures, 'Unable to connect to any Kafka controller bootstrap address');
    })();
    this.controllerBootstrapTask = opening;
    try {
      return await opening;
    } finally {
      if (this.controllerBootstrapTask === opening) {
        this.controllerBootstrapTask = undefined;
      }
    }
  }

  private cacheMatchingBrokerConnections(
    connection: KafkaConnection,
    apiVersions: readonly KafkaApiVersion[],
    metadata: KafkaMetadata,
    bootstrapAddress?: KafkaBrokerAddress,
  ): void {
    for (const broker of metadata.brokers) {
      const matchesBootstrap = bootstrapAddress && broker.port === bootstrapAddress.port &&
        broker.host.toLowerCase() === bootstrapAddress.host.toLowerCase();
      const matchesCurrent = this.nodeConnections.get(broker.nodeId)?.connection === connection;
      if (matchesBootstrap || matchesCurrent) {
        this.nodeConnections.set(broker.nodeId, { connection, apiVersions });
      }
    }
  }
}

export type KafkaAdminClient = KafkaClient['admin'];

function positiveMurmur2(bytes: Uint8Array): number {
  let hash = 0x9747_b28c ^ bytes.byteLength;
  const multiplier = 0x5bd1_e995;
  let offset = 0;
  let remaining = bytes.byteLength;
  while (remaining >= 4) {
    let value = (bytes[offset] ?? 0) & 0xff;
    value |= ((bytes[offset + 1] ?? 0) & 0xff) << 8;
    value |= ((bytes[offset + 2] ?? 0) & 0xff) << 16;
    value |= ((bytes[offset + 3] ?? 0) & 0xff) << 24;
    value = Math.imul(value, multiplier);
    value ^= value >>> 24;
    value = Math.imul(value, multiplier);
    hash = Math.imul(hash, multiplier) ^ value;
    offset += 4;
    remaining -= 4;
  }
  if (remaining === 3) hash ^= (bytes[offset + 2] ?? 0) << 16;
  if (remaining >= 2) hash ^= (bytes[offset + 1] ?? 0) << 8;
  if (remaining >= 1) {
    hash ^= bytes[offset] ?? 0;
    hash = Math.imul(hash, multiplier);
  }
  hash ^= hash >>> 13;
  hash = Math.imul(hash, multiplier);
  hash ^= hash >>> 15;
  return hash & 0x7fff_ffff;
}

function isRetriableIdempotentError(error: Error): boolean {
  return error instanceof KafkaTransportError ||
    (error instanceof KafkaBrokerError &&
      retryableIdempotentProduceErrors.has(error.errorCode));
}
