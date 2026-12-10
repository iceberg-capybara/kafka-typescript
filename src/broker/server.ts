import {
  brokerNotAvailable,
  clusterAuthorizationFailed,
  coordinatorNotAvailable,
  featureUpdateFailed,
  fencedLeaderEpoch,
  groupAuthorizationFailed,
  inconsistentGroupProtocol,
  invalidConfig,
  invalidGroupId,
  invalidRequest,
  invalidTopic,
  kafkaStorageError,
  leaderNotAvailable,
  mismatchedEndpointType,
  notController,
  notLeaderOrFollower,
  rebootstrapRequired,
  requestTimedOut,
  resourceNotFound,
  topicAuthorizationFailed,
  transactionalIdAuthorizationFailed,
  unknownLeaderEpoch,
  unknownTopicId,
  unknownTopicOrPartition,
  unsupportedEndpointType,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { createServer, isIP, type Server, type Socket } from 'node:net';

import { createServer as createTlsServer, TLSSocket, type PeerCertificate, type TlsOptions } from 'node:tls';
import { statfs } from 'node:fs/promises';

import { resolve } from 'node:path';
import { debuglog } from 'node:util';
import { KafkaConnection } from '../network/kafka-connection.js';
import {
  KafkaBrokerError,
  KafkaMetadataCommitTimeoutError,
  KafkaProduceError,
  KafkaProtocolError,
} from '../errors.js';
import { KafkaSecurityApiHandler } from './security-api-handler.js';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import { apiVersionsKey } from '../protocol/api-versions.js';
import {
  createPartitionsApiKey,
  createTopicsApiKey,
  deleteRecordsApiKey,
  deleteTopicsApiKey,
} from '../protocol/admin.js';
import { metadataApiKey } from '../protocol/metadata.js';
import { decodeEnvelopeEmbeddedResponse, decodeEnvelopeResponse, encodeEnvelopeClientHostAddress, encodeEnvelopeEmbeddedRequest, encodeEnvelopePrincipal, encodeEnvelopeRequest, envelopeApiKey } from '../protocol/envelope.js';
import {
  decodeUpdateFeaturesRequest,
  encodeUpdateFeaturesResponse,
  updateFeaturesApiKey,
} from '../protocol/update-features.js';
import { createAclsApiKey, deleteAclsApiKey, describeAclsApiKey } from '../protocol/acl.js';
import { alterClientQuotasApiKey, describeClientQuotasApiKey } from '../protocol/client-quotas.js';

import { KafkaAclAuthorizer, kafkaAclOperations, kafkaAclResourceTypes, type KafkaAclAuthorizerOptions } from './acl-authorizer.js';
import {
  alterConfigsApiResponse,
  describeConfigsApiResponse,
  incrementalAlterConfigsApiResponse,
} from './config-api-handler.js';
import { dispatchClusterManagementApiRequest as dispatchKafkaClusterManagementApiRequest } from './cluster-management-api-handler.js';
import { dispatchRecordAndOffsetApiRequest as dispatchKafkaRecordAndOffsetApiRequest } from './record-offset-api-handler.js';
import { dispatchTopicAdministrationApiRequest as dispatchKafkaTopicAdministrationApiRequest } from './topic-administration-api-handler.js';
import { KafkaTopicAdminResponseHandler } from './topic-admin-response-handler.js';
import { internalOffsetsTopic, produceApiResponse, type KafkaProduceApiHandlerContext } from './produce-api-handler.js';
import { fetchApiResponse, type KafkaFetchApiHandlerContext } from './fetch-api-handler.js';
import { listOffsetsApiResponse } from './list-offsets-api-handler.js';
import {
  describeShareGroupOffsetsApiResponse,
  shareOffsetIdentityKey,
  type KafkaShareGroupPartitionOffsetRequest,
} from './share-group-offsets-api-handler.js';
import { alterUserScramCredentialsApiKey, describeUserScramCredentialsApiKey } from '../protocol/scram-admin.js';
import { createDelegationTokenApiKey, describeDelegationTokenApiKey, expireDelegationTokenApiKey, renewDelegationTokenApiKey } from '../protocol/delegation-token.js';
import {
  alterConfigsApiKey,
  describeConfigsApiKey,
  incrementalAlterConfigsApiKey,
} from '../protocol/configs.js';
import { KafkaLogManager, type KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaLogHandler } from '../observability.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { KafkaProducerIdManager } from '../storage/producer-id-manager.js';
import { KafkaTransactionManager, type KafkaTransactionMarkerDispatch } from '../storage/transaction-manager.js';
import { transactionStatePartition } from '../protocol/transaction-state.js';
import {
  defaultShareStateColdPartitionSnapshotIntervalMs,
  defaultShareStateSnapshotUpdateRecordsPerSnapshot,
  defaultShareStateTopicPruneIntervalMs,
  defaultShareStateWriteTimeoutMs,
  KafkaShareStateManager,
} from './share-state-manager.js';
import { KafkaShareFetchManager } from './share-fetch-manager.js';
import {
  dispatchShareGroupApiRequest as dispatchKafkaShareGroupApiRequest,
  type KafkaShareGroupApiContext,
} from './share-group-api-handler.js';
import {
  dispatchConsumerGroupApiRequest as dispatchKafkaConsumerGroupApiRequest,
  type KafkaConsumerGroupApiContext,
} from './consumer-group-api-handler.js';
import {
  dispatchClassicGroupApiRequest as dispatchKafkaClassicGroupApiRequest,
  type KafkaClassicGroupApiContext,
} from './classic-group-api-handler.js';
import {
  dispatchTransactionApiRequest as dispatchKafkaTransactionApiRequest,
  type KafkaTransactionApiContext,
} from './transaction-api-handler.js';
import { KafkaShareStateClient } from './share-state-client.js';
import { KafkaClientQuotaManager } from './client-quota-manager.js';
import {
  KafkaBrokerConnectionManager,
  type KafkaBrokerListener,
  type KafkaBrokerRequestEvent,
  type KafkaRequestQuotaContext,
} from './connection-manager.js';
import {
  KafkaClientTelemetryManager,
  type KafkaClientMetricsSubscription,
  type KafkaClientTelemetryClientContext,
  type KafkaClientTelemetryExporter,
} from './client-telemetry-manager.js';
import {
  brokerHeartbeatApiKey,
  brokerRegistrationApiKey,
  unregisterBrokerApiKey,
  encodeUnregisterBrokerResponse,
  type KafkaBrokerHeartbeatResponse,
} from '../protocol/broker-lifecycle.js';
import {
  controllerRegistrationApiKey,
  unregisterControllerApiKey,
} from '../protocol/controller-lifecycle.js';
import {
  decodeListConfigResourcesRequest,
  encodeListConfigResourcesResponse,
  kafkaConfigResourceTypes,
  listConfigResourcesApiKey,
  type KafkaListConfigResource,
} from '../protocol/config-resources.js';
import {
  decodeGetTelemetrySubscriptionsRequest,
  decodePushTelemetryRequest,
  encodeGetTelemetrySubscriptionsResponse,
  encodePushTelemetryResponse,
  getTelemetrySubscriptionsApiKey,
  getTelemetrySubscriptionsMaxVersion,
  getTelemetrySubscriptionsMinVersion,
  pushTelemetryApiKey,
  pushTelemetryMaxVersion,
  pushTelemetryMinVersion,
} from '../protocol/telemetry.js';
import { produceApiKey } from '../protocol/produce.js';
import {
  decodeListOffsetsResponse,
  encodeListOffsetsRequest,
  listOffsetsLatestTimestamp,
  listOffsetsApiKey,
} from '../protocol/list-offsets.js';
import {
  decodeAlterShareGroupOffsetsRequest,
  decodeDeleteShareGroupOffsetsRequest,
  alterShareGroupOffsetsApiKey,
  describeShareGroupOffsetsApiKey,
  deleteShareGroupOffsetsApiKey,
  encodeAlterShareGroupOffsetsResponse,
  encodeDeleteShareGroupOffsetsResponse,
  type KafkaAlterShareGroupOffsetsResponse,
  type KafkaDeleteShareGroupOffsetsResponse,
  type KafkaDescribeShareGroupOffsetsRequestGroup,
} from '../protocol/share-offsets.js';
import {
  decodeOffsetForLeaderEpochRequest,
  encodeOffsetForLeaderEpochResponse,
  offsetForLeaderEpochApiKey,
  type KafkaOffsetForLeaderEpochResponseTopic,
} from '../protocol/leader-epoch.js';
import {
  decodeDescribeTopicPartitionsRequest,
  describeTopicPartitionsApiKey,
  encodeDescribeTopicPartitionsResponse,
  type KafkaDescribeTopicPartitionsTopic,
} from '../protocol/topic-partitions.js';
import {
  decodeDescribeClusterRequest,
  describeClusterApiKey,
  describeClusterAuthorizedOperationsOmitted,
  describeClusterBrokerEndpoint,
  describeClusterControllerEndpoint,
  encodeDescribeClusterResponse,
  type KafkaDescribeClusterBroker,
} from '../protocol/describe-cluster.js';
import {
  decodeDescribeProducersRequest,
  describeProducersApiKey,
  encodeDescribeProducersResponse,
  type KafkaDescribeProducersPartition,
  type KafkaDescribeProducersResponse,
} from '../protocol/describe-producers.js';
import {
  decodeDescribeLogDirsRequest,
  describeLogDirsApiKey,
  encodeDescribeLogDirsResponse,
  type KafkaDescribeLogDirResult,
  type KafkaDescribeLogDirsTopic,
} from '../protocol/log-dirs.js';
import {
  alterReplicaLogDirsApiKey,
  decodeAlterReplicaLogDirsRequest,
  encodeAlterReplicaLogDirsResponse,
  type KafkaAlterReplicaLogDirsTopicResult,
} from '../protocol/alter-replica-log-dirs.js';
import { assignReplicasToDirsApiKey } from '../protocol/assign-replicas-to-dirs.js';
import {
  electLeadersApiKey,
} from '../protocol/elect-leaders.js';
import {
  alterPartitionReassignmentsApiKey,
  listPartitionReassignmentsApiKey,
} from '../protocol/partition-reassignments.js';
import {
  describeTransactionsApiKey,
  listTransactionsApiKey,
} from '../protocol/transaction-admin.js';
import {
  describeQuorumApiKey,
} from '../protocol/describe-quorum.js';
import {
  addRaftVoterApiKey,
  removeRaftVoterApiKey,
  updateRaftVoterApiKey,
} from '../protocol/raft-voters.js';
import { KafkaRaftController } from '../raft/controller.js';
import { KafkaRaftPeerClient } from '../raft/peer-client.js';
import {
  KafkaGroupCoordinator,
  type KafkaGroupCoordinatorOptions,
  type KafkaStreamsGroupTopologyDescriptionPlugin,
} from './group-coordinator.js';
import { KafkaReplicaManager } from './replica-manager.js';
import { getBrokerLifecycleEndpoints, KafkaBrokerLifecycleManager } from './broker-lifecycle-manager.js';
import { type KafkaOAuthBearerAuthenticator, type KafkaPlainSaslAuthenticator, type KafkaSaslMechanismName, type KafkaSaslSession } from './scram-authenticator.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaAccessControlEntryRecord, KafkaDelegationTokenRecord } from '../protocol/metadata-record.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import {
  initProducerIdApiKey,
  allocateProducerIdsApiKey,
} from '../protocol/producer-id.js';
import {
  findCoordinatorApiKey,
  heartbeatApiKey,
  joinGroupApiKey,
  leaveGroupApiKey,
  offsetCommitApiKey,
  offsetFetchApiKey,
  syncGroupApiKey,
} from '../protocol/consumer.js';
import {
  consumerGroupHeartbeatApiKey,
} from '../protocol/consumer-group.js';
import {
  consumerGroupDescribeApiKey,
} from '../protocol/consumer-group-admin.js';
import {
  streamsGroupHeartbeatApiKey,
  streamsGroupDescribeApiKey,
  streamsGroupTopologyDescriptionUpdateApiKey,
} from '../protocol/streams-group.js';
import {
  shareAcknowledgeApiKey,
  shareGroupDescribeApiKey,
  shareGroupHeartbeatApiKey,
  shareFetchApiKey,
} from '../protocol/share.js';
import {
  deleteShareGroupStateApiKey,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  writeShareGroupStateApiKey,
} from '../protocol/share-state.js';
import {
  addOffsetsToTxnApiKey,
  addPartitionsToTxnApiKey,
  addPartitionsToTxnApiMaxVersion,
  decodeAddPartitionsToTxnResponse,
  decodeWriteTxnMarkersResponse,
  encodeKafkaTransactionMarkerBatch,
  encodeAddPartitionsToTxnRequest,
  encodeWriteTxnMarkersRequest,
  endTxnApiKey,
  writeTxnMarkersApiKey,
  writeTxnMarkersApiMaxVersion,
  type KafkaWriteTxnMarkersMarker,
  type KafkaWriteTxnMarkersResultTopic,
  txnOffsetCommitApiKey,
} from '../protocol/transaction.js';
import { fetchSnapshotApiKey } from '../raft/fetch-snapshot-protocol.js';
import {
  alterPartitionApiKey,
} from '../raft/alter-partition-protocol.js';
import {
  describeGroupsApiKey,
  deleteGroupsApiKey,
  listGroupsApiKey,
} from '../protocol/group-admin.js';
import {
  offsetDeleteApiKey,
} from '../protocol/offset-admin.js';
import {
  beginQuorumEpochApiKey,
  endQuorumEpochApiKey,
} from '../raft/epoch-protocol.js';
import { voteApiKey } from '../raft/protocol.js';
import { fetchApiKey } from '../protocol/fetch.js';
import {
  decodeBrokerRequest,
  decodeApiVersionsRequest,
  brokerApiVersions,
  controllerApiVersions,
  decodeMetadataRequest,
  encodeApiVersionsResponse,
  encodeMetadataResponse,
} from './protocol.js';


























const defaultPort = 9092;












const defaultDelegationTokenMaxLifetimeMs = 7 * 24 * 60 * 60 * 1_000;
const defaultDelegationTokenExpiryTimeMs = 24 * 60 * 60 * 1_000;
const defaultDelegationTokenExpiryCheckIntervalMs = 60 * 60 * 1_000;
const brokerStartupDebug = debuglog('kafka:broker-startup');
const brokerRequestDebug = debuglog('kafka:broker-request');
const defaultMaxRequestBytes = 100 * 1024 * 1024;
const defaultMaxUnauthenticatedRequestBytes = 1024 * 1024;
const defaultMaxBufferedRequestBytes = 512 * 1024 * 1024;
const defaultMaxBufferedResponseBytes = 512 * 1024 * 1024;
const defaultMaxResponseBytes = 100 * 1024 * 1024;
const defaultEncodedResponseBytes = 100 * 1024 * 1024;
const fetchResponseHeadroomBytes = 1_024;
const defaultMaxConnections = 10_000;
const defaultMaxConnectionsPerIp = 1_000;
const defaultConnectionsMaxIdleMs = 10 * 60 * 1_000;
const defaultRequestReceiveTimeoutMs = 5 * 60 * 1_000;
const defaultResponseWriteTimeoutMs = 30_000;
const internalTopicNames = new Set([internalOffsetsTopic, '__transaction_state', '__share_group_state']);
const clusterResourceName = 'kafka-cluster';
const defaultReplicaLagTimeMaxMs = 30_000;
const ZERO_TOPIC_ID = Buffer.alloc(16).toString('base64url');
export interface KafkaBrokerServerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly controllerBindHost?: string;
  readonly advertisedHost?: string;
  readonly nodeId?: number;
  readonly logDirectory: string;
  readonly logDirectories?: readonly string[];
  readonly autoCreateTopics?: boolean;
  readonly defaultPartitions?: number;
  readonly defaultReplicationFactor?: number;
  readonly minInSyncReplicas?: number;
  readonly replicaLagTimeMaxMs?: number;
  readonly brokers?: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly maxRequestBytes?: number;
  readonly maxUnauthenticatedRequestBytes?: number;
  readonly maxBufferedRequestBytes?: number;
  readonly maxBufferedResponseBytes?: number;
  readonly maxResponseBytes?: number;
  readonly maxBatchBytes?: number;
  readonly maxConnections?: number;
  readonly maxConnectionsPerIp?: number;
  readonly connectionsMaxIdleMs?: number;
  readonly connectionsMaxReauthMs?: number;
  readonly requestReceiveTimeoutMs?: number;
  readonly responseWriteTimeoutMs?: number;
  readonly producerIdExpirationMs?: number;
  readonly maxTransactionTimeoutMs?: number;
  readonly transaction2PcEnabled?: boolean;
  readonly logSegmentBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logRetentionMs?: bigint;
  readonly logRetentionBytes?: bigint;
  readonly logRetentionCheckIntervalMs?: number;
  readonly logAppendSyncIntervalMs?: number;
  readonly metadataSnapshotMaxRecordBytesBetweenSnapshots?: bigint;
  readonly metadataSnapshotMaxIntervalMs?: bigint;
  readonly shareCoordinatorSnapshotUpdateRecordsPerSnapshot?: number;
  readonly shareCoordinatorStateTopicPruneIntervalMs?: number;
  readonly shareCoordinatorColdPartitionSnapshotIntervalMs?: number;
  readonly shareCoordinatorWriteTimeoutMs?: number;
  readonly groupConsumerHeartbeatIntervalMs?: number;
  readonly groupConsumerSessionTimeoutMs?: number;
  readonly groupConsumerAssignors?: readonly ('uniform' | 'range')[];
  readonly groupConsumerMaxSize?: number;
  readonly groupShareHeartbeatIntervalMs?: number;
  readonly groupShareSessionTimeoutMs?: number;
  readonly groupShareMaxSize?: number;
  readonly groupStreamsHeartbeatIntervalMs?: number;
  readonly groupStreamsSessionTimeoutMs?: number;
  readonly groupStreamsMaxSize?: number;
  readonly groupStreamsInternalTopicCreationTimeoutMs?: number;
  readonly streamsGroupTopologyDescriptionPlugin?: KafkaStreamsGroupTopologyDescriptionPlugin;
  readonly clientTelemetryMaxBytes?: number;
  readonly clientTelemetryExporter?: KafkaClientTelemetryExporter;
  readonly onRequest?: (event: KafkaBrokerRequestEvent) => void;
  readonly onLog?: KafkaLogHandler;
  readonly tls?: KafkaBrokerTlsOptions;
  readonly controllerTls?: KafkaBrokerTlsOptions;
  readonly tlsClientPrincipalMapper?: KafkaTlsClientPrincipalMapper;
  readonly controllerTlsClientPrincipalMapper?: KafkaTlsClientPrincipalMapper;
  readonly saslMechanisms?: readonly KafkaSaslMechanismName[];
  readonly plainSaslAuthenticator?: KafkaPlainSaslAuthenticator;
  readonly oauthBearerAuthenticator?: KafkaOAuthBearerAuthenticator;
  readonly interBrokerSasl?: KafkaSASLOptions;
  readonly interBrokerPrincipal?: string;
  readonly aclAuthorizer?: KafkaAclAuthorizerOptions;
  readonly delegationTokenSecretKey?: string;
  readonly delegationTokenMaxLifetimeMs?: number;
  readonly delegationTokenExpiryTimeMs?: number;
  readonly delegationTokenExpiryCheckIntervalMs?: number;
}
export type KafkaBrokerTlsOptions = TlsOptions;

export type { KafkaBrokerRequestEvent } from './connection-manager.js';

export type KafkaTlsClientPrincipalMapper = (
  certificate: PeerCertificate,
  clientHost: string,
) => string | null | undefined | Promise<string | null | undefined>;

export interface KafkaBrokerServerAddress {
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
}

interface KafkaControllerForwardContext {
  readonly clientId: string | null;
  readonly clientHost: string;
  readonly principal: string;
  readonly tokenAuthenticated: boolean;
}

export class KafkaBrokerServer {
  private readonly connectionManager: KafkaBrokerConnectionManager;
  private server: Server | undefined;
  private controllerServer: Server | undefined;
  private logManager: KafkaLogManager | undefined;
  private readonly clientQuotaManager = new KafkaClientQuotaManager(() =>
    this.logManager?.getClientQuotaRecords() ?? []);
  private readonly clientTelemetryManager: KafkaClientTelemetryManager;
  private producerIdManager: KafkaProducerIdManager | undefined;
  private transactionManager: KafkaTransactionManager | undefined;
  private shareStateManager: KafkaShareStateManager | undefined;
  private shareFetchManager: KafkaShareFetchManager | undefined;
  private controller: KafkaRaftController | undefined;
  private groupCoordinator: KafkaGroupCoordinator | undefined;
  private readonly produceApiContext: KafkaProduceApiHandlerContext = {
    nodeId: () => this.nodeId,
    autoCreateTopics: () => this.autoCreateTopics,
    defaultPartitions: () => this.defaultPartitions,
    minInSyncReplicas: () => this.minInSyncReplicas,
    clusterResourceName,
    clientQuotaManager: this.clientQuotaManager,
    brokerMetadata: () => this.brokerMetadata(),
    hasCurrentMetadataLeader: () => this.requireController().hasCurrentMetadataLeader,
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireLogManager: () => this.requireLogManager(),
    requireTransactionManager: () => this.requireTransactionManager(),
    ensureTransactionPartition: (transactionalId, producerId, producerEpoch, topic, partition) =>
      this.ensureTransactionPartition(transactionalId, producerId, producerEpoch, topic, partition),
    refreshInSyncReplicas: (topic, partition, metadata, partitionLog, logManager) =>
      this.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager),
    waitForHighWatermark: (logManager, partitionLog, offset, timeoutMs, signal) =>
      this.waitForHighWatermark(logManager, partitionLog, offset, timeoutMs, signal),
  };
  private readonly topicAdminResponseHandler: KafkaTopicAdminResponseHandler;
  private readonly securityApiHandler: KafkaSecurityApiHandler;
  private readonly fetchApiContext: KafkaFetchApiHandlerContext = {
    nodeId: () => this.nodeId,
    maxResponseBytes: () => this.maxResponseBytes,
    clusterResourceName,
    clientQuotaManager: this.clientQuotaManager,
    brokerMetadata: () => this.brokerMetadata(),
    hasCurrentMetadataLeader: () => this.requireController().hasCurrentMetadataLeader,
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireLogManager: () => this.requireLogManager(),
    fetchResponseDataBytesLimit: () => this.fetchResponseDataBytesLimit(),
    fetchResponseReservationBytes: () => this.fetchResponseReservationBytes(),
    recordFollowerFetch: (topic, partition, replicaId, fetchOffset, logStartOffset, metadata, partitionLog, logManager) =>
      this.recordFollowerFetch(
        topic, partition, replicaId, fetchOffset, logStartOffset, metadata, partitionLog, logManager,
      ),
  };
  private readonly transactionApiContext: KafkaTransactionApiContext = {
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      coordinatorNotAvailable,
      groupAuthorizationFailed,
      leaderNotAvailable,
      requestTimedOut,
      topicAuthorizationFailed,
      transactionalIdAuthorizationFailed,
      unknownTopicId,
      unknownTopicOrPartition,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    isAuthorizedByResourceType: (principal, clientHost, resourceType, operation) =>
      this.isAuthorizedByResourceType(principal, clientHost, resourceType, operation),
    requireGroupCoordinator: () => this.requireGroupCoordinator(),
    requireLogManager: () => this.requireLogManager(),
    requireProducerIdManager: () => this.requireProducerIdManager(),
    requireTransactionManager: () => this.requireTransactionManager(),
    ensureTransactionPartition: (transactionalId, producerId, producerEpoch, topic, partition) =>
      this.ensureTransactionPartition(transactionalId, producerId, producerEpoch, topic, partition),
    appendTransactionMarkerPartitions: (logManager, marker, signal) =>
      this.appendTransactionMarkerPartitions(logManager, marker, signal),
  };
  private readonly classicGroupApiContext: KafkaClassicGroupApiContext = {
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      coordinatorNotAvailable,
      groupAuthorizationFailed,
      inconsistentGroupProtocol,
      invalidRequest,
      topicAuthorizationFailed,
      transactionalIdAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.requireGroupCoordinator(),
    findGroupCoordinator: (groupId) => this.findGroupCoordinator(groupId),
    findTransactionCoordinator: (transactionalId) => this.findTransactionCoordinator(transactionalId),
    requireShareStateManager: () => this.requireShareStateManager(),
    brokerAddresses: () => this.brokerAddresses(),
  };
  private readonly consumerGroupApiContext: KafkaConsumerGroupApiContext = {
    errors: {
      groupAuthorizationFailed,
      invalidRequest,
      topicAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.requireGroupCoordinator(),
    listTopics: () => this.logManager?.listTopics() ?? [],
    groupAuthorizedOperations: (principal, clientHost, groupId) =>
      this.groupAuthorizedOperations(principal, clientHost, groupId),
  };
  private readonly shareGroupApiContext: KafkaShareGroupApiContext = {
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      groupAuthorizationFailed,
      topicAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.requireGroupCoordinator(),
    requireLogManager: () => this.requireLogManager(),
    requireShareFetchManager: () => this.requireShareFetchManager(),
    requireShareStateManager: () => this.requireShareStateManager(),
    fetchResponseDataBytesLimit: () => this.fetchResponseDataBytesLimit(),
    fetchResponseReservationBytes: () => this.fetchResponseReservationBytes(),
    alterShareGroupOffsetsResponse: (apiVersion, body, principal, clientHost) =>
      this.alterShareGroupOffsetsResponse(apiVersion, body, principal, clientHost),
    deleteShareGroupOffsetsResponse: (apiVersion, body, principal, clientHost) =>
      this.deleteShareGroupOffsetsResponse(apiVersion, body, principal, clientHost),
    describeShareGroupOffsetsResponse: (apiVersion, groups, principal, clientHost) =>
      this.describeShareGroupOffsetsResponse(apiVersion, groups, principal, clientHost),
  };
  private replicaManager: KafkaReplicaManager | undefined;
  private startTask: Promise<void> | undefined;
  private controllerForwardCorrelationId = 0;
  private readonly replicaFetchOffsets = new Map<string, Map<number, bigint>>();
  private readonly replicaLogStartOffsets = new Map<string, Map<number, bigint>>();
  private readonly replicaFetchContactTimes = new Map<string, Map<number, number>>();
  private readonly replicaFetchLeaderEndOffsets = new Map<string, Map<number, bigint>>();
  private readonly replicaLastCaughtUpTimes = new Map<string, Map<number, number>>();
  private readonly partitionLeaderEpochs = new Map<string, number>();
  private readonly partitionFirstSeenAt = new Map<string, number>();
  private readonly partitionIsrUpdateTasks = new Map<string, Promise<void>>();
  private replicaIsrRefreshTimer: ReturnType<typeof setInterval> | undefined;
  private replicaIsrRefreshTask: Promise<void> | undefined;
  private readonly host: string;
  private readonly port: number;
  private readonly controllerBindHost: string;
  private readonly advertisedHost: string;
  private readonly nodeId: number;
  private readonly logDirectories: readonly string[];
  private readonly autoCreateTopics: boolean;
  private readonly defaultPartitions: number;
  private readonly defaultReplicationFactor: number;
  private readonly minInSyncReplicas: number;
  private readonly replicaLagTimeMaxMs: number;
  private readonly brokers: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  private readonly maxRequestBytes: number;
  private readonly maxUnauthenticatedRequestBytes: number;
  private readonly maxBufferedRequestBytes: number;
  private readonly maxBufferedResponseBytes: number;
  private readonly maxResponseBytes: number;
  private readonly maxBatchBytes: number;
  private readonly maxConnections: number;
  private readonly maxConnectionsPerIp: number;
  private readonly connectionsMaxIdleMs: number;
  private readonly connectionsMaxReauthMs: number;
  private readonly requestReceiveTimeoutMs: number;
  private readonly responseWriteTimeoutMs: number;
  private readonly producerIdExpirationMs: number;
  private readonly maxTransactionTimeoutMs: number;
  private readonly transaction2PcEnabled: boolean;
  private readonly logSegmentBytes: number;
  private readonly logSegmentMs: bigint;
  private readonly logRetentionMs: bigint;
  private readonly logRetentionBytes: bigint;
  private readonly logRetentionCheckIntervalMs: number;
  private readonly logAppendSyncIntervalMs: number;
  private readonly shareCoordinatorSnapshotUpdateRecordsPerSnapshot: number;
  private readonly shareCoordinatorStateTopicPruneIntervalMs: number;
  private readonly shareCoordinatorColdPartitionSnapshotIntervalMs: number;
  private readonly shareCoordinatorWriteTimeoutMs: number;
  private readonly brokerTls: KafkaTLSOptions | undefined;
  private readonly controllerTls: KafkaTLSOptions | undefined;
  private readonly saslMechanisms: readonly KafkaSaslMechanismName[];
  private readonly aclAuthorizer: KafkaAclAuthorizer | undefined;
  private readonly delegationTokenSecretKey: string | undefined;
  private readonly delegationTokenMaxLifetimeMs: number;
  private readonly delegationTokenExpiryTimeMs: number;
  private readonly delegationTokenExpiryCheckIntervalMs: number;
  private delegationTokenExpiryTimer: ReturnType<typeof setInterval> | undefined;
  private delegationTokenExpiryTask: Promise<void> | undefined;
  private closing = false;
  private closeTask: Promise<void> | undefined;
  private readonly brokerLifecycle: KafkaBrokerLifecycleManager;

  private get brokerEpochValue(): bigint | undefined { return this.brokerLifecycle.brokerEpochValue; }
  private set brokerEpochValue(value: bigint | undefined) { this.brokerLifecycle.brokerEpochValue = value; }
  private get brokerLastSuccessfulHeartbeatAt(): number { return this.brokerLifecycle.brokerLastSuccessfulHeartbeatAt; }
  private set brokerLastSuccessfulHeartbeatAt(value: number) { this.brokerLifecycle.brokerLastSuccessfulHeartbeatAt = value; }
  private get brokerHeartbeatTask(): Promise<void> | undefined { return this.brokerLifecycle.brokerHeartbeatTask; }
  private set brokerHeartbeatTask(value: Promise<void> | undefined) { this.brokerLifecycle.brokerHeartbeatTask = value; }
  private get brokerHeartbeatStopRequested(): boolean { return this.brokerLifecycle.brokerHeartbeatStopRequested; }
  private set brokerHeartbeatStopRequested(value: boolean) { this.brokerLifecycle.brokerHeartbeatStopRequested = value; }
  private get brokerHeartbeatStopWake(): (() => void) | undefined { return this.brokerLifecycle.brokerHeartbeatStopWake; }
  private set brokerHeartbeatStopWake(value: (() => void) | undefined) { this.brokerLifecycle.brokerHeartbeatStopWake = value; }
  private get brokerReadyToUnfence(): boolean { return this.brokerLifecycle.brokerReadyToUnfence; }
  private set brokerReadyToUnfence(value: boolean) { this.brokerLifecycle.brokerReadyToUnfence = value; }
  private get brokerFenced(): boolean { return this.brokerLifecycle.brokerFenced; }
  private set brokerFenced(value: boolean) { this.brokerLifecycle.brokerFenced = value; }

  constructor(private readonly options: KafkaBrokerServerOptions) {
    this.clientTelemetryManager = new KafkaClientTelemetryManager({
      ...(options.clientTelemetryMaxBytes === undefined ? {} : { maxBytes: options.clientTelemetryMaxBytes }),
      ...(options.clientTelemetryExporter === undefined ? {} : { exporter: options.clientTelemetryExporter }),
    });
    this.host = options.host ?? '0.0.0.0';
    this.port = options.port ?? defaultPort;
    this.controllerBindHost = options.controllerBindHost ?? '127.0.0.1';
    this.nodeId = options.nodeId ?? 1;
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
    const resolvedLogDirectories = configuredLogDirectories.map((directory) => resolve(directory));
    if (new Set(resolvedLogDirectories).size !== resolvedLogDirectories.length) {
      throw new KafkaProtocolError('Kafka log directories must not repeat a path');
    }
    this.logDirectories = resolvedLogDirectories;
    const localBroker = options.brokers?.find((broker) => broker.nodeId === this.nodeId);
    this.advertisedHost = options.advertisedHost ?? localBroker?.host ??
      (this.host === '0.0.0.0' || this.host === '::' ? '127.0.0.1' : this.host);
    this.brokers = (options.brokers ?? [{ nodeId: this.nodeId, host: this.advertisedHost, port: this.port }])
      .map((broker) => ({ ...broker }));
    this.autoCreateTopics = options.autoCreateTopics ?? true;
    this.defaultPartitions = options.defaultPartitions ?? 1;
    this.defaultReplicationFactor = options.defaultReplicationFactor ?? 1;
    this.minInSyncReplicas = options.minInSyncReplicas ?? 1;
    this.replicaLagTimeMaxMs = options.replicaLagTimeMaxMs ?? defaultReplicaLagTimeMaxMs;
    this.maxRequestBytes = options.maxRequestBytes ?? defaultMaxRequestBytes;
    this.maxUnauthenticatedRequestBytes = options.maxUnauthenticatedRequestBytes ??
      Math.min(defaultMaxUnauthenticatedRequestBytes, this.maxRequestBytes);
    this.maxBufferedRequestBytes = options.maxBufferedRequestBytes ?? defaultMaxBufferedRequestBytes;
    this.maxBufferedResponseBytes = options.maxBufferedResponseBytes ?? defaultMaxBufferedResponseBytes;
    this.maxResponseBytes = options.maxResponseBytes ?? defaultMaxResponseBytes;
    this.maxBatchBytes = options.maxBatchBytes ?? defaultMaxRequestBytes;
    this.maxConnections = options.maxConnections ?? defaultMaxConnections;
    this.maxConnectionsPerIp = options.maxConnectionsPerIp ?? defaultMaxConnectionsPerIp;
    this.connectionsMaxIdleMs = options.connectionsMaxIdleMs ?? defaultConnectionsMaxIdleMs;
    this.connectionsMaxReauthMs = options.connectionsMaxReauthMs ?? 0;
    this.requestReceiveTimeoutMs = options.requestReceiveTimeoutMs ?? defaultRequestReceiveTimeoutMs;
    this.responseWriteTimeoutMs = options.responseWriteTimeoutMs ?? defaultResponseWriteTimeoutMs;
    this.producerIdExpirationMs = options.producerIdExpirationMs ?? 86_400_000;
    this.maxTransactionTimeoutMs = options.maxTransactionTimeoutMs ?? 900_000;
    this.transaction2PcEnabled = options.transaction2PcEnabled ?? false;
    this.logSegmentBytes = options.logSegmentBytes ?? 1024 * 1024 * 1024;
    this.logSegmentMs = options.logSegmentMs ?? 604_800_000n;
    this.logRetentionMs = options.logRetentionMs ?? 604_800_000n;
    this.logRetentionBytes = options.logRetentionBytes ?? -1n;
    this.logRetentionCheckIntervalMs = options.logRetentionCheckIntervalMs ?? 300_000;
    this.logAppendSyncIntervalMs = options.logAppendSyncIntervalMs ?? 1;
    this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot = options.shareCoordinatorSnapshotUpdateRecordsPerSnapshot ??
      defaultShareStateSnapshotUpdateRecordsPerSnapshot;
    this.shareCoordinatorStateTopicPruneIntervalMs = options.shareCoordinatorStateTopicPruneIntervalMs ??
      defaultShareStateTopicPruneIntervalMs;
    this.shareCoordinatorColdPartitionSnapshotIntervalMs = options.shareCoordinatorColdPartitionSnapshotIntervalMs ??
      defaultShareStateColdPartitionSnapshotIntervalMs;
    this.shareCoordinatorWriteTimeoutMs = options.shareCoordinatorWriteTimeoutMs ?? defaultShareStateWriteTimeoutMs;
    validateServerTlsOptions('Kafka broker', options.tls);
    validateServerTlsOptions('Kafka controller', options.controllerTls);
    this.brokerTls = clientTlsOptions(options.tls);
    this.controllerTls = clientTlsOptions(options.controllerTls ?? options.tls);
    this.saslMechanisms = [...(options.saslMechanisms ?? [])];
    this.brokerLifecycle = new KafkaBrokerLifecycleManager({
      nodeId: () => this.nodeId,
      address: () => this.address,
      brokers: () => this.brokers,
      securityProtocol: () => {
        const secure = this.brokerTls !== undefined;
        return this.saslMechanisms.length > 0 ? (secure ? 3 : 2) : (secure ? 1 : 0);
      },
      controllerTls: () => this.controllerTls,
      isClosing: () => this.closing,
      getControllerEndpoints: (controller, logManager) => this.brokerLifecycleEndpoints(controller, logManager),
      sendHeartbeat: (logManager, controller, wantFence, wantShutDown) =>
        this.sendBrokerHeartbeat(logManager, controller, wantFence, wantShutDown),
      onFenced: (fenced, previous) => {
        if (fenced && !previous) {
          for (const socket of this.brokerSockets) {
            socket.destroy();
          }
        }
      },
    });
    if (options.tlsClientPrincipalMapper !== undefined && typeof options.tlsClientPrincipalMapper !== 'function') {
      throw new KafkaProtocolError('Kafka TLS client principal mapper must be a function');
    }
    if (options.controllerTlsClientPrincipalMapper !== undefined &&
      typeof options.controllerTlsClientPrincipalMapper !== 'function') {
      throw new KafkaProtocolError('Kafka controller TLS client principal mapper must be a function');
    }
    this.delegationTokenSecretKey = options.delegationTokenSecretKey || undefined;
    this.delegationTokenMaxLifetimeMs = options.delegationTokenMaxLifetimeMs ?? defaultDelegationTokenMaxLifetimeMs;
    this.delegationTokenExpiryTimeMs = options.delegationTokenExpiryTimeMs ?? defaultDelegationTokenExpiryTimeMs;
    this.delegationTokenExpiryCheckIntervalMs = options.delegationTokenExpiryCheckIntervalMs ??
      defaultDelegationTokenExpiryCheckIntervalMs;
    this.aclAuthorizer = options.aclAuthorizer === undefined
      ? undefined
      : new KafkaAclAuthorizer(options.aclAuthorizer);
    if (typeof options.logDirectory !== 'string' || options.logDirectory.length === 0) {
      throw new KafkaProtocolError('Kafka log directory must not be empty');
    }
    if (this.host.length === 0 || this.advertisedHost.length === 0 || this.controllerBindHost.length === 0) {
      throw new KafkaProtocolError('Kafka listener host names must not be empty');
    }
    if (!Number.isSafeInteger(this.port) || this.port < 0 || this.port > 65535) {
      throw new KafkaProtocolError('Kafka broker port must be between 0 and 65535');
    }
    if (!Number.isSafeInteger(this.nodeId) || this.nodeId < 0 || this.nodeId > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker node ID must be a non-negative INT32');
    }
    if (!Number.isSafeInteger(this.defaultPartitions) || this.defaultPartitions < 1 ||
      this.defaultPartitions > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka default partition count must be a positive INT32');
    }
    if (!Number.isSafeInteger(this.minInSyncReplicas) || this.minInSyncReplicas < 1 ||
      this.minInSyncReplicas > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka minimum in-sync replica count must be a positive INT32');
    }
    if (this.brokers.length === 0 || new Set(this.brokers.map(({ nodeId }) => nodeId)).size !== this.brokers.length ||
      !this.brokers.some(({ nodeId }) => nodeId === this.nodeId)) {
      throw new KafkaProtocolError('Kafka broker membership must contain unique IDs and include this node');
    }
    for (const broker of this.brokers) {
      if (!Number.isSafeInteger(broker.nodeId) || broker.nodeId < 0 || broker.nodeId > 0x7fff_ffff ||
        typeof broker.host !== 'string' || broker.host.length === 0 ||
        !Number.isSafeInteger(broker.port) || broker.port < (broker.nodeId === this.nodeId ? 0 : 1) ||
        broker.port > 65535 ||
        (broker.rack !== undefined && broker.rack !== null && typeof broker.rack !== 'string')) {
        throw new KafkaProtocolError('Kafka broker membership contains an invalid node address');
      }
    }
    if (new Set(this.brokers.map((broker) => `${broker.host}\u0000${broker.port}`)).size !== this.brokers.length) {
      throw new KafkaProtocolError('Kafka broker membership repeats a listener address');
    }
    if (!Number.isSafeInteger(this.defaultReplicationFactor) || this.defaultReplicationFactor < 1 ||
      this.defaultReplicationFactor > this.brokers.length) {
      throw new KafkaProtocolError('Kafka default replication factor must fit the configured broker set');
    }
    if (!Number.isSafeInteger(this.replicaLagTimeMaxMs) || this.replicaLagTimeMaxMs < 1) {
      throw new KafkaProtocolError('Kafka replica lag time max must be a positive safe integer');
    }
    if (!Number.isSafeInteger(this.maxTransactionTimeoutMs) || this.maxTransactionTimeoutMs < 1 ||
      this.maxTransactionTimeoutMs > 0x7fff_ffff || typeof this.transaction2PcEnabled !== 'boolean') {
      throw new KafkaProtocolError('Kafka transaction coordinator options contain invalid values');
    }
    if ((this.delegationTokenSecretKey !== undefined && typeof this.delegationTokenSecretKey !== 'string') ||
      !Number.isSafeInteger(this.delegationTokenMaxLifetimeMs) || this.delegationTokenMaxLifetimeMs < 1 ||
      !Number.isSafeInteger(this.delegationTokenExpiryTimeMs) || this.delegationTokenExpiryTimeMs < 1 ||
      !Number.isSafeInteger(this.delegationTokenExpiryCheckIntervalMs) ||
      this.delegationTokenExpiryCheckIntervalMs < 1 || this.delegationTokenExpiryCheckIntervalMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka delegation token settings contain invalid values');
    }
    if (new Set(this.saslMechanisms).size !== this.saslMechanisms.length ||
      this.saslMechanisms.some((mechanism) => mechanism !== 'SCRAM-SHA-256' &&
        mechanism !== 'SCRAM-SHA-512' && mechanism !== 'PLAIN' && mechanism !== 'OAUTHBEARER')) {
      throw new KafkaProtocolError(
        'Kafka SASL mechanisms must be unique SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, or OAUTHBEARER values',
      );
    }
    if (options.plainSaslAuthenticator !== undefined && typeof options.plainSaslAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka PLAIN SASL authenticator must be a function');
    }
    if (options.oauthBearerAuthenticator !== undefined && typeof options.oauthBearerAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka OAUTHBEARER authenticator must be a function');
    }
    if (this.saslMechanisms.includes('PLAIN')) {
      if (options.plainSaslAuthenticator === undefined) {
        throw new KafkaProtocolError('Kafka PLAIN SASL requires a plainSaslAuthenticator callback');
      }
      if (options.tls === undefined) {
        throw new KafkaProtocolError('Kafka PLAIN SASL requires broker TLS');
      }
    }
    if (this.saslMechanisms.includes('OAUTHBEARER')) {
      if (options.oauthBearerAuthenticator === undefined) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER requires an oauthBearerAuthenticator callback');
      }
      if (options.tls === undefined) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER requires broker TLS');
      }
    }
    if (options.tlsClientPrincipalMapper !== undefined) {
      if (options.tls === undefined || options.tls.requestCert !== true || options.tls.rejectUnauthorized === false) {
        throw new KafkaProtocolError(
          'Kafka TLS client principal mapping requires broker TLS with verified client certificates',
        );
      }
      if (this.saslMechanisms.length > 0) {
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
    const authenticatedBrokerIdentityEnabled = this.saslMechanisms.length > 0 ||
      options.tlsClientPrincipalMapper !== undefined;
    const controllerMutualTlsRequired = !isLoopbackBindHost(this.controllerBindHost) ||
      authenticatedBrokerIdentityEnabled;
    if (controllerMutualTlsRequired &&
      (controllerTlsOptions === undefined || controllerTlsOptions.requestCert !== true ||
        controllerTlsOptions.rejectUnauthorized === false || controllerTlsOptions.ca === undefined)) {
      throw new KafkaProtocolError(
        'Kafka controller listeners require mutual TLS with a trusted CA for remote access or authenticated broker configurations',
      );
    }
    if (options.interBrokerSasl !== undefined) {
      const mechanism = options.interBrokerSasl.mechanism === 'scram-sha-256'
        ? 'SCRAM-SHA-256'
        : options.interBrokerSasl.mechanism === 'scram-sha-512'
          ? 'SCRAM-SHA-512'
          : options.interBrokerSasl.mechanism === 'plain'
            ? 'PLAIN'
            : options.interBrokerSasl.mechanism === 'oauthbearer'
              ? 'OAUTHBEARER'
              : undefined;
      if (!mechanism || !this.saslMechanisms.includes(mechanism)) {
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
    if (this.saslMechanisms.length > 0 && this.brokers.length > 1 && options.interBrokerSasl === undefined) {
      throw new KafkaProtocolError('Kafka inter-broker SASL credentials are required when securing multiple brokers');
    }
    if (!Number.isSafeInteger(this.maxRequestBytes) || this.maxRequestBytes < 1 ||
      this.maxRequestBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka request size limit must be a positive INT32');
    }
    if (!Number.isSafeInteger(this.maxUnauthenticatedRequestBytes) || this.maxUnauthenticatedRequestBytes < 1 ||
      this.maxUnauthenticatedRequestBytes > this.maxRequestBytes) {
      throw new KafkaProtocolError(
        'Kafka unauthenticated request size limit must be a positive INT32 no greater than the request size limit',
      );
    }
    if (!Number.isSafeInteger(this.maxBufferedRequestBytes) || this.maxBufferedRequestBytes < 1 ||
      this.maxBufferedRequestBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka aggregate buffered request limit must be a positive INT32');
    }
    if (!Number.isSafeInteger(this.maxBufferedResponseBytes) || this.maxBufferedResponseBytes < 1 ||
      this.maxBufferedResponseBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka aggregate buffered response limit must be a positive INT32');
    }
    if (!Number.isSafeInteger(this.maxResponseBytes) || this.maxResponseBytes < 1 ||
      this.maxResponseBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka response size limit must be a positive INT32');
    }
    if (this.maxBufferedResponseBytes < Math.min(this.maxResponseBytes, defaultEncodedResponseBytes) * 2) {
      throw new KafkaProtocolError('Kafka aggregate buffered response limit must fit one maximum response');
    }
    if (!Number.isSafeInteger(this.maxBatchBytes) || this.maxBatchBytes < 61 ||
      this.maxBatchBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka record batch size limit must be between 61 and INT32_MAX');
    }
    if (!Number.isSafeInteger(this.maxConnections) || this.maxConnections < 0 ||
      this.maxConnections > 0x7fff_ffff || !Number.isSafeInteger(this.maxConnectionsPerIp) ||
      this.maxConnectionsPerIp < 0 || this.maxConnectionsPerIp > 0x7fff_ffff ||
      !Number.isSafeInteger(this.connectionsMaxIdleMs) || this.connectionsMaxIdleMs < 0 ||
      this.connectionsMaxIdleMs > 0x7fff_ffff || !Number.isSafeInteger(this.requestReceiveTimeoutMs) ||
      this.requestReceiveTimeoutMs < 0 || this.requestReceiveTimeoutMs > 0x7fff_ffff ||
      !Number.isSafeInteger(this.responseWriteTimeoutMs) || this.responseWriteTimeoutMs < 0 ||
      this.responseWriteTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka connection limits must be non-negative INT32 values');
    }
    if (!Number.isSafeInteger(this.connectionsMaxReauthMs) || this.connectionsMaxReauthMs < 0) {
      throw new KafkaProtocolError('Kafka SASL re-authentication lifetime must be a non-negative safe integer');
    }
    if (!Number.isSafeInteger(this.producerIdExpirationMs) || this.producerIdExpirationMs < 1 ||
      this.producerIdExpirationMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka producer ID expiration must be a positive INT32');
    }
    if (!Number.isSafeInteger(this.logSegmentBytes) || this.logSegmentBytes < 1 ||
      this.logSegmentBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka log segment size must be a positive INT32');
    }
    if (this.logSegmentMs < 1n || this.logSegmentMs > 0x7fff_ffff_ffff_ffffn ||
      this.logRetentionMs < -1n || this.logRetentionMs > 0x7fff_ffff_ffff_ffffn ||
      this.logRetentionBytes < -1n || this.logRetentionBytes > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(this.logRetentionCheckIntervalMs) || this.logRetentionCheckIntervalMs < 1 ||
      this.logRetentionCheckIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(this.logAppendSyncIntervalMs) || this.logAppendSyncIntervalMs < 0 ||
      this.logAppendSyncIntervalMs > 1000) {
      throw new KafkaProtocolError('Kafka log segment and retention settings are invalid');
    }
    if (!Number.isSafeInteger(this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot) ||
      this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot < 0 ||
      this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot > 500 ||
      !Number.isSafeInteger(this.shareCoordinatorStateTopicPruneIntervalMs) ||
      this.shareCoordinatorStateTopicPruneIntervalMs < 1 ||
      this.shareCoordinatorStateTopicPruneIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(this.shareCoordinatorColdPartitionSnapshotIntervalMs) ||
      this.shareCoordinatorColdPartitionSnapshotIntervalMs < 1 ||
      this.shareCoordinatorColdPartitionSnapshotIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(this.shareCoordinatorWriteTimeoutMs) ||
      this.shareCoordinatorWriteTimeoutMs < 1 || this.shareCoordinatorWriteTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka share-state snapshot, prune, and write limits are invalid');
    }
    this.topicAdminResponseHandler = new KafkaTopicAdminResponseHandler({
      clusterResourceName,
      defaultPartitions: () => this.defaultPartitions,
      defaultReplicationFactor: () => this.defaultReplicationFactor,
      brokers: () => this.brokers,
      nodeId: () => this.nodeId,
      isValidTopicName,
      isInternalTopic: (name) => internalTopicNames.has(name),
      clientQuotaManager: this.clientQuotaManager,
      requireLogManager: () => this.requireLogManager(),
      requireController: () => this.requireController(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      logStartOffsetLowWatermark: (topic, partition, metadata, partitionLog, logManager) =>
        this.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager),
      waitForLogStartOffset: (topic, partition, offset, metadata, partitionLog, logManager, deadline, signal) =>
        this.waitForLogStartOffset(topic, partition, offset, metadata, partitionLog, logManager, deadline, signal),
    });
    this.connectionManager = new KafkaBrokerConnectionManager({
      maxRequestBytes: this.maxRequestBytes,
      maxUnauthenticatedRequestBytes: this.maxUnauthenticatedRequestBytes,
      maxBufferedRequestBytes: this.maxBufferedRequestBytes,
      maxBufferedResponseBytes: this.maxBufferedResponseBytes,
      maxResponseBytes: this.maxResponseBytes,
      maxConnections: this.maxConnections,
      maxConnectionsPerIp: this.maxConnectionsPerIp,
      connectionsMaxIdleMs: this.connectionsMaxIdleMs,
      requestReceiveTimeoutMs: this.requestReceiveTimeoutMs,
      responseWriteTimeoutMs: this.responseWriteTimeoutMs,
      saslMechanisms: this.saslMechanisms,
      clientQuotaManager: this.clientQuotaManager,
      clientTelemetryManager: this.clientTelemetryManager,
      ...(options.onRequest === undefined ? {} : { onRequest: options.onRequest }),
      canAcceptConnection: (listener) => Boolean(
        this.controller && this.logManager &&
        (listener === 'controller' || (this.groupCoordinator && !this.brokerFenced)),
      ),
      isClosing: () => this.closing,
      applyTlsClientPrincipal: (socket, saslSession, listener) =>
        this.applyTlsClientPrincipal(socket, saslSession, listener),
      getShareFetchManager: () => this.shareFetchManager,
      dispatch: (request, signal, listener, clientHost, connectionId, saslSession, quotaContext) =>
        this.dispatch(request, signal, listener, clientHost, connectionId, saslSession, quotaContext),
      acceptWithQuota: (socket, listener) => this.acceptWithQuota(socket, listener),
    });
    this.securityApiHandler = new KafkaSecurityApiHandler({
      plainSaslAuthenticator: options.plainSaslAuthenticator,
      oauthBearerAuthenticator: options.oauthBearerAuthenticator,
      connectionsMaxReauthMs: this.connectionsMaxReauthMs,
      delegationTokenSecretKey: () => this.delegationTokenSecretKey,
      delegationTokenMaxLifetimeMs: this.delegationTokenMaxLifetimeMs,
      delegationTokenExpiryTimeMs: this.delegationTokenExpiryTimeMs,
      requireLogManager: () => this.requireLogManager(),
      requireController: () => this.requireController(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      forwardControllerRequest: (apiKey, apiVersion, body, endpoint, forwardContext) =>
        this.forwardControllerRequest(apiKey, apiVersion, body, endpoint, forwardContext),
      forwardScramAlterRequest: (body, broker) => this.forwardScramAlterRequest(body, broker),
      brokerAddresses: () => this.brokerAddresses(),
      dispatch: (request, signal, listener, clientHost, connectionId, saslSession, quotaContext) =>
        this.dispatch(request, signal, listener, clientHost, connectionId, saslSession, quotaContext),
    });
  }

  get address(): KafkaBrokerServerAddress | undefined {
    const address = this.server?.address();
    if (!address || typeof address === 'string') {
      return undefined;
    }
    return { host: this.advertisedHost, port: address.port };
  }

  get controllerAddress(): KafkaBrokerServerAddress | undefined {
    const address = this.controllerServer?.address();
    const endpoint = this.logManager?.storageIdentity.controllerEndpoint;
    if (!address || typeof address === 'string' || !endpoint) {
      return undefined;
    }
    return { host: endpoint.host, port: address.port };
  }

  start(): Promise<KafkaBrokerServerAddress> {
    if (this.server || this.startTask || this.closing) {
      return Promise.reject(new KafkaProtocolError('Kafka broker server is already started or starting'));
    }
    const operation = this.startServer();
    const startTask = operation.then(() => undefined, () => undefined);
    this.startTask = startTask;
    void startTask.then(() => {
      if (this.startTask === startTask) {
        this.startTask = undefined;
      }
    });
    return operation;
  }

  private async startServer(): Promise<KafkaBrokerServerAddress> {
    const startupStartedAt = Date.now();
    if (this.closing) {
      throw new KafkaProtocolError('Kafka broker server is already started');
    }
    const controllerTlsOptions = this.options.controllerTls ?? this.options.tls;
    if (controllerTlsOptions?.requestCert !== true || controllerTlsOptions.rejectUnauthorized === false ||
      controllerTlsOptions.ca === undefined) {
      throw new KafkaProtocolError(
        'Kafka controller listeners require mutual TLS with a trusted CA on every bind address',
      );
    }
    this.brokerLifecycle.reset();
    const logManagerStartedAt = Date.now();
    brokerStartupDebug('opening log manager for broker %d', this.nodeId);
    let logManager: KafkaLogManager;
    try {
      logManager = await KafkaLogManager.open({
        logDirectory: this.options.logDirectory,
        logDirectories: this.logDirectories.slice(1),
        nodeId: this.nodeId,
        maxBatchBytes: this.maxBatchBytes,
        producerIdExpirationMs: this.producerIdExpirationMs,
        logSegmentBytes: this.logSegmentBytes,
        logSegmentMs: this.logSegmentMs,
        logRetentionMs: this.logRetentionMs,
        logRetentionBytes: this.logRetentionBytes,
        minInSyncReplicas: this.minInSyncReplicas,
        logRetentionCheckIntervalMs: this.logRetentionCheckIntervalMs,
        logAppendSyncIntervalMs: this.logAppendSyncIntervalMs,
        ...(this.options.metadataSnapshotMaxRecordBytesBetweenSnapshots === undefined ? {} : {
          metadataSnapshotMaxRecordBytesBetweenSnapshots:
            this.options.metadataSnapshotMaxRecordBytesBetweenSnapshots,
        }),
        ...(this.options.metadataSnapshotMaxIntervalMs === undefined ? {} : {
          metadataSnapshotMaxIntervalMs: this.options.metadataSnapshotMaxIntervalMs,
        }),
        ...(this.options.onLog === undefined ? {} : { onLog: this.options.onLog }),
        brokerIds: this.brokers.map(({ nodeId }) => nodeId),
        defaultReplicationFactor: this.defaultReplicationFactor,
        defaultPartitions: this.defaultPartitions,
      });
    } catch (cause) {
      brokerStartupDebug('log manager open failed after %d ms: %O', Date.now() - logManagerStartedAt, cause);
      throw cause;
    }
    brokerStartupDebug('log manager opened in %d ms', Date.now() - logManagerStartedAt);
    let producerIdManager: KafkaProducerIdManager | undefined;
    const brokerServerTls = this.options.tlsClientPrincipalMapper === undefined
      ? this.options.tls
      : { ...this.options.tls!, rejectUnauthorized: true };
    const server = brokerServerTls
      ? createTlsServer(brokerServerTls, (socket) => this.accept(socket, 'broker'))
      : createServer((socket) => this.accept(socket, 'broker'));
    const controllerTls = this.options.controllerTls ?? this.options.tls;
    const controllerServerTls = controllerTls?.requestCert === true
      ? { ...controllerTls, rejectUnauthorized: controllerTls.rejectUnauthorized ?? true }
      : controllerTls;
    const controllerServer = controllerServerTls
      ? createTlsServer(controllerServerTls, (socket) => this.accept(socket, 'controller'))
      : createServer((socket) => this.accept(socket, 'controller'));
    this.logManager = logManager;
    this.server = server;
    this.controllerServer = controllerServer;
    let controller: KafkaRaftController | undefined;
    let groupCoordinator: KafkaGroupCoordinator | undefined;
    let transactionManager: KafkaTransactionManager | undefined;
    let shareStateManager: KafkaShareStateManager | undefined;
    let replicaManager: KafkaReplicaManager | undefined;
    try {
      const listenersStartedAt = Date.now();
      await listen(server, this.port, this.host);
      await listen(controllerServer, logManager.storageIdentity.controllerEndpoint.port, this.controllerBindHost);
      brokerStartupDebug('listeners opened in %d ms', Date.now() - listenersStartedAt);
      const controllerStartedAt = Date.now();
      controller = await KafkaRaftController.open({
        logDirectory: this.options.logDirectory,
        identity: logManager.storageIdentity,
        ...(this.controllerTls === undefined ? {} : { tls: this.controllerTls }),
      });
      await controller.start(logManager);
      brokerStartupDebug('controller started in %d ms', Date.now() - controllerStartedAt);
      this.controller = controller;
      const registrationStartedAt = Date.now();
      brokerStartupDebug('registering broker %d with the controller', this.nodeId);
      const registration = await this.registerBrokerWithController(logManager, controller);
      this.brokerEpochValue = registration.brokerEpoch;
      brokerStartupDebug('broker %d registered in %d ms', this.nodeId, Date.now() - registrationStartedAt);
      this.startBrokerHeartbeats(logManager, controller);
      const producerIdManagerStartedAt = Date.now();
      brokerStartupDebug('opening producer ID manager for broker %d', this.nodeId);
      producerIdManager = KafkaProducerIdManager.open(() => this.allocateProducerIdRange());
      this.producerIdManager = producerIdManager;
      brokerStartupDebug('producer ID manager opened in %d ms', Date.now() - producerIdManagerStartedAt);
      const transactionManagerStartedAt = Date.now();
      brokerStartupDebug('opening transaction manager for broker %d', this.nodeId);
      transactionManager = await KafkaTransactionManager.open(
        this.options.logDirectory,
        logManager,
        producerIdManager,
        controller.isLeader,
        {
          brokerId: this.nodeId,
          maxTransactionTimeoutMs: this.maxTransactionTimeoutMs,
          transaction2PcEnabled: this.transaction2PcEnabled,
          writeTransactionMarkers: (request) => this.writeTransactionMarkers(logManager, request),
        },
      );
      this.transactionManager = transactionManager;
      brokerStartupDebug('transaction manager opened in %d ms', Date.now() - transactionManagerStartedAt);
      const shareStateManagerStartedAt = Date.now();
      brokerStartupDebug('opening share state manager for broker %d', this.nodeId);
      shareStateManager = await KafkaShareStateManager.open(logManager, this.nodeId, controller.isLeader, {
        snapshotUpdateRecordsPerSnapshot: this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot,
        stateTopicPruneIntervalMs: this.shareCoordinatorStateTopicPruneIntervalMs,
        coldPartitionSnapshotIntervalMs: this.shareCoordinatorColdPartitionSnapshotIntervalMs,
        writeTimeoutMs: this.shareCoordinatorWriteTimeoutMs,
      });
      this.shareStateManager = shareStateManager;
      brokerStartupDebug('share state manager opened in %d ms', Date.now() - shareStateManagerStartedAt);
      const address = this.address;
      if (!address) {
        throw new KafkaProtocolError('Kafka broker failed to acquire a listening address');
      }
      const groupCoordinatorStartedAt = Date.now();
      brokerStartupDebug('opening group coordinator for broker %d', this.nodeId);
      groupCoordinator = await KafkaGroupCoordinator.open(logManager, {
        nodeId: this.nodeId,
        host: address.host,
        port: address.port,
      }, controller.isLeader, {
        ...(this.options.groupConsumerHeartbeatIntervalMs === undefined ? {} : {
          consumerHeartbeatIntervalMs: this.options.groupConsumerHeartbeatIntervalMs,
        }),
        ...(this.options.groupConsumerSessionTimeoutMs === undefined ? {} : {
          consumerSessionTimeoutMs: this.options.groupConsumerSessionTimeoutMs,
        }),
        ...(this.options.groupConsumerAssignors === undefined ? {} : {
          consumerAssignors: this.options.groupConsumerAssignors,
        }),
        ...(this.options.groupConsumerMaxSize === undefined ? {} : {
          consumerMaxGroupSize: this.options.groupConsumerMaxSize,
        }),
        ...(this.options.groupShareHeartbeatIntervalMs === undefined ? {} : {
          shareGroupHeartbeatIntervalMs: this.options.groupShareHeartbeatIntervalMs,
        }),
        ...(this.options.groupShareSessionTimeoutMs === undefined ? {} : {
          shareGroupSessionTimeoutMs: this.options.groupShareSessionTimeoutMs,
        }),
        ...(this.options.groupShareMaxSize === undefined ? {} : {
          shareGroupMaxSize: this.options.groupShareMaxSize,
        }),
        ...(this.options.groupStreamsHeartbeatIntervalMs === undefined ? {} : {
          streamsGroupHeartbeatIntervalMs: this.options.groupStreamsHeartbeatIntervalMs,
        }),
        ...(this.options.groupStreamsSessionTimeoutMs === undefined ? {} : {
          streamsGroupSessionTimeoutMs: this.options.groupStreamsSessionTimeoutMs,
        }),
        ...(this.options.groupStreamsMaxSize === undefined ? {} : {
          streamsGroupMaxSize: this.options.groupStreamsMaxSize,
        }),
        ...(this.options.groupStreamsInternalTopicCreationTimeoutMs === undefined ? {} : {
          streamsGroupInternalTopicCreationTimeoutMs: this.options.groupStreamsInternalTopicCreationTimeoutMs,
        }),
        streamsGroupDefaultReplicationFactor: this.options.defaultReplicationFactor ?? 1,
        ...(this.options.streamsGroupTopologyDescriptionPlugin === undefined ? {} : {
          streamsGroupTopologyDescriptionPlugin: this.options.streamsGroupTopologyDescriptionPlugin,
        }),
        initializeShareGroupState: (groupId, partitions) =>
          this.createShareStateClient().initializeStates(groupId, partitions),
        alterShareGroupOffsetsState: (groupId, partitions) =>
          this.createShareStateClient().alterStates(groupId, partitions),
        deleteShareGroupOffsetsState: (groupId, partitions) =>
          this.createShareStateClient().deleteStates(groupId, partitions),
      } satisfies KafkaGroupCoordinatorOptions);
      this.groupCoordinator = groupCoordinator;
      brokerStartupDebug('group coordinator opened in %d ms', Date.now() - groupCoordinatorStartedAt);
      this.shareFetchManager = new KafkaShareFetchManager(
        this.nodeId,
        logManager,
        () => this.createShareStateClient(),
        () => this.brokerAddresses(),
      );
      replicaManager = new KafkaReplicaManager({
        nodeId: this.nodeId,
        brokers: this.brokerAddresses(),
        logManager,
        maxBatchBytes: this.maxBatchBytes,
        ...(this.options.onLog === undefined ? {} : { onLog: this.options.onLog }),
        ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
        ...(this.options.interBrokerSasl === undefined ? {} : { sasl: this.options.interBrokerSasl }),
      });
      this.replicaManager = replicaManager;
      const replicaManagerStartedAt = Date.now();
      brokerStartupDebug('starting replica manager for broker %d', this.nodeId);
      replicaManager.start();
      brokerStartupDebug('replica manager started in %d ms', Date.now() - replicaManagerStartedAt);
      const heartbeatStopStartedAt = Date.now();
      brokerStartupDebug('stopping broker heartbeats before activating broker %d', this.nodeId);
      await this.stopBrokerHeartbeats();
      brokerStartupDebug('broker heartbeats stopped in %d ms', Date.now() - heartbeatStopStartedAt);
      const unfenceStartedAt = Date.now();
      brokerStartupDebug('waiting for broker %d to become active', this.nodeId);
      await this.waitForBrokerUnfenced(logManager, controller);
      brokerStartupDebug('broker %d became active in %d ms', this.nodeId, Date.now() - unfenceStartedAt);
      this.startBrokerHeartbeats(logManager, controller);
      this.startReplicaIsrRefresh(logManager);
      this.startDelegationTokenExpirySweep(logManager, controller);
      brokerStartupDebug('broker %d startup completed in %d ms', this.nodeId, Date.now() - startupStartedAt);
      return address;
    } catch (cause) {
      brokerStartupDebug('broker %d startup failed after %d ms: %O', this.nodeId, Date.now() - startupStartedAt, cause);
      await this.stopReplicaIsrRefresh();
      await this.stopDelegationTokenExpirySweep();
      await this.stopBrokerLifecycle().catch(() => undefined);
      this.server = undefined;
      this.controllerServer = undefined;
      this.controller = undefined;
      this.groupCoordinator = undefined;
      this.shareStateManager = undefined;
      this.shareFetchManager = undefined;
      this.replicaManager = undefined;
      this.producerIdManager = undefined;
      this.transactionManager = undefined;
      this.logManager = undefined;
      await Promise.all([closeListeningServer(server), closeListeningServer(controllerServer)]);
      try {
        await groupCoordinator?.close();
      } finally {
        try {
          await shareStateManager?.close();
        } finally {
          try {
            await replicaManager?.close();
          } finally {
            try {
              await transactionManager?.close();
            } finally {
              try {
                              await producerIdManager?.close();
              } finally {
                try {
                  await controller?.close();
                } finally {
                  await logManager.close();
                }
              }
            }
          }
        }
      }
      throw cause;
    }
  }

  close(): Promise<void> {
    if (this.closeTask) {
      return this.closeTask;
    }
    this.closing = true;
    const closeTask = this.closeServer();
    this.closeTask = closeTask;
    return closeTask;
  }

  private async closeServer(): Promise<void> {
    const startTask = this.startTask;
    if (startTask) {
      await startTask;
    }
    await this.stopReplicaIsrRefresh();
    await this.stopDelegationTokenExpirySweep();
    await this.stopBrokerLifecycle();
    const server = this.server;
    const controllerServer = this.controllerServer;
    const replicaManager = this.replicaManager;
    this.replicaManager = undefined;
    await replicaManager?.close();
    this.server = undefined;
    this.controllerServer = undefined;
    this.connectionManager.closeConnections();
    try {
      await Promise.all([closeListeningServer(server), closeListeningServer(controllerServer)]);
    } finally {
      try {
        await Promise.all([...this.requestTasks]);
      } finally {
        const logManager = this.logManager;
        const producerIdManager = this.producerIdManager;
        const transactionManager = this.transactionManager;
        const shareStateManager = this.shareStateManager;
        const shareFetchManager = this.shareFetchManager;
        const controller = this.controller;
        const groupCoordinator = this.groupCoordinator;
        this.controller = undefined;
        this.groupCoordinator = undefined;
        this.shareStateManager = undefined;
        this.shareFetchManager = undefined;
        this.producerIdManager = undefined;
        this.transactionManager = undefined;
        this.logManager = undefined;
        try {
          await groupCoordinator?.close();
        } finally {
          try {
            await shareFetchManager?.close();
          } finally {
            try {
              await shareStateManager?.close();
            } finally {
              try {
                await transactionManager?.close();
              } finally {
                try {
                  await producerIdManager?.close();
                } finally {
                  try {
                    await controller?.close();
                  } finally {
                    try {
                      await logManager?.close();
                    } finally {
                      this.closing = false;
                      this.closeTask = undefined;
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  private accept(socket: Socket, listener: 'broker' | 'controller'): void {
    this.connectionManager.accept(socket, listener);
  }

  private acceptWithQuota(socket: Socket, listener: 'broker' | 'controller'): Promise<void> {
    return this.connectionManager.acceptWithQuota(socket, listener);
  }

  private get requestTasks(): Set<Promise<void>> {
    return this.connectionManager.requestTasks;
  }

  private get brokerSockets(): Set<Socket> {
    return this.connectionManager.brokerSockets;
  }

  private writeResponse(socket: Socket, frame: Uint8Array): Promise<void> {
    return this.connectionManager.writeResponse(socket, frame);
  }

  private async applyTlsClientPrincipal(
    socket: Socket,
    saslSession: KafkaSaslSession,
    listener: KafkaBrokerListener,
  ): Promise<boolean> {
    const isController = listener === 'controller';
    const controllerTlsOptions = this.options.controllerTls ?? this.options.tls;
    const mapper = isController
      ? this.options.controllerTlsClientPrincipalMapper
      : this.options.tlsClientPrincipalMapper;
    if (mapper === undefined && (!isController || controllerTlsOptions?.requestCert !== true)) {
      return true;
    }
    if (!(socket instanceof TLSSocket) || !socket.authorized) {
      return false;
    }
    const certificate = socket.getPeerCertificate();
    if (Object.keys(certificate).length === 0) {
      return false;
    }
    const commonName = certificate.subject?.CN;
    const principal = mapper === undefined
      ? typeof commonName === 'string' && commonName.length > 0 ? `User:${commonName}` : undefined
      : await mapper(certificate, socket.remoteAddress ?? '');
    if (typeof principal !== 'string' || principal.length === 0) {
      return false;
    }
    saslSession.principal = principal;
    return true;
  }

  private async dispatchRecordAndOffsetApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaRecordAndOffsetApiRequest({
      clusterResourceName,
      defaultEncodedResponseBytes,
      maxResponseBytes: this.maxResponseBytes,
      errors: {
        clusterAuthorizationFailed,
        coordinatorNotAvailable,
        groupAuthorizationFailed,
        topicAuthorizationFailed,
        unknownTopicId,
      },
      fetchResponse: (body, requestSignal, apiVersion, principal, requestClientHost, clientId, quota) =>
        this.fetchResponse(body, requestSignal, apiVersion, principal, requestClientHost, clientId, quota),
      fetchResponseReservationBytes: () => this.fetchResponseReservationBytes(),
      isAuthorized: (principal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(principal, requestClientHost, resourceType, resourceName, operation),
      listOffsetsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.listOffsetsResponse(apiVersion, body, principal, requestClientHost),
      offsetForLeaderEpochResponse: (apiVersion, body, principal, requestClientHost) =>
        this.offsetForLeaderEpochResponse(apiVersion, body, principal, requestClientHost),
      produceResponse: (apiVersion, body, requestSignal, principal, requestClientHost, clientId, quota) =>
        this.produceResponse(apiVersion, body, requestSignal, principal, requestClientHost, clientId, quota),
      requireController: () => this.requireController(),
      requireGroupCoordinator: () => this.requireGroupCoordinator(),
      requireLogManager: () => this.requireLogManager(),
    }, request, signal, listener, clientHost, saslSession, quotaContext);
  }

  private async dispatchTopicAdministrationApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    clientHost: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaTopicAdministrationApiRequest({
      createTopicsResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.createTopicsResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      deleteTopicsResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.deleteTopicsResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      deleteRecordsResponse: (apiVersion, body, requestSignal, principal, requestClientHost) =>
        this.deleteRecordsResponse(apiVersion, body, requestSignal, principal, requestClientHost),
      describeConfigsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.describeConfigsResponse(apiVersion, body, principal, requestClientHost),
      listConfigResourcesResponse: (apiVersion, body, principal, requestClientHost) =>
        this.listConfigResourcesResponse(apiVersion, body, principal, requestClientHost),
      alterConfigsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.alterConfigsResponse(apiVersion, body, principal, requestClientHost),
      incrementalAlterConfigsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.incrementalAlterConfigsResponse(apiVersion, body, principal, requestClientHost),
      createPartitionsResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.createPartitionsResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      metadataResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.metadataResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      describeTopicPartitionsResponse: (body, principal, requestClientHost) =>
        this.describeTopicPartitionsResponse(body, principal, requestClientHost),
    }, request, signal, clientHost, saslSession, quotaContext);
  }

  private async dispatchProtocolTelemetryApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    switch (request.apiKey) {
      case apiVersionsKey: {
        if (request.apiVersion < 0 || request.apiVersion > 5) {
          const versions = this.apiVersionsForListener(listener);
          return encodeApiVersionsResponse(
            0,
            unsupportedVersion,
            versions.filter(({ apiKey }) => apiKey === apiVersionsKey),
          );
        }
        const identity = decodeApiVersionsRequest(request.apiVersion, request.body);
        if (!identity.valid) {
          return encodeApiVersionsResponse(request.apiVersion, invalidRequest, []);
        }
        saslSession.clientSoftwareName = identity.clientSoftwareName;
        saslSession.clientSoftwareVersion = identity.clientSoftwareVersion;
        if (request.apiVersion >= 5 && identity.clusterId !== null) {
          const logManager = this.requireLogManager();
          if (identity.clusterId !== logManager.clusterId || identity.nodeId !== this.nodeId) {
            return encodeApiVersionsResponse(request.apiVersion, rebootstrapRequired, []);
          }
        }
        const logManager = this.requireLogManager();
        return encodeApiVersionsResponse(
          request.apiVersion,
          0,
          this.apiVersionsForListener(listener),
          logManager.getApiVersionsFeatureState(),
        );
      }
      case getTelemetrySubscriptionsApiKey: {
        if (request.apiVersion < getTelemetrySubscriptionsMinVersion ||
          request.apiVersion > getTelemetrySubscriptionsMaxVersion) {
          throw new KafkaProtocolError(`GetTelemetrySubscriptions API version ${request.apiVersion} is not supported`);
        }
        const telemetryRequest = decodeGetTelemetrySubscriptionsRequest(request.apiVersion, request.body);
        const response = this.clientTelemetryManager.enabled
          ? this.getClientTelemetrySubscriptions(telemetryRequest, request.clientId, clientHost, connectionId, saslSession)
          : {
            throttleTimeMs: 0,
            errorCode: unsupportedVersion,
            clientInstanceId: telemetryRequest.clientInstanceId,
            subscriptionId: 0,
            acceptedCompressionTypes: [],
            pushIntervalMs: 0,
            telemetryMaxBytes: 0,
            deltaTemporality: true,
            requestedMetrics: [],
          };
        return encodeGetTelemetrySubscriptionsResponse(request.apiVersion, response);
      }
      case pushTelemetryApiKey: {
        if (request.apiVersion < pushTelemetryMinVersion || request.apiVersion > pushTelemetryMaxVersion) {
          throw new KafkaProtocolError(`PushTelemetry API version ${request.apiVersion} is not supported`);
        }
        const telemetryRequest = decodePushTelemetryRequest(request.apiVersion, request.body);
        const response = this.clientTelemetryManager.enabled
          ? await this.clientTelemetryManager.pushTelemetry(
            telemetryRequest,
            this.clientTelemetryContext(
              telemetryRequest.clientInstanceId,
              request.clientId,
              clientHost,
              connectionId,
              saslSession,
            ),
          )
          : { throttleTimeMs: 0, errorCode: unsupportedVersion };
        return encodePushTelemetryResponse(request.apiVersion, response);
      }
      default:
        throw new KafkaProtocolError('Kafka protocol and telemetry API handler did not match the request');
    }
  }

  private async dispatchSecurityApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return this.securityApiHandler.dispatchSecurityApiRequest(request, signal, listener, clientHost, connectionId, saslSession, quotaContext);
  }

  private async dispatchClusterManagementApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    listener: 'broker' | 'controller',
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaClusterManagementApiRequest({
      controller: this.controller,
      requireController: () => this.requireController(),
      clusterResourceName,
      errors: { brokerNotAvailable, clusterAuthorizationFailed },
      isAuthorized: (principal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(principal, requestClientHost, resourceType, resourceName, operation),
      updateFeaturesResponse: (apiVersion, body, requestListener, principal, requestClientHost) =>
        this.updateFeaturesResponse(apiVersion, body, requestListener, principal, requestClientHost),
      describeClusterResponse: (apiVersion, body, requestListener, principal, requestClientHost) =>
        this.describeClusterResponse(apiVersion, body, requestListener, principal, requestClientHost),
      describeProducersResponse: (apiVersion, body, principal, requestClientHost) =>
        this.describeProducersResponse(apiVersion, body, principal, requestClientHost),
      describeLogDirsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.describeLogDirsResponse(apiVersion, body, principal, requestClientHost),
      alterReplicaLogDirsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.alterReplicaLogDirsResponse(apiVersion, body, principal, requestClientHost),
      unregisterBrokerResponse: (apiVersion, body, requestListener, principal, requestClientHost) =>
        this.unregisterBrokerResponse(apiVersion, body, requestListener, principal, requestClientHost),
    }, request, listener, clientHost, saslSession);
  }

  private async dispatchTransactionApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaTransactionApiRequest(
      this.transactionApiContext,
      request,
      signal,
      listener,
      clientHost,
      saslSession,
    );
  }

  private async dispatchGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    switch (request.apiKey) {
      case findCoordinatorApiKey:
      case joinGroupApiKey:
      case heartbeatApiKey:
      case leaveGroupApiKey:
      case syncGroupApiKey:
      case describeGroupsApiKey:
      case listGroupsApiKey:
      case deleteGroupsApiKey:
      case offsetDeleteApiKey:
        return this.dispatchClassicGroupApiRequest(request, signal, clientHost, saslSession);
      case consumerGroupHeartbeatApiKey:
      case streamsGroupHeartbeatApiKey:
      case consumerGroupDescribeApiKey:
      case streamsGroupDescribeApiKey:
      case streamsGroupTopologyDescriptionUpdateApiKey:
        return this.dispatchConsumerGroupApiRequest(request, clientHost, saslSession);
      case initializeShareGroupStateApiKey:
      case readShareGroupStateApiKey:
      case writeShareGroupStateApiKey:
      case deleteShareGroupStateApiKey:
      case readShareGroupStateSummaryApiKey:
      case shareGroupHeartbeatApiKey:
      case describeShareGroupOffsetsApiKey:
      case alterShareGroupOffsetsApiKey:
      case deleteShareGroupOffsetsApiKey:
      case shareGroupDescribeApiKey:
      case shareFetchApiKey:
      case shareAcknowledgeApiKey:
        return this.dispatchShareGroupApiRequest(
          request,
          signal,
          clientHost,
          connectionId,
          saslSession,
          quotaContext,
        );
      default:
        throw new KafkaProtocolError('Kafka group API handler did not match the request');
    }
  }

  private async dispatchClassicGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaClassicGroupApiRequest(
      this.classicGroupApiContext,
      request,
      signal,
      clientHost,
      saslSession,
    );
  }

  private async dispatchConsumerGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaConsumerGroupApiRequest(
      this.consumerGroupApiContext,
      request,
      clientHost,
      saslSession,
    );
  }

  private async dispatchShareGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaShareGroupApiRequest(
      this.shareGroupApiContext,
      request,
      signal,
      clientHost,
      connectionId,
      saslSession,
      quotaContext,
    );
  }

  private async dispatch(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    if ((listener === 'controller' && request.apiKey !== saslHandshakeApiKey &&
      request.apiKey !== saslAuthenticateApiKey && request.apiKey !== fetchApiKey &&
      request.apiKey !== apiVersionsKey && request.apiKey !== deleteTopicsApiKey &&
      request.apiKey !== createPartitionsApiKey && request.apiKey !== describeAclsApiKey &&
      request.apiKey !== createAclsApiKey &&
      request.apiKey !== deleteAclsApiKey &&
      request.apiKey !== alterClientQuotasApiKey && request.apiKey !== envelopeApiKey &&
      request.apiKey !== voteApiKey && request.apiKey !== beginQuorumEpochApiKey &&
      request.apiKey !== endQuorumEpochApiKey && request.apiKey !== alterPartitionApiKey &&
      request.apiKey !== updateFeaturesApiKey &&
      request.apiKey !== fetchSnapshotApiKey &&
      request.apiKey !== allocateProducerIdsApiKey &&
      request.apiKey !== brokerRegistrationApiKey && request.apiKey !== brokerHeartbeatApiKey &&
      request.apiKey !== assignReplicasToDirsApiKey &&
      request.apiKey !== controllerRegistrationApiKey && request.apiKey !== unregisterControllerApiKey &&
      request.apiKey !== unregisterBrokerApiKey &&
      request.apiKey !== describeQuorumApiKey &&
      request.apiKey !== addRaftVoterApiKey && request.apiKey !== removeRaftVoterApiKey &&
      request.apiKey !== updateRaftVoterApiKey &&
      request.apiKey !== electLeadersApiKey &&
      request.apiKey !== alterPartitionReassignmentsApiKey &&
      request.apiKey !== listPartitionReassignmentsApiKey &&
      request.apiKey !== describeClusterApiKey &&
      request.apiKey !== describeUserScramCredentialsApiKey && request.apiKey !== alterUserScramCredentialsApiKey) ||
      (listener === 'broker' && request.apiKey === updateRaftVoterApiKey) ||
      (listener === 'broker' && (request.apiKey === voteApiKey ||
        request.apiKey === beginQuorumEpochApiKey || request.apiKey === endQuorumEpochApiKey ||
        request.apiKey === alterPartitionApiKey || request.apiKey === allocateProducerIdsApiKey))) {
      throw new KafkaProtocolError(`Kafka API key ${request.apiKey} is not supported on the ${listener} listener`);
    }
    if (saslSession.required && !saslSession.authenticated &&
      request.apiKey !== apiVersionsKey && request.apiKey !== saslHandshakeApiKey &&
      request.apiKey !== saslAuthenticateApiKey) {
      throw new KafkaProtocolError(`Kafka SASL authentication is required before using ${listener} APIs`);
    }
    switch (request.apiKey) {
      case saslHandshakeApiKey:
      case saslAuthenticateApiKey:
      case createDelegationTokenApiKey:
      case renewDelegationTokenApiKey:
      case expireDelegationTokenApiKey:
      case describeDelegationTokenApiKey:
      case describeUserScramCredentialsApiKey:
      case alterUserScramCredentialsApiKey:
      case describeAclsApiKey:
      case createAclsApiKey:
      case deleteAclsApiKey:
      case describeClientQuotasApiKey:
      case alterClientQuotasApiKey:
      case envelopeApiKey:
        return this.dispatchSecurityApiRequest(
          request,
          signal,
          listener,
          clientHost,
          connectionId,
          saslSession,
          quotaContext,
        );
      case apiVersionsKey:
      case getTelemetrySubscriptionsApiKey:
      case pushTelemetryApiKey:
        return this.dispatchProtocolTelemetryApiRequest(request, listener, clientHost, connectionId, saslSession);
      case updateFeaturesApiKey:
      case describeClusterApiKey:
      case describeQuorumApiKey:
      case addRaftVoterApiKey:
      case removeRaftVoterApiKey:
      case updateRaftVoterApiKey:
      case describeProducersApiKey:
      case describeLogDirsApiKey:
      case alterReplicaLogDirsApiKey:
      case electLeadersApiKey:
      case alterPartitionReassignmentsApiKey:
      case listPartitionReassignmentsApiKey:
      case voteApiKey:
      case beginQuorumEpochApiKey:
      case endQuorumEpochApiKey:
      case alterPartitionApiKey:
      case allocateProducerIdsApiKey:
      case brokerRegistrationApiKey:
      case assignReplicasToDirsApiKey:
      case controllerRegistrationApiKey:
      case brokerHeartbeatApiKey:
      case unregisterBrokerApiKey:
      case unregisterControllerApiKey:
        return this.dispatchClusterManagementApiRequest(request, listener, clientHost, saslSession);
      case createTopicsApiKey:
      case deleteTopicsApiKey:
      case deleteRecordsApiKey:
      case describeConfigsApiKey:
      case listConfigResourcesApiKey:
      case alterConfigsApiKey:
      case incrementalAlterConfigsApiKey:
      case createPartitionsApiKey:
      case metadataApiKey:
      case describeTopicPartitionsApiKey:
        return this.dispatchTopicAdministrationApiRequest(
          request,
          signal,
          clientHost,
          saslSession,
          quotaContext,
        );
      case produceApiKey:
        return this.dispatchRecordAndOffsetApiRequest(
          request,
          signal,
          listener,
          clientHost,
          saslSession,
          quotaContext,
        );
      case describeTransactionsApiKey:
      case listTransactionsApiKey:
      case initProducerIdApiKey:
      case addPartitionsToTxnApiKey:
      case addOffsetsToTxnApiKey:
      case endTxnApiKey:
      case writeTxnMarkersApiKey:
      case txnOffsetCommitApiKey:
        return this.dispatchTransactionApiRequest(request, signal, listener, clientHost, saslSession);
      case fetchApiKey:
      case fetchSnapshotApiKey:
      case listOffsetsApiKey:
      case offsetForLeaderEpochApiKey:
      case offsetCommitApiKey:
      case offsetFetchApiKey:
        return this.dispatchRecordAndOffsetApiRequest(
          request,
          signal,
          listener,
          clientHost,
          saslSession,
          quotaContext,
        );
      case findCoordinatorApiKey:
      case joinGroupApiKey:
      case heartbeatApiKey:
      case leaveGroupApiKey:
      case consumerGroupHeartbeatApiKey:
      case streamsGroupHeartbeatApiKey:
      case consumerGroupDescribeApiKey:
      case streamsGroupDescribeApiKey:
      case streamsGroupTopologyDescriptionUpdateApiKey:
      case initializeShareGroupStateApiKey:
      case readShareGroupStateApiKey:
      case writeShareGroupStateApiKey:
      case deleteShareGroupStateApiKey:
      case readShareGroupStateSummaryApiKey:
      case shareGroupHeartbeatApiKey:
      case describeShareGroupOffsetsApiKey:
      case alterShareGroupOffsetsApiKey:
      case deleteShareGroupOffsetsApiKey:
      case shareGroupDescribeApiKey:
      case shareFetchApiKey:
      case shareAcknowledgeApiKey:
      case syncGroupApiKey:
      case describeGroupsApiKey:
      case listGroupsApiKey:
      case deleteGroupsApiKey:
      case offsetDeleteApiKey:
        return this.dispatchGroupApiRequest(
          request,
          signal,
          clientHost,
          connectionId,
          saslSession,
          quotaContext,
        );
      default:
        throw new KafkaProtocolError(`Kafka API key ${request.apiKey} is not supported`);
    }
  }

  private async metadataResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const { topics: requestedTopics, allowAutoTopicCreation } = decodeMetadataRequest(apiVersion, body);
    const nameQueries = requestedTopics ??
      logManager.listTopics().map(({ name }) => ({ name, topicId: undefined }));
    const requestedTopicIds = apiVersion >= 10
      ? [...new Set(nameQueries
        .map(({ topicId }) => topicId)
        .filter((topicId): topicId is string => topicId !== undefined && topicId !== ZERO_TOPIC_ID))]
      : [];
    const idLookups = requestedTopicIds.length > 0;
    if (apiVersion < 12 && idLookups) {
      throw new KafkaProtocolError(`Metadata API version ${apiVersion} does not support topic ID lookups`);
    }
    if (requestedTopics !== null && nameQueries.some(({ name }) => name === null) && !idLookups) {
      throw new KafkaProtocolError(`Metadata API version ${apiVersion} requires a topic name for name lookups`);
    }
    const topicQueries = idLookups
      ? requestedTopicIds.map((topicId) => ({ topicId, name: logManager.getTopicName(topicId) ?? null }))
      : (() => {
        const seenNames = new Set<string>();
        return nameQueries.filter((topic): topic is { readonly name: string; readonly topicId?: string } => {
          if (topic.name === null || seenNames.has(topic.name)) {
            return false;
          }
          seenNames.add(topic.name);
          return true;
        });
      })();
    const topics = [];
    for (const query of topicQueries) {
      if (query.topicId !== undefined && query.name === null) {
        topics.push({
          name: null,
          topicId: query.topicId,
          errorCode: unknownTopicId,
          partitions: [],
        });
        continue;
      }
      const name = query.name;
      if (name === null) {
        continue;
      }
      if (!this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        name,
        kafkaAclOperations.describe,
      )) {
        if (requestedTopics !== null) {
          topics.push({
            name,
            ...(query.topicId === undefined ? {} : { topicId: query.topicId }),
            errorCode: topicAuthorizationFailed,
            partitions: [],
          });
        }
        continue;
      }
      let topicExists = logManager.getTopicId(name) !== undefined;
      const shouldAutoCreate = !idLookups && requestedTopics !== null && allowAutoTopicCreation &&
        this.autoCreateTopics && this.requireController().isLeader;
      const canCreateTopic = this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        clusterResourceName,
        kafkaAclOperations.create,
      ) || this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        name,
        kafkaAclOperations.create,
      );
      if (shouldAutoCreate && !topicExists && !canCreateTopic) {
        topics.push({
          name,
          ...(apiVersion >= 10 ? { topicId: ZERO_TOPIC_ID } : {}),
          errorCode: topicAuthorizationFailed,
          partitions: [],
        });
        continue;
      }
      if (shouldAutoCreate) {
        if (!topicExists) {
          const quotaResult = this.clientQuotaManager.recordControllerMutation(
            principal,
            clientId,
            this.defaultPartitions,
            false,
          );
          quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
        }
        try {
          await logManager.ensureTopic(name, this.defaultPartitions);
          topicExists = logManager.getTopicId(name) !== undefined;
        } catch (cause) {
          if (!(cause instanceof KafkaMetadataCommitTimeoutError)) {
            throw cause;
          }
        }
      }
      topics.push({
        name,
        ...(apiVersion >= 10 ? { topicId: logManager.getTopicId(name) ?? ZERO_TOPIC_ID } : {}),
        errorCode: topicExists ? 0 : unknownTopicOrPartition,
        isInternal: internalTopicNames.has(name),
        partitions: logManager.getTopicPartitionMetadata(name).map((partition) => ({
          ...partition,
          errorCode: partition.leaderId < 0 ? leaderNotAvailable : 0,
        })),
      });
    }
    return encodeMetadataResponse(
      apiVersion,
      this.brokerMetadata(),
      topics,
      this.requireController().leaderId,
      logManager.clusterId,
      -0x8000_0000,
      quotaContext.throttleTimeMs,
    );
  }

  private describeClusterResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const request = decodeDescribeClusterRequest(apiVersion, body);
    const endpointType = listener === 'broker'
      ? describeClusterBrokerEndpoint
      : describeClusterControllerEndpoint;
    const logManager = this.requireLogManager();
    const authorized = this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      listener === 'broker' ? kafkaAclOperations.describe : kafkaAclOperations.alter,
    );
    let errorCode = 0;
    let errorMessage: string | null = null;
    if (!authorized) {
      errorCode = clusterAuthorizationFailed;
      errorMessage = 'Cluster authorization failed.';
    } else if (apiVersion >= 1 && request.endpointType !== endpointType) {
      if (request.endpointType !== describeClusterBrokerEndpoint &&
        request.endpointType !== describeClusterControllerEndpoint) {
        errorCode = unsupportedEndpointType;
        errorMessage = 'The requested endpoint type is not supported.';
      } else {
        errorCode = mismatchedEndpointType;
        errorMessage = 'The request was sent to an endpoint of the wrong type.';
      }
    }

    let brokers: KafkaDescribeClusterBroker[] = [];
    let controllerId = -1;
    let clusterId = '';
    let clusterAuthorizedOperations = describeClusterAuthorizedOperationsOmitted;
    if (errorCode === 0) {
      clusterId = logManager.clusterId;
      controllerId = this.requireController().leaderId;
      brokers = listener === 'broker'
        ? this.brokerAddresses().map((broker) => ({
          brokerId: broker.nodeId,
          host: broker.host,
          port: broker.port,
          rack: broker.rack ?? null,
          ...(apiVersion >= 2 ? { isFenced: false } : {}),
        }))
        : logManager.storageIdentity.controllerVoters.flatMap((voter) => {
          const controllerEndpointName = logManager.storageIdentity.controllerEndpoint.name;
          const controllerEndpoint = voter.endpoints.find(({ name }) => name === controllerEndpointName) ??
            voter.endpoints[0];
          return controllerEndpoint
            ? [{
              brokerId: voter.nodeId,
              host: controllerEndpoint.host,
              port: controllerEndpoint.port,
              rack: null,
              ...(apiVersion >= 2 ? { isFenced: false } : {}),
            }]
            : [];
        });
      if (request.includeClusterAuthorizedOperations) {
        clusterAuthorizedOperations = this.clusterAuthorizedOperations(principal, clientHost);
      }
    }
    return encodeDescribeClusterResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
      ...(apiVersion >= 1 ? { endpointType } : {}),
      clusterId,
      controllerId,
      brokers,
      clusterAuthorizedOperations,
    });
  }

  private clusterAuthorizedOperations(principal: string, clientHost: string): number {
    const authorizer = this.aclAuthorizer;
    if (!authorizer) {
      return describeClusterAuthorizedOperationsOmitted;
    }
    const acls = this.requireLogManager().getAcls();
    let authorizedOperations = 0;
    for (const operation of Object.values(kafkaAclOperations)) {
      if (operation <= kafkaAclOperations.all || !authorizer.authorize(
        acls,
        principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        clusterResourceName,
        operation,
      )) {
        continue;
      }
      authorizedOperations |= 1 << operation;
    }
    return authorizedOperations;
  }

  private groupAuthorizedOperations(principal: string, clientHost: string, groupId: string): number {
    const authorizer = this.aclAuthorizer;
    if (!authorizer) {
      return -0x8000_0000;
    }
    const acls = this.requireLogManager().getAcls();
    let authorizedOperations = 0;
    for (const operation of Object.values(kafkaAclOperations)) {
      if (operation <= kafkaAclOperations.all || !authorizer.authorize(
        acls,
        principal,
        clientHost,
        kafkaAclResourceTypes.group,
        groupId,
        operation,
      )) {
        continue;
      }
      authorizedOperations |= 1 << operation;
    }
    return authorizedOperations;
  }

  private describeTopicPartitionsResponse(
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const logManager = this.requireLogManager();
    const request = decodeDescribeTopicPartitionsRequest(body);
    const fetchAllTopics = request.topics.length === 0;
    const cursor = request.cursor;
    const cursorTopicName = cursor?.topicName ?? '';
    const requestedNames = fetchAllTopics
      ? logManager.listTopics().map(({ name }) => name)
      : [...new Set(request.topics)];
    const topicNames = requestedNames
      .filter((name) => name >= cursorTopicName)
      .sort(compareTopicNames);
    if ((cursor !== null && cursor.partitionIndex < 0) ||
      (!fetchAllTopics && cursor !== null && !topicNames.includes(cursor.topicName))) {
      const invalidTopics = fetchAllTopics ? [] : [...new Set(request.topics)].map((name) => ({
        errorCode: invalidRequest,
        name,
        topicId: ZERO_TOPIC_ID,
        isInternal: false,
        partitions: [],
      }));
      return encodeDescribeTopicPartitionsResponse({ throttleTimeMs: 0, topics: invalidTopics, nextCursor: null });
    }

    const authorizedTopicNames: string[] = [];
    const responseTopics: KafkaDescribeTopicPartitionsTopic[] = [];
    const topicAcls = this.aclAuthorizer ? logManager.getAcls() : [];
    for (const name of topicNames) {
      if (this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        name,
        kafkaAclOperations.describe,
      )) {
        authorizedTopicNames.push(name);
      } else if (!fetchAllTopics) {
        responseTopics.push({
          errorCode: topicAuthorizationFailed,
          name,
          topicId: ZERO_TOPIC_ID,
          isInternal: false,
          partitions: [],
        });
      }
    }

    let remainingPartitions = Math.max(1, Math.min(2_000, request.responsePartitionLimit));
    let nextCursor = null as { readonly topicName: string; readonly partitionIndex: number } | null;
    for (const name of authorizedTopicNames) {
      if (remainingPartitions === 0) {
        nextCursor = { topicName: name, partitionIndex: 0 };
        break;
      }
      const topicId = logManager.getTopicId(name);
      if (topicId === undefined) {
        if (!fetchAllTopics) {
          responseTopics.push({
            errorCode: isValidKafkaTopicName(name) ? unknownTopicOrPartition : invalidTopic,
            name,
            topicId: ZERO_TOPIC_ID,
            isInternal: internalTopicNames.has(name),
            partitions: [],
            topicAuthorizedOperations: this.topicAuthorizedOperations(principal, clientHost, name, topicAcls),
          });
        }
        continue;
      }

      const allPartitions = logManager.getTopicPartitionMetadata(name);
      const startPartition = cursor?.topicName === name ? cursor.partitionIndex : 0;
      const availablePartitions = allPartitions.filter(({ partition }) => partition >= startPartition);
      const partitions = availablePartitions.slice(0, remainingPartitions).map((partition) => ({
        errorCode: 0,
        partitionIndex: partition.partition,
        leaderId: partition.leaderId,
        leaderEpoch: partition.leaderEpoch,
        replicaNodes: partition.replicas,
        isrNodes: partition.isr,
        eligibleLeaderReplicas: [],
        lastKnownElr: [],
        offlineReplicas: [],
      }));
      const nextPartition = availablePartitions[partitions.length];
      responseTopics.push({
        errorCode: 0,
        name,
        topicId,
        isInternal: internalTopicNames.has(name),
        partitions,
        topicAuthorizedOperations: this.topicAuthorizedOperations(principal, clientHost, name, topicAcls),
      });
      if (nextPartition) {
        nextCursor = { topicName: name, partitionIndex: nextPartition.partition };
        break;
      }
      remainingPartitions -= partitions.length;
    }

    responseTopics.sort((left, right) =>
      compareTopicNames(left.name ?? '', right.name ?? '') || left.errorCode - right.errorCode);
    return encodeDescribeTopicPartitionsResponse({ throttleTimeMs: 0, topics: responseTopics, nextCursor });
  }

  private describeProducersResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const logManager = this.requireLogManager();
    const request = decodeDescribeProducersRequest(apiVersion, body);
    const topics = request.topics.map((topicRequest) => {
      let topicError: { readonly errorCode: number; readonly errorMessage: string } | undefined;
      if (!isValidTopicName(topicRequest.name)) {
        topicError = {
          errorCode: invalidTopic,
          errorMessage: `Topic name '${topicRequest.name}' is invalid.`,
        };
      } else if (!this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topicRequest.name,
        kafkaAclOperations.read,
      )) {
        topicError = {
          errorCode: topicAuthorizationFailed,
          errorMessage: `The authenticated principal is not authorized to describe topic '${topicRequest.name}'.`,
        };
      } else if (logManager.getTopicId(topicRequest.name) === undefined) {
        topicError = {
          errorCode: unknownTopicOrPartition,
          errorMessage: `Topic '${topicRequest.name}' does not exist.`,
        };
      }

      const partitions: KafkaDescribeProducersPartition[] = topicRequest.partitionIndexes.map((partitionIndex) => {
        if (topicError) {
          return {
            partitionIndex,
            errorCode: topicError.errorCode,
            errorMessage: topicError.errorMessage,
            activeProducers: [],
          };
        }
        const metadata = logManager.getTopicPartitionMetadata(topicRequest.name)
          .find((candidate) => candidate.partition === partitionIndex);
        if (!metadata) {
          return { partitionIndex, errorCode: unknownTopicOrPartition, activeProducers: [] };
        }
        const partitionLog = logManager.getTopic(topicRequest.name)?.[partitionIndex];
        if (!partitionLog) {
          return { partitionIndex, errorCode: notLeaderOrFollower, activeProducers: [] };
        }
        return {
          partitionIndex,
          errorCode: 0,
          activeProducers: partitionLog.getActiveProducerStates(),
        };
      });
      return { name: topicRequest.name, partitions };
    });
    const response: KafkaDescribeProducersResponse = { throttleTimeMs: 0, topics };
    return encodeDescribeProducersResponse(apiVersion, response);
  }

  private async describeLogDirsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const request = decodeDescribeLogDirsRequest(apiVersion, body);
    if (!this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.describe,
    )) {
      return encodeDescribeLogDirsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        results: [],
      });
    }

    const logManager = this.requireLogManager();
    const logDirectories = logManager.getLogDirectoryViews();
    const requestedPartitions = new Map<string, Set<number>>();
    if (request.topics === null) {
      for (const directory of logDirectories) {
        for (const partition of directory.partitions) {
          const partitions = requestedPartitions.get(partition.topic) ?? new Set<number>();
          partitions.add(partition.partition);
          requestedPartitions.set(partition.topic, partitions);
        }
      }
    } else {
      for (const topic of request.topics) {
        const partitions = requestedPartitions.get(topic.name) ?? new Set<number>();
        for (const partition of topic.partitions) {
          partitions.add(partition);
        }
        requestedPartitions.set(topic.name, partitions);
      }
    }

    const maxInt64 = 0x7fff_ffff_ffff_ffffn;
    const toInt64 = (value: bigint): bigint => value < 0n || value > maxInt64 ? maxInt64 : value;
    const currentLogEndOffsets = new Map<string, bigint>();
    for (const directory of logDirectories) {
      for (const partition of directory.partitions) {
        if (!partition.isFuture) {
          currentLogEndOffsets.set(`${partition.topic}\u0000${partition.partition}`, partition.log.logEndOffset);
        }
      }
    }
    const results: KafkaDescribeLogDirResult[] = [];
    for (const directory of logDirectories) {
      const logs = new Map(directory.partitions.map(({ topic, partition, log, isFuture }) => [
        `${topic}\u0000${partition}`,
        { log, isFuture },
      ]));
      const topics: KafkaDescribeLogDirsTopic[] = [];
      for (const [name, partitionIndexes] of [...requestedPartitions.entries()].sort(([left], [right]) =>
        compareTopicNames(left, right))) {
        const partitions = [...partitionIndexes]
          .sort((left, right) => left - right)
          .flatMap((partitionIndex) => {
            const partitionKey = `${name}\u0000${partitionIndex}`;
            const partitionEntry = logs.get(partitionKey);
            const partitionLog = partitionEntry?.log;
            if (!partitionEntry || !partitionLog) {
              return [];
            }
            const currentLogEndOffset = currentLogEndOffsets.get(partitionKey);
            return [{
              partitionIndex,
              partitionSize: partitionLog.sizeBytes,
              offsetLag: partitionEntry.isFuture
                ? currentLogEndOffset === undefined ? -1n : currentLogEndOffset - partitionLog.logEndOffset
                : partitionLog.highWatermark > partitionLog.logEndOffset
                  ? partitionLog.highWatermark - partitionLog.logEndOffset
                  : 0n,
              isFuture: partitionEntry.isFuture,
            }];
          });
        if (partitions.length > 0) {
          topics.push({ name, partitions });
        }
      }
      try {
        const filesystem = await statfs(directory.path, { bigint: true });
        const totalBytes = filesystem.blocks * filesystem.bsize;
        const usableBytes = filesystem.bavail * filesystem.bsize;
        results.push({
          errorCode: 0,
          logDir: directory.path,
          topics,
          totalBytes: toInt64(totalBytes),
          usableBytes: toInt64(usableBytes),
          isCordoned: false,
        });
      } catch {
        results.push({
          errorCode: kafkaStorageError,
          logDir: directory.path,
          topics: [],
          totalBytes: -1n,
          usableBytes: -1n,
          isCordoned: false,
        });
      }
    }
    return encodeDescribeLogDirsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      results,
    });
  }

  private async alterReplicaLogDirsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const request = decodeAlterReplicaLogDirsRequest(apiVersion, body);
    const authorized = this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.alter,
    );
    const resultsByTopic = new Map<string, Map<number, number>>();
    for (const directory of request.dirs) {
      for (const topic of directory.topics) {
        let partitions = resultsByTopic.get(topic.name);
        if (!partitions) {
          partitions = new Map();
          resultsByTopic.set(topic.name, partitions);
        }
        for (const partition of topic.partitions) {
          if (partitions.has(partition)) {
            partitions.set(partition, invalidRequest);
            continue;
          }
          const errorCode = authorized
            ? await this.requireLogManager().alterReplicaLogDirectory(topic.name, partition, directory.path)
            : clusterAuthorizationFailed;
          partitions.set(partition, errorCode);
        }
      }
    }
    const results: KafkaAlterReplicaLogDirsTopicResult[] = [...resultsByTopic]
      .sort(([left], [right]) => compareTopicNames(left, right))
      .map(([name, partitions]) => ({
        name,
        partitions: [...partitions]
          .sort(([left], [right]) => left - right)
          .map(([partitionIndex, errorCode]) => ({ partitionIndex, errorCode })),
      }));
    return encodeAlterReplicaLogDirsResponse(apiVersion, { throttleTimeMs: 0, results });
  }

  private topicAuthorizedOperations(
    principal: string,
    clientHost: string,
    topicName: string,
    acls: readonly KafkaAccessControlEntryRecord[],
  ): number {
    const authorizer = this.aclAuthorizer;
    if (!authorizer) {
      return -0x8000_0000;
    }
    let authorizedOperations = 0;
    for (const operation of Object.values(kafkaAclOperations)) {
      if (operation <= kafkaAclOperations.all || !authorizer.authorize(
        acls,
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topicName,
        operation,
      )) {
        continue;
      }
      authorizedOperations |= 1 << operation;
    }
    return authorizedOperations;
  }

  private describeAclsResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    return this.securityApiHandler.describeAclsResponse(apiVersion, body, authorized);
  }

  private describeClientQuotasResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    return this.securityApiHandler.describeClientQuotasResponse(apiVersion, body, authorized);
  }

  private alterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.alterClientQuotasResponse(apiVersion, body, listener, authorized, forwardContext);
  }

  private async performAlterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.performAlterClientQuotasResponse(apiVersion, body, listener, authorized, forwardContext);
  }

  private async createAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.createAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

  private async performCreateAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.performCreateAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

  private async deleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.deleteAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

  private async performDeleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.performDeleteAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

  private async forwardControllerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    endpoint: { readonly host: string; readonly port: number },
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const correlationId = this.controllerForwardCorrelationId;
    this.controllerForwardCorrelationId = (this.controllerForwardCorrelationId + 1) | 0;
    const envelopeBody = encodeEnvelopeRequest({
      requestData: encodeEnvelopeEmbeddedRequest(
        apiKey,
        apiVersion,
        correlationId,
        forwardContext.clientId,
        body,
      ),
      requestPrincipal: encodeEnvelopePrincipal(forwardContext.principal, forwardContext.tokenAuthenticated),
      clientHostAddress: encodeEnvelopeClientHostAddress(forwardContext.clientHost),
    });
    const connection = new KafkaConnection({
      host: endpoint.host,
      port: endpoint.port,
      clientId: `kafka-typescript-controller-forward-${this.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.maxResponseBytes,
      ...(this.controllerTls === undefined ? {} : { tls: this.controllerTls }),
    });
    try {
      await connection.connect();
      const envelopeResponseBody = (await connection.request({
        apiKey: envelopeApiKey,
        apiVersion: 0,
        body: envelopeBody,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
      const envelopeResponse = decodeEnvelopeResponse(envelopeResponseBody);
      if (envelopeResponse.errorCode !== 0) {
        throw new KafkaBrokerError(
          envelopeResponse.errorCode,
          `Kafka controller rejected the forwarded request with error ${envelopeResponse.errorCode}`,
        );
      }
      if (envelopeResponse.responseData === null) {
        throw new KafkaProtocolError('Kafka controller returned no forwarded response data');
      }
      return decodeEnvelopeEmbeddedResponse(apiKey, apiVersion, correlationId, envelopeResponse.responseData);
    } finally {
      connection.close();
    }
  }

  private async forwardBrokerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-typescript-controller-forward-${this.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.maxResponseBytes,
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.options.interBrokerSasl);
      return (await connection.request({
        apiKey,
        apiVersion,
        body,
        requestHeaderVersion: requestHeaderVersionForApi(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersionForApi(apiKey, apiVersion),
      })).body;
    } finally {
      connection.close();
    }
  }

  private async updateFeaturesResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    try {
      decodeUpdateFeaturesRequest(apiVersion, body);
    } catch {
      return encodeUpdateFeaturesResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'UpdateFeatures request is malformed.',
        results: [],
      });
    }
    const authorized = this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.alter,
    );
    if (!authorized) {
      return encodeUpdateFeaturesResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to update cluster features.',
        results: [],
      });
    }
    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const leader = this.brokerAddresses().find(({ nodeId }) => nodeId === controller.leaderId);
      if (leader) {
        try {
          return await this.forwardUpdateFeaturesRequest(apiVersion, body, leader);
        } catch (cause) {
          return encodeUpdateFeaturesResponse(apiVersion, {
            throttleTimeMs: 0,
            errorCode: featureUpdateFailed,
            errorMessage: cause instanceof Error ? cause.message : 'The feature update could not reach the controller.',
            results: [],
          });
        }
      }
    }
    return controller.handleUpdateFeaturesRequest(apiVersion, body, authorized);
  }

  private async forwardUpdateFeaturesRequest(
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-typescript-feature-forward-${this.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.maxResponseBytes,
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.options.interBrokerSasl);
      return (await connection.request({
        apiKey: updateFeaturesApiKey,
        apiVersion,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }

  private async unregisterBrokerResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const authorized = this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.alter,
    );
    const controller = this.requireController();
    if (authorized && listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const leader = this.brokerAddresses().find(({ nodeId }) => nodeId === controller.leaderId);
      if (leader) {
        try {
          return await this.forwardUnregisterBrokerRequest(apiVersion, body, leader);
        } catch (cause) {
          return encodeUnregisterBrokerResponse({
            throttleTimeMs: 0,
            errorCode: brokerNotAvailable,
            errorMessage: cause instanceof Error
              ? cause.message
              : 'The broker unregistration request could not reach the active controller.',
          });
        }
      }
    }
    return controller.handleUnregisterBrokerRequest(apiVersion, body, authorized);
  }

  private async forwardUnregisterBrokerRequest(
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-typescript-unregister-forward-${this.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.maxResponseBytes,
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.options.interBrokerSasl);
      return (await connection.request({
        apiKey: unregisterBrokerApiKey,
        apiVersion,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }

  private serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    return this.securityApiHandler.serializeDelegationTokenMutation(operation);
  }

  private delegationTokenChannelAllowed(session: KafkaSaslSession): boolean {
    return this.securityApiHandler.delegationTokenChannelAllowed(session);
  }

  private delegationTokenHmac(tokenId: string): Buffer | undefined {
    return this.securityApiHandler.delegationTokenHmac(tokenId);
  }

  private delegationTokenForHmac(hmac: Uint8Array): KafkaDelegationTokenRecord | undefined {
    return this.securityApiHandler.delegationTokenForHmac(hmac);
  }

  private async createDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.createDelegationTokenResponse(apiVersion, body, session, clientHost);
  }

  private async renewDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.renewDelegationTokenResponse(apiVersion, body, session);
  }

  private async expireDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    return this.securityApiHandler.expireDelegationTokenResponse(apiVersion, body, session);
  }

  private describeDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Uint8Array {
    return this.securityApiHandler.describeDelegationTokenResponse(apiVersion, body, session, clientHost);
  }

  private describeUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Uint8Array {
    return this.securityApiHandler.describeUserScramCredentialsResponse(body, authorized);
  }

  private async alterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    return this.securityApiHandler.alterUserScramCredentialsResponse(body, authorized);
  }

  private async performAlterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    return this.securityApiHandler.performAlterUserScramCredentialsResponse(body, authorized);
  }

  private async forwardScramAlterRequest(
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-typescript-admin-forward-${this.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.maxResponseBytes,
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.options.interBrokerSasl);
      return (await connection.request({
        apiKey: alterUserScramCredentialsApiKey,
        apiVersion: 0,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }

  private listConfigResourcesResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const request = decodeListConfigResourcesRequest(apiVersion, body);
    const response = (errorCode: number, resources: readonly KafkaListConfigResource[] = []): Uint8Array =>
      encodeListConfigResourcesResponse(apiVersion, { throttleTimeMs: 0, errorCode, resources });
    if (!this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.describeConfigs,
    )) {
      return response(clusterAuthorizationFailed);
    }

    const supportedResourceTypes: readonly number[] = apiVersion === 0
      ? [kafkaConfigResourceTypes.clientMetrics]
      : [
        kafkaConfigResourceTypes.topic,
        kafkaConfigResourceTypes.broker,
        kafkaConfigResourceTypes.brokerLogger,
        kafkaConfigResourceTypes.clientMetrics,
        kafkaConfigResourceTypes.group,
      ];
    const requestedResourceTypes = request.resourceTypes ?? [];
    const resourceTypes = requestedResourceTypes.length === 0
      ? supportedResourceTypes
      : requestedResourceTypes;
    if (resourceTypes.some((resourceType) => !supportedResourceTypes.includes(resourceType))) {
      return response(unsupportedVersion);
    }

    const resources: KafkaListConfigResource[] = [];
    if (resourceTypes.includes(kafkaConfigResourceTypes.topic)) {
      for (const { name } of this.requireLogManager().listTopics()) {
        resources.push({ resourceName: name, resourceType: kafkaConfigResourceTypes.topic });
      }
    }
    if (resourceTypes.includes(kafkaConfigResourceTypes.clientMetrics)) {
      for (const resourceName of this.requireLogManager().listClientMetricsConfigResources()) {
        resources.push({ resourceName, resourceType: kafkaConfigResourceTypes.clientMetrics });
      }
    }
    for (const resourceType of [kafkaConfigResourceTypes.broker, kafkaConfigResourceTypes.brokerLogger]) {
      if (resourceTypes.includes(resourceType)) {
        for (const broker of this.brokers) {
          resources.push({ resourceName: String(broker.nodeId), resourceType });
        }
      }
    }
    resources.sort((left, right) => left.resourceType - right.resourceType ||
      left.resourceName.localeCompare(right.resourceName));
    return response(0, resources);
  }

  private describeConfigsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    return describeConfigsApiResponse({
      clusterResourceName,
      errors: {
        invalidRequest,
        resourceNotFound,
        clusterAuthorizationFailed,
        brokerNotAvailable,
        invalidTopic,
        unknownTopicOrPartition,
        topicAuthorizationFailed,
      },
      logManager: this.requireLogManager(),
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      isValidTopicName,
      broker: {
        nodeId: this.nodeId,
        logDirectories: this.logDirectories,
        autoCreateTopics: this.autoCreateTopics,
        defaultPartitions: this.defaultPartitions,
        defaultReplicationFactor: this.defaultReplicationFactor,
        minInSyncReplicas: this.minInSyncReplicas,
        replicaLagTimeMaxMs: this.replicaLagTimeMaxMs,
        maxRequestBytes: this.maxRequestBytes,
        maxBatchBytes: this.maxBatchBytes,
        producerIdExpirationMs: this.producerIdExpirationMs,
        logSegmentBytes: this.logSegmentBytes,
        logSegmentMs: this.logSegmentMs,
        logRetentionMs: this.logRetentionMs,
        logRetentionBytes: this.logRetentionBytes,
        logRetentionCheckIntervalMs: this.logRetentionCheckIntervalMs,
        logAppendSyncIntervalMs: this.logAppendSyncIntervalMs,
        options: this.options,
      },
    }, apiVersion, body, principal, clientHost);
  }

  private apiVersionsForListener(listener: 'broker' | 'controller') {
    if (listener === 'controller') {
      return controllerApiVersions;
    }
    return this.clientTelemetryManager.enabled
      ? brokerApiVersions
      : brokerApiVersions.filter(({ apiKey }) =>
        apiKey !== getTelemetrySubscriptionsApiKey && apiKey !== pushTelemetryApiKey);
  }

  private getClientTelemetrySubscriptions(
    request: ReturnType<typeof decodeGetTelemetrySubscriptionsRequest>,
    clientId: string | null,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
  ) {
    const logManager = this.requireLogManager();
    const subscriptions: KafkaClientMetricsSubscription[] = logManager.listClientMetricsConfigResources().map(
      (name) => ({ name, configs: logManager.getClientMetricsConfigs(name) }),
    );
    this.clientTelemetryManager.updateSubscriptions(subscriptions);
    return this.clientTelemetryManager.getSubscriptions(
      request,
      this.clientTelemetryContext(request.clientInstanceId, clientId, clientHost, connectionId, saslSession),
    );
  }

  private clientTelemetryContext(
    clientInstanceId: string,
    clientId: string | null,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
  ): KafkaClientTelemetryClientContext {
    const portText = connectionId.slice(connectionId.lastIndexOf(':') + 1);
    const port = Number(portText);
    return {
      clientInstanceId,
      clientId,
      clientSoftwareName: saslSession.clientSoftwareName,
      clientSoftwareVersion: saslSession.clientSoftwareVersion,
      clientAddress: clientHost.length > 0 ? clientHost : null,
      clientPort: Number.isSafeInteger(port) && port > 0 && port <= 0xffff ? port : null,
      connectionId,
    };
  }

  private async alterConfigsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return alterConfigsApiResponse({
      errors: {
        invalidRequest,
        invalidTopic,
        unknownTopicOrPartition,
        notController,
        invalidConfig,
        kafkaStorageError,
        requestTimedOut,
        clusterAuthorizationFailed,
        topicAuthorizationFailed,
      },
      requireLogManager: () => this.requireLogManager(),
      requireControllerIsLeader: () => this.requireController().isLeader,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      isValidTopicName,
    }, apiVersion, body, principal, clientHost);
  }

  private async incrementalAlterConfigsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return incrementalAlterConfigsApiResponse({
      errors: {
        invalidRequest,
        invalidTopic,
        unknownTopicOrPartition,
        notController,
        invalidConfig,
        kafkaStorageError,
        requestTimedOut,
        clusterAuthorizationFailed,
        topicAuthorizationFailed,
      },
      requireLogManager: () => this.requireLogManager(),
      requireControllerIsLeader: () => this.requireController().isLeader,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      isValidTopicName,
    }, apiVersion, body, principal, clientHost);
  }

  private createTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    return this.topicAdminResponseHandler.createTopicsResponse(
      apiVersion, body, principal, clientHost, clientId, quotaContext,
    );
  }

  private deleteTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    return this.topicAdminResponseHandler.deleteTopicsResponse(
      apiVersion, body, principal, clientHost, clientId, quotaContext,
    );
  }

  private deleteRecordsResponse(
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array | null> {
    return this.topicAdminResponseHandler.deleteRecordsResponse(
      apiVersion, body, signal, principal, clientHost,
    );
  }

  private createPartitionsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    return this.topicAdminResponseHandler.createPartitionsResponse(
      apiVersion, body, principal, clientHost, clientId, quotaContext,
    );
  }

  private produceResponse(
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return produceApiResponse(
      this.produceApiContext,
      apiVersion,
      body,
      signal,
      principal,
      clientHost,
      clientId,
      quotaContext,
    );
  }

  private async waitForHighWatermark(
    logManager: KafkaLogManager,
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return logManager.waitForHighWatermark(partitionLog, offset, timeoutMs, signal);
  }

  private logStartOffsetLowWatermark(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): bigint {
    const key = this.replicaPartitionKey(topic, partition, logManager);
    const replicaOffsets = this.replicaLogStartOffsets.get(key);
    const offsets = metadata.isr.map((replicaId) => replicaId === this.nodeId
      ? partitionLog.logStartOffset
      : replicaOffsets?.get(replicaId) ?? 0n);
    return offsets.reduce((minimum, offset) => offset < minimum ? offset : minimum,
      partitionLog.logStartOffset);
  }

  private replicaPartitionKey(topic: string, partition: number, logManager: KafkaLogManager): string {
    return `${logManager.getTopicId(topic) ?? topic}\\u0000${partition}`;
  }

  private async waitForLogStartOffset(
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    const currentMetadata = (): KafkaTopicPartitionMetadata =>
      logManager.getTopicPartitionMetadata(topic)[partition] ?? metadata;
    while (this.logStartOffsetLowWatermark(topic, partition, currentMetadata(), partitionLog, logManager) < offset) {
      if (signal.aborted) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      const generation = logManager.dataGeneration;
      if (this.logStartOffsetLowWatermark(topic, partition, currentMetadata(), partitionLog, logManager) >= offset) {
        return true;
      }
      await logManager.waitForDataAfter(generation, remainingMs, signal);
    }
    return true;
  }

  private startReplicaIsrRefresh(logManager: KafkaLogManager): void {
    if (this.closing || this.replicaIsrRefreshTimer) {
      return;
    }
    const refresh = (): void => {
      if (this.closing || this.replicaIsrRefreshTask) {
        return;
      }
      const task = this.refreshAllInSyncReplicas(logManager).catch((cause: unknown) => {
        brokerRequestDebug('replica ISR refresh failed: %O', cause);
      }).finally(() => {
        if (this.replicaIsrRefreshTask === task) {
          this.replicaIsrRefreshTask = undefined;
        }
      });
      this.replicaIsrRefreshTask = task;
    };
    refresh();
    const intervalMs = Math.max(1, Math.min(0x7fff_ffff, Math.floor(this.replicaLagTimeMaxMs / 2)));
    this.replicaIsrRefreshTimer = setInterval(refresh, intervalMs);
  }

  private async stopReplicaIsrRefresh(): Promise<void> {
    if (this.replicaIsrRefreshTimer) {
      clearInterval(this.replicaIsrRefreshTimer);
      this.replicaIsrRefreshTimer = undefined;
    }
    await this.replicaIsrRefreshTask;
  }

  private async refreshAllInSyncReplicas(logManager: KafkaLogManager): Promise<void> {
    const refreshes: Promise<void>[] = [];
    for (const topic of logManager.listTopics()) {
      const topicLogs = logManager.getTopic(topic.name) ?? [];
      const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
      for (let partition = 0; partition < topicLogs.length; partition += 1) {
        const log = topicLogs[partition];
        const metadata = topicMetadata[partition];
        if (log && metadata?.leaderId === this.nodeId) {
          refreshes.push(this.refreshInSyncReplicas(topic.name, partition, metadata, log, logManager));
        }
      }
    }
    await Promise.allSettled(refreshes);
  }

  private startDelegationTokenExpirySweep(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): void {
    if (this.delegationTokenSecretKey === undefined || this.closing || this.delegationTokenExpiryTimer) {
      return;
    }
    const sweep = (): void => {
      if (this.closing || !controller.isLeader || this.delegationTokenExpiryTask) {
        return;
      }
      const task = this.sweepExpiredDelegationTokens(logManager, controller).catch((cause: unknown) => {
        brokerRequestDebug('delegation token expiry sweep failed: %O', cause);
      }).finally(() => {
        if (this.delegationTokenExpiryTask === task) {
          this.delegationTokenExpiryTask = undefined;
        }
      });
      this.delegationTokenExpiryTask = task;
    };
    sweep();
    this.delegationTokenExpiryTimer = setInterval(sweep, this.delegationTokenExpiryCheckIntervalMs);
    this.delegationTokenExpiryTimer.unref();
  }

  private async sweepExpiredDelegationTokens(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<void> {
    while (!this.closing && controller.isLeader) {
      const batch = await this.serializeDelegationTokenMutation(async () => {
        if (this.closing || !controller.isLeader) {
          return { status: 'updated' as const, count: 0 };
        }
        const now = BigInt(Date.now());
        const expiredTokens = logManager.getDelegationTokens()
          .filter((token) => token.maxTimestamp < now || token.expirationTimestamp < now)
          .slice(0, 1_000);
        if (expiredTokens.length === 0) {
          return { status: 'updated' as const, count: 0 };
        }
        const status = await logManager.alterDelegationTokenRecords(expiredTokens.map(({ tokenId }) => ({
          type: 'remove-delegation-token' as const,
          tokenId,
        })));
        return { status, count: expiredTokens.length };
      });
      if (batch.status === 'timeout') {
        throw new KafkaProtocolError('Timed out committing expired delegation token records');
      }
      if (batch.count === 0) {
        return;
      }
    }
  }

  private async stopDelegationTokenExpirySweep(): Promise<void> {
    if (this.delegationTokenExpiryTimer) {
      clearInterval(this.delegationTokenExpiryTimer);
      this.delegationTokenExpiryTimer = undefined;
    }
    await this.delegationTokenExpiryTask;
  }

  private resetReplicaTrackingForLeaderEpoch(
    key: string,
    leaderEpoch: number,
    isr: readonly number[],
    now: number,
  ): void {
    if (this.partitionLeaderEpochs.get(key) === leaderEpoch) {
      return;
    }
    this.partitionLeaderEpochs.set(key, leaderEpoch);
    this.partitionFirstSeenAt.set(key, now);
    this.replicaFetchOffsets.delete(key);
    this.replicaFetchContactTimes.delete(key);
    this.replicaFetchLeaderEndOffsets.delete(key);
    const caughtUpTimes = new Map<number, number>();
    for (const replicaId of isr) {
      if (replicaId !== this.nodeId) {
        caughtUpTimes.set(replicaId, now);
      }
    }
    this.replicaLastCaughtUpTimes.set(key, caughtUpTimes);
  }

  private async recordFollowerFetch(
    topic: string,
    partition: number,
    replicaId: number,
    fetchOffset: bigint,
    logStartOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (replicaId === this.nodeId || !metadata.replicas.includes(replicaId)) {
      return;
    }
    const key = this.replicaPartitionKey(topic, partition, logManager);
    const fetchedAt = Date.now();
    const leaderEndOffset = partitionLog.logEndOffset;
    this.resetReplicaTrackingForLeaderEpoch(key, metadata.leaderEpoch, metadata.isr, fetchedAt);
    const previousFetchAt = this.replicaFetchContactTimes.get(key)?.get(replicaId) ?? 0;
    const previousLeaderEndOffset = this.replicaFetchLeaderEndOffsets.get(key)?.get(replicaId);
    const caughtUpTimes = this.replicaLastCaughtUpTimes.get(key) ?? new Map<number, number>();
    const previousCaughtUpAt = caughtUpTimes.get(replicaId) ?? 0;
    const caughtUpAt = fetchOffset >= leaderEndOffset
      ? Math.max(previousCaughtUpAt, fetchedAt)
      : previousLeaderEndOffset !== undefined && fetchOffset >= previousLeaderEndOffset
        ? Math.max(previousCaughtUpAt, previousFetchAt)
        : previousCaughtUpAt;
    let replicaOffsets = this.replicaFetchOffsets.get(key);
    if (!replicaOffsets) {
      replicaOffsets = new Map();
      this.replicaFetchOffsets.set(key, replicaOffsets);
    }
    replicaOffsets.set(replicaId, fetchOffset > leaderEndOffset
      ? leaderEndOffset
      : fetchOffset);
    caughtUpTimes.set(replicaId, caughtUpAt);
    this.replicaLastCaughtUpTimes.set(key, caughtUpTimes);
    let previousLeaderEndOffsets = this.replicaFetchLeaderEndOffsets.get(key);
    if (!previousLeaderEndOffsets) {
      previousLeaderEndOffsets = new Map();
      this.replicaFetchLeaderEndOffsets.set(key, previousLeaderEndOffsets);
    }
    previousLeaderEndOffsets.set(replicaId, leaderEndOffset);
    if (logStartOffset >= 0n && logStartOffset <= fetchOffset) {
      let replicaStartOffsets = this.replicaLogStartOffsets.get(key);
      if (!replicaStartOffsets) {
        replicaStartOffsets = new Map();
        this.replicaLogStartOffsets.set(key, replicaStartOffsets);
      }
      const previousLogStartOffset = replicaStartOffsets.get(replicaId);
      if (previousLogStartOffset === undefined || logStartOffset > previousLogStartOffset) {
        replicaStartOffsets.set(replicaId, logStartOffset);
        logManager.notifyRecordsAppended();
      }
    }
    let replicaContactTimes = this.replicaFetchContactTimes.get(key);
    if (!replicaContactTimes) {
      replicaContactTimes = new Map();
      this.replicaFetchContactTimes.set(key, replicaContactTimes);
    }
    replicaContactTimes.set(replicaId, fetchedAt);
    const offsets = metadata.isr.map((brokerId) => brokerId === this.nodeId
      ? partitionLog.logEndOffset
      : replicaOffsets?.get(brokerId) ?? 0n);
    const now = Date.now();
    for (const replicaId of metadata.replicas) {
      if (metadata.isr.includes(replicaId) ||
        !this.canReplicaRejoinIsr(replicaId, key, metadata, partitionLog, logManager, now)) {
        continue;
      }
      const fetchOffset = replicaOffsets?.get(replicaId);
      if (fetchOffset !== undefined) {
        offsets.push(fetchOffset);
      }
    }
    const highWatermark = offsets.reduce((minimum, offset) => offset < minimum ? offset : minimum);
    const configuredMinimumIsr = Number(logManager.getTopicConfigValues(topic)
      .get('min.insync.replicas') ?? this.minInSyncReplicas);
    const minimumIsr = Math.min(configuredMinimumIsr, metadata.replicas.length);
    if (metadata.isr.length >= minimumIsr && highWatermark > partitionLog.highWatermark) {
      await partitionLog.advanceHighWatermark(highWatermark);
      logManager.notifyRecordsAppended();
    }
    await this.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager);
  }

  private async refreshInSyncReplicas(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (metadata.leaderId !== this.nodeId) {
      return;
    }
    const key = this.replicaPartitionKey(topic, partition, logManager);
    const now = Date.now();
    this.resetReplicaTrackingForLeaderEpoch(key, metadata.leaderEpoch, metadata.isr, now);
    const currentTask = this.partitionIsrUpdateTasks.get(key);
    if (currentTask) {
      await currentTask;
      return;
    }
    const firstSeenAt = this.partitionFirstSeenAt.get(key) ?? now;
    this.partitionFirstSeenAt.set(key, firstSeenAt);
    const offsets = this.replicaFetchOffsets.get(key);
    const caughtUpTimes = this.replicaLastCaughtUpTimes.get(key);
    const desired = new Set<number>([this.nodeId]);
    for (const replicaId of metadata.isr) {
      if (replicaId === this.nodeId) {
        continue;
      }
      const fetchOffset = offsets?.get(replicaId);
      const currentlyCaughtUp = fetchOffset !== undefined && fetchOffset >= partitionLog.logEndOffset;
      const lastCaughtUpAt = caughtUpTimes?.get(replicaId) ?? firstSeenAt;
      if (currentlyCaughtUp || now - lastCaughtUpAt <= this.replicaLagTimeMaxMs) {
        desired.add(replicaId);
      }
    }
    for (const replicaId of metadata.replicas) {
      if (desired.has(replicaId)) {
        continue;
      }
      const fetchOffset = offsets?.get(replicaId);
      if (fetchOffset !== undefined && fetchOffset >= partitionLog.highWatermark &&
        this.canReplicaRejoinIsr(replicaId, key, metadata, partitionLog, logManager, now)) {
        desired.add(replicaId);
      }
    }
    const newIsr = metadata.replicas.filter((replicaId) => desired.has(replicaId));
    if (newIsr.length === 0 ||
      newIsr.length === metadata.isr.length && newIsr.every((replicaId, index) => replicaId === metadata.isr[index])) {
      return;
    }
    const topicId = logManager.getTopicId(topic);
    if (!topicId) {
      return;
    }
    const task = this.submitInSyncReplicaChange(topic, topicId, partition, metadata, newIsr, logManager)
      .catch(() => undefined);
    this.partitionIsrUpdateTasks.set(key, task);
    try {
      await task;
    } finally {
      if (this.partitionIsrUpdateTasks.get(key) === task) {
        this.partitionIsrUpdateTasks.delete(key);
      }
    }
  }

  private canReplicaRejoinIsr(
    replicaId: number,
    key: string,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    now: number,
  ): boolean {
    if (metadata.isr.includes(replicaId) || metadata.removingReplicas?.includes(replicaId)) {
      return false;
    }
    const registration = logManager.getBrokerRegistration(replicaId);
    if (!registration || registration.fenced || registration.inControlledShutdown) {
      return false;
    }
    const fetchOffset = this.replicaFetchOffsets.get(key)?.get(replicaId);
    const lastContactAt = this.replicaFetchContactTimes.get(key)?.get(replicaId);
    const lastCaughtUpAt = this.replicaLastCaughtUpTimes.get(key)?.get(replicaId);
    if (fetchOffset === undefined || lastContactAt === undefined ||
      now - lastContactAt > this.replicaLagTimeMaxMs || lastCaughtUpAt === undefined ||
      now - lastCaughtUpAt > this.replicaLagTimeMaxMs) {
      return false;
    }
    const currentLeaderEpochStartOffset = metadata.leaderEpoch > 0
      ? partitionLog.endOffsetForLeaderEpoch(metadata.leaderEpoch - 1, metadata.leaderEpoch)?.endOffset
      : undefined;
    return fetchOffset >= (currentLeaderEpochStartOffset ?? partitionLog.logStartOffset);
  }

  private brokerLifecycleEndpoints(
    controller: KafkaRaftController,
    logManager: KafkaLogManager,
  ): readonly { readonly name: string; readonly host: string; readonly port: number }[] {
    return getBrokerLifecycleEndpoints(controller, logManager);
  }

  private registerBrokerWithController(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<{ readonly brokerEpoch: bigint }> {
    return this.brokerLifecycle.registerBrokerWithController(logManager, controller);
  }

  private sendBrokerHeartbeat(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    wantFence?: boolean,
    wantShutDown?: boolean,
  ): Promise<KafkaBrokerHeartbeatResponse | undefined> {
    return this.brokerLifecycle.sendBrokerHeartbeat(logManager, controller, wantFence, wantShutDown);
  }

  private waitForBrokerUnfenced(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void> {
    return this.brokerLifecycle.waitForBrokerUnfenced(logManager, controller);
  }

  private startBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): void {
    this.brokerLifecycle.startBrokerHeartbeats(logManager, controller);
  }

  private runBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void> {
    return this.brokerLifecycle.runBrokerHeartbeats(logManager, controller);
  }

  private stopBrokerLifecycle(): Promise<void> {
    return this.brokerLifecycle.stopBrokerLifecycle(this.logManager, this.controller);
  }

  private stopBrokerHeartbeats(): Promise<void> {
    return this.brokerLifecycle.stopBrokerHeartbeats();
  }

  private setBrokerFenced(fenced: boolean): void {
    this.brokerLifecycle.setBrokerFenced(fenced);
  }

  private async allocateProducerIdRange(): Promise<{ readonly producerIdStart: bigint; readonly producerIdLen: number }> {
    const controller = this.requireController();
    const endpoint = controller.leaderEndpoint;
    const brokerEpoch = this.brokerEpochValue;
    if (!endpoint || brokerEpoch === undefined) {
      throw new KafkaProtocolError('Kafka controller or registered broker epoch is not available');
    }
    const response = await new KafkaRaftPeerClient({
      endpoint,
      requestTimeoutMs: 35_000,
      ...(this.controllerTls === undefined ? {} : { tls: this.controllerTls }),
    }).allocateProducerIds(this.nodeId, brokerEpoch);
    if (response.errorCode !== 0) {
      throw new KafkaBrokerError(
        response.errorCode,
        `Kafka controller could not allocate producer IDs for broker ${this.nodeId}`,
      );
    }
    return { producerIdStart: response.producerIdStart, producerIdLen: response.producerIdLen };
  }

  private async submitInSyncReplicaChange(
    topic: string,
    topicId: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    newIsr: readonly number[],
    logManager: KafkaLogManager,
  ): Promise<void> {
    const controller = this.requireController();
    const identity = logManager.storageIdentity;
    const leader = identity.controllerVoters.find((voter) => voter.nodeId === controller.leaderId);
    const endpoint = leader?.endpoints.find(({ name }) => name === identity.controllerEndpoint.name);
    if (!endpoint) {
      return;
    }
    const currentRecord = logManager.getPartitionRecord(topicId, partition);
    if (!currentRecord) {
      return;
    }
    const response = await new KafkaRaftPeerClient({
      endpoint,
      requestTimeoutMs: 5_000,
      ...(this.controllerTls === undefined ? {} : { tls: this.controllerTls }),
    }).alterPartition({
      brokerId: this.nodeId,
      brokerEpoch: this.brokerEpochValue ?? -1n,
      topics: [{
        topicId,
        partitions: [{
          partitionIndex: partition,
          leaderEpoch: metadata.leaderEpoch,
          newIsr,
          leaderRecoveryState: currentRecord.leaderRecoveryState,
          partitionEpoch: currentRecord.partitionEpoch,
        }],
      }],
    });
    const result = response.topics.find((topic) => topic.topicId === topicId)?.partitions
      .find((current) => current.partitionIndex === partition);
    if (response.errorCode !== 0 || result?.errorCode !== 0) {
      return;
    }
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      const current = logManager.getTopicPartitionMetadata(topic)[partition];
      if (current && current.isr.length === result.isr.length &&
        current.isr.every((replicaId, index) => replicaId === result.isr[index]) &&
        current.leaderEpoch === result.leaderEpoch) {
        return;
      }
      const generation = logManager.dataGeneration;
      await logManager.waitForDataAfter(generation, Math.max(0, deadline - Date.now()));
    }
  }

  private fetchResponse(
    body: Uint8Array,
    signal: AbortSignal,
    apiVersion: number,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return fetchApiResponse(
      this.fetchApiContext,
      body,
      signal,
      apiVersion,
      principal,
      clientHost,
      clientId,
      quotaContext,
    );
  }

  private fetchResponseDataBytesLimit(): number {
    return Math.max(0, Math.min(this.maxResponseBytes, defaultEncodedResponseBytes) - fetchResponseHeadroomBytes);
  }

  private fetchResponseReservationBytes(): number {
    return Math.min(this.maxResponseBytes, defaultEncodedResponseBytes) * 2;
  }

  private offsetForLeaderEpochResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const logManager = this.requireLogManager();
    const request = decodeOffsetForLeaderEpochRequest(apiVersion, body);
    const clusterAuthorized = this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.clusterAction,
    );
    const topicAuthorization = new Map<string, boolean>();
    if (!clusterAuthorized) {
      for (const topic of request.topics) {
        if (!topicAuthorization.has(topic.name)) {
          topicAuthorization.set(topic.name, this.isAuthorized(
            principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topic.name,
            kafkaAclOperations.describe,
          ));
        }
      }
    }
    const responseTopic = (topicName: string, partitions: KafkaOffsetForLeaderEpochResponseTopic['partitions']):
      KafkaOffsetForLeaderEpochResponseTopic => ({ name: topicName, partitions });
    const topics: KafkaOffsetForLeaderEpochResponseTopic[] = request.topics.map((topic) => {
      const topicLogs = logManager.getTopic(topic.name);
      const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
      const partitions = topic.partitions.map((partition) => {
        const emptyResponse = (errorCode: number) => ({
          partitionIndex: partition.partitionIndex,
          errorCode,
          leaderEpoch: -1,
          endOffset: -1n,
        });
        if (!clusterAuthorized && !topicAuthorization.get(topic.name)) {
          return emptyResponse(topicAuthorizationFailed);
        }
        const metadata = topicMetadata[partition.partitionIndex];
        if (!metadata) {
          return emptyResponse(unknownTopicOrPartition);
        }
        if (!metadata.replicas.includes(this.nodeId)) {
          return emptyResponse(notLeaderOrFollower);
        }
        const log = topicLogs?.[partition.partitionIndex];
        if (!log) {
          return emptyResponse(kafkaStorageError);
        }
        const requestedCurrentLeaderEpoch = partition.currentLeaderEpoch ?? -1;
        if (requestedCurrentLeaderEpoch >= 0 && requestedCurrentLeaderEpoch < metadata.leaderEpoch) {
          return emptyResponse(fencedLeaderEpoch);
        }
        if (requestedCurrentLeaderEpoch > metadata.leaderEpoch) {
          return emptyResponse(unknownLeaderEpoch);
        }
        if (metadata.leaderId !== this.nodeId) {
          return emptyResponse(notLeaderOrFollower);
        }
        const epochEndOffset = log.endOffsetForLeaderEpoch(partition.leaderEpoch, metadata.leaderEpoch);
        return {
          partitionIndex: partition.partitionIndex,
          errorCode: 0,
          leaderEpoch: epochEndOffset?.epoch ?? -1,
          endOffset: epochEndOffset?.endOffset ?? -1n,
        };
      });
      return responseTopic(topic.name, partitions);
    });
    return encodeOffsetForLeaderEpochResponse(apiVersion, { throttleTimeMs: 0, topics });
  }

  private async alterShareGroupOffsetsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const request = decodeAlterShareGroupOffsetsRequest(apiVersion, body);
    if (!this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.group,
      request.groupId,
      kafkaAclOperations.read,
    )) {
      return encodeAlterShareGroupOffsetsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: groupAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to read this share group.',
        responses: [],
      });
    }

    const logManager = this.requireLogManager();
    const unauthorized = new Map<string, KafkaAlterShareGroupOffsetsResponse['responses'][number]>();
    const authorizedTopics = [] as typeof request.topics[number][];
    for (const topic of request.topics) {
      const topicId = logManager.getTopicId(topic.topicName) ?? ZERO_TOPIC_ID;
      const topicErrorCode = !this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.topicName,
        kafkaAclOperations.read,
      ) ? topicAuthorizationFailed : topicId === ZERO_TOPIC_ID ? unknownTopicOrPartition : 0;
      if (topicErrorCode !== 0) {
        unauthorized.set(topic.topicName, {
          topicName: topic.topicName,
          topicId,
          partitions: topic.partitions.map((partition) => ({
            partitionIndex: partition.partitionIndex,
            errorCode: topicErrorCode,
            errorMessage: null,
          })),
        });
      } else {
        authorizedTopics.push(topic);
      }
    }

    const response = await this.requireGroupCoordinator().alterShareGroupOffsets({
      groupId: request.groupId,
      topics: authorizedTopics,
    });
    if (response.errorCode !== 0) {
      return encodeAlterShareGroupOffsetsResponse(apiVersion, response);
    }
    const coordinatorResponses = new Map(response.responses.map((topic) => [topic.topicName, topic]));
    const responses = request.topics.map((topic) => unauthorized.get(topic.topicName) ??
      coordinatorResponses.get(topic.topicName) ?? {
        topicName: topic.topicName,
        topicId: logManager.getTopicId(topic.topicName) ?? ZERO_TOPIC_ID,
        partitions: topic.partitions.map((partition) => ({
          partitionIndex: partition.partitionIndex,
          errorCode: coordinatorNotAvailable,
          errorMessage: null,
        })),
      });
    return encodeAlterShareGroupOffsetsResponse(apiVersion, { ...response, responses });
  }

  private async deleteShareGroupOffsetsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const request = decodeDeleteShareGroupOffsetsRequest(apiVersion, body);
    if (!this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.group,
      request.groupId,
      kafkaAclOperations.delete,
    )) {
      return encodeDeleteShareGroupOffsetsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: groupAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to delete this share group.',
        responses: [],
      });
    }

    const logManager = this.requireLogManager();
    const unauthorized = new Map<string, KafkaDeleteShareGroupOffsetsResponse['responses'][number]>();
    const authorizedTopics = [] as typeof request.topics[number][];
    for (const topic of request.topics) {
      if (!this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.topicName,
        kafkaAclOperations.read,
      )) {
        unauthorized.set(topic.topicName, {
          topicName: topic.topicName,
          topicId: logManager.getTopicId(topic.topicName) ?? ZERO_TOPIC_ID,
          errorCode: topicAuthorizationFailed,
          errorMessage: null,
        });
      } else {
        authorizedTopics.push(topic);
      }
    }

    const response = await this.requireGroupCoordinator().deleteShareGroupOffsets({
      groupId: request.groupId,
      topics: authorizedTopics,
    });
    if (response.errorCode !== 0) {
      return encodeDeleteShareGroupOffsetsResponse(apiVersion, response);
    }
    const coordinatorResponses = new Map(response.responses.map((topic) => [topic.topicName, topic]));
    const responses = request.topics.map((topic) => unauthorized.get(topic.topicName) ??
      coordinatorResponses.get(topic.topicName) ?? {
        topicName: topic.topicName,
        topicId: logManager.getTopicId(topic.topicName) ?? ZERO_TOPIC_ID,
        errorCode: coordinatorNotAvailable,
        errorMessage: null,
      });
    return encodeDeleteShareGroupOffsetsResponse(apiVersion, { ...response, responses });
  }

  private describeShareGroupOffsetsResponse(
    apiVersion: number,
    groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[],
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const coordinator = this.requireGroupCoordinator();
    return describeShareGroupOffsetsApiResponse({
      zeroTopicId: ZERO_TOPIC_ID,
      logManager,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      shareGroupInitializedPartitions: (groupId) => coordinator.shareGroupInitializedPartitions(groupId),
      readStateSummary: (groupId, topics) => this.createShareStateClient().readStateSummary(groupId, topics),
      latestShareGroupPartitionOffsets: (requests) => this.latestShareGroupPartitionOffsets(requests),
    }, apiVersion, groups, principal, clientHost);
  }

  private async latestShareGroupPartitionOffsets(
    requests: readonly KafkaShareGroupPartitionOffsetRequest[],
  ): Promise<Map<string, { readonly errorCode: number; readonly offset: bigint }>> {
    const logManager = this.requireLogManager();
    const results = new Map<string, { readonly errorCode: number; readonly offset: bigint }>();
    const remote = new Map<number, {
      readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number };
      readonly topics: Map<string, { partitionIndex: number; leaderEpoch: number }[]>;
    }>();
    for (const request of requests) {
      const key = shareOffsetIdentityKey(logManager.getTopicId(request.topicName) ?? ZERO_TOPIC_ID, request.partitionIndex);
      const metadata = logManager.getTopicPartitionMetadata(request.topicName)[request.partitionIndex];
      if (!metadata) {
        results.set(key, { errorCode: unknownTopicOrPartition, offset: -1n });
        continue;
      }
      if (metadata.leaderId < 0) {
        results.set(key, { errorCode: leaderNotAvailable, offset: -1n });
        continue;
      }
      if (metadata.leaderId === this.nodeId) {
        const log = logManager.getTopic(request.topicName)?.[request.partitionIndex];
        results.set(key, log
          ? { errorCode: 0, offset: log.highWatermark }
          : { errorCode: kafkaStorageError, offset: -1n });
        continue;
      }
      const broker = this.brokerAddresses().find((candidate) => candidate.nodeId === metadata.leaderId);
      if (!broker) {
        results.set(key, { errorCode: coordinatorNotAvailable, offset: -1n });
        continue;
      }
      let target = remote.get(broker.nodeId);
      if (!target) {
        target = { broker, topics: new Map() };
        remote.set(broker.nodeId, target);
      }
      const partitions = target.topics.get(request.topicName) ?? [];
      partitions.push({ partitionIndex: request.partitionIndex, leaderEpoch: request.leaderEpoch });
      target.topics.set(request.topicName, partitions);
    }
    await Promise.all([...remote.values()].map(async ({ broker, topics }) => {
      const requested = [...topics].flatMap(([topicName, partitions]) => partitions.map((partition) => ({
        topicName,
        partitionIndex: partition.partitionIndex,
      })));
      try {
        const body = encodeListOffsetsRequest(6, {
          replicaId: -1,
          isolationLevel: 0,
          topics: [...topics].map(([name, partitions]) => ({
            name,
            partitions: partitions.map((partition) => ({
              partitionIndex: partition.partitionIndex,
              currentLeaderEpoch: partition.leaderEpoch,
              timestamp: listOffsetsLatestTimestamp,
            })),
          })),
        });
        const responseBody = await this.forwardBrokerRequest(listOffsetsApiKey, 6, body, broker);
        const response = decodeListOffsetsResponse(6, responseBody);
        for (const topic of response.topics) {
          const topicId = logManager.getTopicId(topic.name) ?? ZERO_TOPIC_ID;
          for (const partition of topic.partitions) {
            results.set(shareOffsetIdentityKey(topicId, partition.partitionIndex), {
              errorCode: partition.errorCode,
              offset: partition.offset,
            });
          }
        }
        for (const item of requested) {
          const key = shareOffsetIdentityKey(logManager.getTopicId(item.topicName) ?? ZERO_TOPIC_ID, item.partitionIndex);
          if (!results.has(key)) {
            results.set(key, { errorCode: coordinatorNotAvailable, offset: -1n });
          }
        }
      } catch {
        for (const item of requested) {
          results.set(shareOffsetIdentityKey(
            logManager.getTopicId(item.topicName) ?? ZERO_TOPIC_ID,
            item.partitionIndex,
          ), { errorCode: coordinatorNotAvailable, offset: -1n });
        }
      }
    }));
    return results;
  }

  private listOffsetsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return listOffsetsApiResponse(
      {
        nodeId: this.nodeId,
        logManager: this.requireLogManager(),
        isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
          this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      },
      apiVersion,
      body,
      principal,
      clientHost,
    );
  }

  private brokerAddresses(): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    const address = this.server?.address();
    const localPort = address && typeof address !== 'string' ? address.port : this.port;
    return this.brokers.map((broker) => ({
      ...broker,
      port: broker.nodeId === this.nodeId && (broker.port === 0 || this.port === 0) ? localPort : broker.port,
    }));
  }

  private findGroupCoordinator(
    groupId: string,
  ): { readonly errorCode: number; readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number } } {
    const brokers = this.brokerAddresses();
    const fallbackBroker = brokers.find(({ nodeId }) => nodeId === this.nodeId) ?? brokers[0];
    if (!fallbackBroker) {
      throw new KafkaProtocolError('Kafka group coordinator has no configured broker address');
    }
    if (groupId.length === 0) {
      return { errorCode: invalidGroupId, broker: fallbackBroker };
    }
    const groupCoordinator = this.requireGroupCoordinator();
    const partitionIndex = groupCoordinator.partitionForGroup(groupId);
    const partition = this.requireLogManager()
      .getTopicPartitionMetadata('__consumer_offsets')[partitionIndex];
    if (!partition || partition.leaderId < 0) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    const broker = brokers.find(({ nodeId }) => nodeId === partition.leaderId);
    if (!broker) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    return { errorCode: 0, broker };
  }

  private async ensureTransactionPartition(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
  ): Promise<number> {
    const coordinator = this.findTransactionCoordinator(transactionalId);
    if (coordinator.errorCode !== 0) {
      return coordinator.errorCode;
    }
    const transactionPartition = [{ topic, partition }];
    if (coordinator.broker.nodeId === this.nodeId) {
      return this.requireTransactionManager().addPartitions(
        transactionalId,
        producerId,
        producerEpoch,
        transactionPartition,
      );
    }

    const apiVersion = addPartitionsToTxnApiMaxVersion;
    try {
      const body = encodeAddPartitionsToTxnRequest(apiVersion, {
        transactionalId,
        producerId,
        producerEpoch,
        topics: [{ name: topic, partitions: [partition] }],
      });
      const responseBody = await this.forwardBrokerRequest(
        addPartitionsToTxnApiKey,
        apiVersion,
        body,
        coordinator.broker,
      );
      const response = decodeAddPartitionsToTxnResponse(apiVersion, responseBody);
      return response.topics.find((result) => result.name === topic)?.partitions
        .find((result) => result.partitionIndex === partition)?.errorCode ?? coordinatorNotAvailable;
    } catch (cause) {
      if (cause instanceof KafkaBrokerError) {
        return cause.errorCode;
      }
      brokerRequestDebug('implicit transaction partition registration failed: %O', cause);
      return coordinatorNotAvailable;
    }
  }

  private findTransactionCoordinator(
    transactionalId: string,
  ): { readonly errorCode: number; readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number } } {
    const brokers = this.brokerAddresses();
    const fallbackBroker = brokers.find(({ nodeId }) => nodeId === this.nodeId) ?? brokers[0];
    if (!fallbackBroker) {
      throw new KafkaProtocolError('Kafka transaction coordinator has no configured broker address');
    }
    if (transactionalId.length === 0) {
      return { errorCode: invalidRequest, broker: fallbackBroker };
    }
    const partitions = this.requireLogManager().getTopicPartitionMetadata('__transaction_state');
    if (partitions.length === 0) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    const partitionIndex = transactionStatePartition(transactionalId, partitions.length);
    const partition = partitions.find(({ partition }) => partition === partitionIndex);
    if (!partition || partition.leaderId < 0 || partition.leaderEpoch === undefined) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    const broker = brokers.find(({ nodeId }) => nodeId === partition.leaderId);
    if (!broker) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    return { errorCode: 0, broker };
  }

  private brokerMetadata(): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    return this.brokerAddresses();
  }

  private isAuthorized(
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ): boolean {
    if (!this.aclAuthorizer) {
      return true;
    }
    return this.aclAuthorizer.authorize(
      this.requireLogManager().getAcls(),
      principal,
      clientHost,
      resourceType,
      resourceName,
      operation,
    );
  }

  private isAuthorizedByResourceType(
    principal: string,
    clientHost: string,
    resourceType: number,
    operation: number,
  ): boolean {
    if (!this.aclAuthorizer) {
      return true;
    }
    return this.aclAuthorizer.authorizeByResourceType(
      this.requireLogManager().getAcls(),
      principal,
      clientHost,
      resourceType,
      operation,
    );
  }

  private async writeTransactionMarkers(
    logManager: KafkaLogManager,
    request: KafkaTransactionMarkerDispatch,
  ): Promise<void> {
    const transactionState = logManager.getTopic('__transaction_state');
    if (!transactionState || transactionState.length === 0) {
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction state coordinator is not available');
    }
    const statePartition = transactionStatePartition(request.transactionalId, transactionState.length);
    const coordinator = logManager.getTopicPartitionMetadata('__transaction_state')[statePartition];
    if (!coordinator || coordinator.leaderId !== this.nodeId ||
      coordinator.leaderEpoch !== request.coordinatorEpoch) {
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction coordinator leadership changed before marker delivery');
    }

    const partitionsByLeader = new Map<number, Map<string, Set<number>>>();
    for (const partition of request.partitions) {
      const metadata = logManager.getTopicPartitionMetadata(partition.topic)[partition.partition];
      if (!metadata) {
        throw new KafkaProduceError(unknownTopicOrPartition,
          `Kafka transaction partition ${partition.topic}-${partition.partition} does not exist`);
      }
      if (metadata.leaderId < 0) {
        throw new KafkaProduceError(leaderNotAvailable,
          `Kafka transaction partition ${partition.topic}-${partition.partition} has no leader`);
      }
      let topics = partitionsByLeader.get(metadata.leaderId);
      if (!topics) {
        topics = new Map();
        partitionsByLeader.set(metadata.leaderId, topics);
      }
      let partitions = topics.get(partition.topic);
      if (!partitions) {
        partitions = new Set();
        topics.set(partition.topic, partitions);
      }
      partitions.add(partition.partition);
    }

    const brokerById = new Map(this.brokerAddresses().map((broker) => [broker.nodeId, broker]));
    const routeResults = await Promise.allSettled([...partitionsByLeader].map(async ([leaderId, groupedTopics]) => {
      const marker: KafkaWriteTxnMarkersMarker = {
        producerId: request.producerId,
        producerEpoch: request.producerEpoch,
        committed: request.committed,
        coordinatorEpoch: request.coordinatorEpoch,
        transactionVersion: request.transactionVersion,
        topics: [...groupedTopics].map(([name, partitions]) => ({ name, partitions: [...partitions] })),
      };
      if (leaderId === this.nodeId) {
        const brokerPrincipal = this.options.interBrokerPrincipal ??
          (this.options.interBrokerSasl && 'username' in this.options.interBrokerSasl
            ? `User:${this.options.interBrokerSasl.username}`
            : 'User:ANONYMOUS');
        const clusterActionAuthorized = this.isAuthorized(
          brokerPrincipal,
          '127.0.0.1',
          kafkaAclResourceTypes.cluster,
          clusterResourceName,
          kafkaAclOperations.alter,
        ) || this.isAuthorized(
          brokerPrincipal,
          '127.0.0.1',
          kafkaAclResourceTypes.cluster,
          clusterResourceName,
          kafkaAclOperations.clusterAction,
        );
        if (!clusterActionAuthorized) {
          throw new KafkaProduceError(clusterAuthorizationFailed,
            'Kafka broker is not authorized to write transaction markers');
        }
        const results = await this.appendTransactionMarkerPartitions(logManager, marker);
        this.assertTransactionMarkerResults(marker, results);
        return;
      }
      const broker = brokerById.get(leaderId);
      if (!broker) {
        throw new KafkaProduceError(brokerNotAvailable,
          `Kafka transaction partition leader ${leaderId} is not available`);
      }
      await this.sendTransactionMarkersToBroker(broker, marker);
    }));
    const failedRoute = routeResults.find((result) => result.status === 'rejected');
    if (failedRoute?.status === 'rejected') {
      const cause = failedRoute.reason;
      if (cause instanceof KafkaProduceError) {
        throw cause;
      }
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction markers could not be delivered', undefined, undefined);
    }
  }

  private async appendTransactionMarkerPartitions(
    logManager: KafkaLogManager,
    marker: KafkaWriteTxnMarkersMarker,
    signal = AbortSignal.timeout(30_000),
  ): Promise<readonly KafkaWriteTxnMarkersResultTopic[]> {
    return Promise.all(marker.topics.map(async (topic) => ({
      name: topic.name,
      partitions: await Promise.all(topic.partitions.map(async (partitionIndex) => {
        const metadata = logManager.getTopicPartitionMetadata(topic.name)[partitionIndex];
        if (!metadata) {
          return { partitionIndex, errorCode: unknownTopicOrPartition };
        }
        if (metadata.leaderId < 0 || metadata.leaderEpoch === undefined) {
          return { partitionIndex, errorCode: leaderNotAvailable };
        }
        if (metadata.leaderId !== this.nodeId) {
          return { partitionIndex, errorCode: notLeaderOrFollower };
        }
        const log = logManager.getTopic(topic.name)?.[partitionIndex];
        if (!log) {
          return { partitionIndex, errorCode: unknownTopicOrPartition };
        }
        try {
          const recordSet = encodeKafkaTransactionMarkerBatch({
            producerId: marker.producerId,
            producerEpoch: marker.producerEpoch,
            committed: marker.committed,
            coordinatorEpoch: marker.coordinatorEpoch,
            partitionLeaderEpoch: metadata.leaderEpoch,
            maxBytes: this.maxBatchBytes,
          });
          const markerEndOffset = (await log.appendTransactionMarker(
            recordSet,
            marker.producerId,
            marker.producerEpoch,
            marker.committed,
            metadata.leaderEpoch,
            marker.transactionVersion ?? 0,
          )) + 1n;
          logManager.notifyRecordsAppended();
          const replicated = await this.waitForHighWatermark(
            logManager,
            log,
            markerEndOffset,
            30_000,
            signal,
          );
          return { partitionIndex, errorCode: replicated ? 0 : requestTimedOut };
        } catch (cause) {
          return {
            partitionIndex,
            errorCode: cause instanceof KafkaProduceError ? cause.errorCode : kafkaStorageError,
          };
        }
      })),
    })));
  }

  private assertTransactionMarkerResults(
    marker: KafkaWriteTxnMarkersMarker,
    results: readonly KafkaWriteTxnMarkersResultTopic[],
  ): void {
    for (const topic of marker.topics) {
      const resultTopic = results.find(({ name }) => name === topic.name);
      for (const partitionIndex of topic.partitions) {
        const resultPartition = resultTopic?.partitions.find((partition) =>
          partition.partitionIndex === partitionIndex);
        if (!resultPartition) {
          throw new KafkaProduceError(coordinatorNotAvailable,
            `Kafka transaction marker response omitted ${topic.name}-${partitionIndex}`);
        }
        if (resultPartition.errorCode !== 0) {
          throw new KafkaProduceError(resultPartition.errorCode,
            `Kafka transaction marker append failed for ${topic.name}-${partitionIndex}`);
        }
      }
    }
  }

  private async sendTransactionMarkersToBroker(
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
    marker: KafkaWriteTxnMarkersMarker,
  ): Promise<void> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-typescript-txn-marker-${this.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.options.interBrokerSasl);
      const response = await connection.request({
        apiKey: writeTxnMarkersApiKey,
        apiVersion: writeTxnMarkersApiMaxVersion,
        body: encodeWriteTxnMarkersRequest(writeTxnMarkersApiMaxVersion, { markers: [marker] }),
        requestHeaderVersion: requestHeaderVersionForApi(writeTxnMarkersApiKey, writeTxnMarkersApiMaxVersion),
        responseHeaderVersion: responseHeaderVersionForApi(writeTxnMarkersApiKey, writeTxnMarkersApiMaxVersion),
      });
      const decoded = decodeWriteTxnMarkersResponse(writeTxnMarkersApiMaxVersion, response.body);
      const markerResult = decoded.markers.find((result) => result.producerId === marker.producerId);
      if (!markerResult) {
        throw new KafkaProduceError(coordinatorNotAvailable,
          'Kafka WriteTxnMarkers response omitted its producer result');
      }
      this.assertTransactionMarkerResults(marker, markerResult.topics);
    } catch (cause) {
      if (cause instanceof KafkaProduceError) {
        throw cause;
      }
      throw new KafkaProduceError(brokerNotAvailable,
        `Kafka transaction marker delivery to broker ${broker.nodeId} failed`, undefined, undefined);
    } finally {
      connection.close();
    }
  }

  private requireLogManager(): KafkaLogManager {
    if (!this.logManager) {
      throw new KafkaProtocolError('Kafka broker is not started');
    }
    return this.logManager;
  }

  private requireProducerIdManager(): KafkaProducerIdManager {
    if (!this.producerIdManager) {
      throw new KafkaProtocolError('Kafka producer ID manager is not available');
    }
    return this.producerIdManager;
  }

  private requireTransactionManager(): KafkaTransactionManager {
    if (!this.transactionManager) {
      throw new KafkaProtocolError('Kafka transaction manager is not available');
    }
    return this.transactionManager;
  }

  private requireShareStateManager(): KafkaShareStateManager {
    if (!this.shareStateManager) {
      throw new KafkaProtocolError('Kafka share state manager is not available');
    }
    return this.shareStateManager;
  }

  private requireShareFetchManager(): KafkaShareFetchManager {
    if (!this.shareFetchManager) {
      throw new KafkaProtocolError('Kafka share fetch manager is not available');
    }
    return this.shareFetchManager;
  }

  private createShareStateClient(): KafkaShareStateClient {
    const groupCoordinator = this.requireGroupCoordinator();
    return new KafkaShareStateClient(
      this.nodeId,
      this.requireShareStateManager(),
      () => this.brokerAddresses(),
      () => groupCoordinator.findCoordinator('').broker,
      this.brokerTls,
      this.options.interBrokerSasl,
    );
  }

  private requireController(): KafkaRaftController {
    if (!this.controller) {
      throw new KafkaProtocolError('Kafka controller is not started');
    }
    return this.controller;
  }

  private requireGroupCoordinator(): KafkaGroupCoordinator {
    if (!this.groupCoordinator) {
      throw new KafkaProtocolError('Kafka group coordinator is not started');
    }
    return this.groupCoordinator;
  }
}

async function listen(server: Server, port: number, host: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const onError = (error: Error): void => {
      server.off('listening', onListening);
      reject(error);
    };
    const onListening = (): void => {
      server.off('error', onError);
      resolve();
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(port, host);
  });
}

async function closeListeningServer(server: Server | undefined): Promise<void> {
  if (!server?.listening) {
    return;
  }
  await new Promise<void>((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
}







function validateServerTlsOptions(listener: string, options: KafkaBrokerTlsOptions | undefined): void {
  if (options !== undefined && options.pfx === undefined &&
    (options.key === undefined || options.cert === undefined)) {
    throw new KafkaProtocolError(`${listener} TLS requires a certificate and private key or a PFX`);
  }
}

function clientTlsOptions(options: KafkaBrokerTlsOptions | undefined): KafkaTLSOptions | undefined {
  if (options === undefined) {
    return undefined;
  }
  const tls: KafkaTLSOptions = {};
  if (options.ca !== undefined) tls.ca = options.ca;
  if (options.cert !== undefined) tls.cert = options.cert;
  if (options.key !== undefined) tls.key = options.key;
  if (options.pfx !== undefined) tls.pfx = options.pfx;
  if (options.passphrase !== undefined) tls.passphrase = options.passphrase;
  if (options.crl !== undefined) tls.crl = options.crl;
  if (options.ciphers !== undefined) tls.ciphers = options.ciphers;
  if (options.dhparam !== undefined) tls.dhparam = options.dhparam;
  if (options.ecdhCurve !== undefined) tls.ecdhCurve = options.ecdhCurve;
  if (options.secureOptions !== undefined) tls.secureOptions = options.secureOptions;
  if (options.secureProtocol !== undefined) tls.secureProtocol = options.secureProtocol;
  if (options.sigalgs !== undefined) tls.sigalgs = options.sigalgs;
  if (options.minVersion !== undefined) tls.minVersion = options.minVersion;
  if (options.maxVersion !== undefined) tls.maxVersion = options.maxVersion;
  if (options.ALPNProtocols !== undefined) tls.ALPNProtocols = options.ALPNProtocols;
  return tls;
}

function isLoopbackBindHost(host: string): boolean {
  const address = host.toLowerCase().replace(/^\[|\]$/gu, '');
  if (address === 'localhost') {
    return true;
  }
  const addressType = isIP(address);
  return addressType === 4
    ? address.startsWith('127.')
    : addressType === 6 && (address === '::1' || address.startsWith('::ffff:127.'));
}

function isValidTopicName(name: string): boolean {
  return typeof name === 'string' && name.length > 0 && Buffer.byteLength(name, 'utf8') <= 249 &&
    name !== '.' && name !== '..';
}

function isValidKafkaTopicName(name: string): boolean {
  return isValidTopicName(name) && /^[a-zA-Z0-9._-]+$/u.test(name);
}



function compareTopicNames(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
