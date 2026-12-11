import { clusterAuthorizationFailed, coordinatorNotAvailable, groupAuthorizationFailed, inconsistentGroupProtocol, invalidRequest, leaderNotAvailable, requestTimedOut, topicAuthorizationFailed, transactionalIdAuthorizationFailed, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { createServer, type Server, type Socket } from 'node:net';

import { createServer as createTlsServer, TLSSocket, type PeerCertificate, type TlsOptions } from 'node:tls';




import { KafkaProtocolError } from '../errors.js';
import { KafkaSecurityApiHandler } from './security-api-handler.js';
import type { KafkaConsumerGroupMigrationPolicy } from './consumer-group-migration.js';
import { clusterResourceName } from './security-constants.js';









import { KafkaAclAuthorizer, type KafkaAclAuthorizerOptions } from './acl-authorizer.js';




import { KafkaTopicAdminResponseHandler } from './topic-admin-response-handler.js';
import { KafkaDescribeApiHandler } from './describe-api-handler.js';
import type { KafkaProduceApiHandlerContext } from './produce-api-handler.js';
import type { KafkaFetchApiHandlerContext } from './fetch-api-handler.js';






import { KafkaLogManager } from '../storage/log-manager.js';

import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';

import { KafkaProducerIdManager } from '../storage/producer-id-manager.js';
import { KafkaTransactionManager } from '../storage/transaction-manager.js';

import { KafkaShareStateManager } from './share-state-manager.js';
import { KafkaShareFetchManager } from './share-fetch-manager.js';
import type { KafkaShareGroupApiContext } from './share-group-api-handler.js';
import type { KafkaConsumerGroupApiContext } from './consumer-group-api-handler.js';
import type { KafkaClassicGroupApiContext } from './classic-group-api-handler.js';
import type { KafkaTransactionApiContext } from './transaction-api-handler.js';

import { KafkaTransactionMarkerManager } from './transaction-marker-manager.js';
import { KafkaClientQuotaManager } from './client-quota-manager.js';
import { KafkaBrokerConnectionManager, type KafkaBrokerListener, type KafkaBrokerRequestEvent } from './connection-manager.js';
import { KafkaClientTelemetryManager, type KafkaClientTelemetryExporter } from './client-telemetry-manager.js';



















import { KafkaRaftController } from '../raft/controller.js';

import { KafkaGroupCoordinator, type KafkaGroupCoordinatorOptions, type KafkaStreamsGroupTopologyDescriptionPlugin } from './group-coordinator.js';
import { KafkaReplicaManager } from './replica-manager.js';
import { KafkaReplicaProgressTracker } from './replica-progress-tracker.js';
import { KafkaBrokerLifecycleManager } from './broker-lifecycle-manager.js';
import type { KafkaOAuthBearerAuthenticator, KafkaPlainSaslAuthenticator, KafkaSaslMechanismName, KafkaSaslSession } from './scram-authenticator.js';
import type { KafkaSASLOptions } from '../client/sasl.js';


















import { brokerStartupDebug, internalTopicNames, ZERO_TOPIC_ID, isValidTopicName, isValidKafkaTopicName, compareTopicNames } from './server-api-constants.js';
import { createKafkaBrokerApiDispatcher, type KafkaBrokerApiDispatcher } from './server-api-handler.js';
import { createKafkaBrokerServerRuntime, type KafkaBrokerServerRuntime, type BrokerServerRuntimeHost } from './server-runtime.js';
import { createKafkaBrokerServerSettings, validateKafkaBrokerAddress, validateKafkaTransactionSettings, validateKafkaSaslAuthenticators, validateKafkaListenerSecurity, validateKafkaInterBrokerSettings, validateKafkaRequestBudgets, validateKafkaResponseBudgets, validateKafkaStorageAndConnectionSettings, type KafkaBrokerServerSettings } from './server-settings.js';




















































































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
  readonly maxBufferedRequestBytesPerIp?: number;
  readonly maxBufferedResponseBytes?: number;
  readonly maxBufferedResponseBytesPerIp?: number;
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
  readonly groupInitialRebalanceDelayMs?: number;
  readonly groupConsumerHeartbeatIntervalMs?: number;
  readonly groupConsumerSessionTimeoutMs?: number;
  readonly groupConsumerAssignors?: readonly ('uniform' | 'range')[];
  readonly groupConsumerMigrationPolicy?: KafkaConsumerGroupMigrationPolicy;
  readonly groupConsumerMaxSize?: number;
  readonly groupClassicMaxSize?: number;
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


interface BrokerStartupResources {
  controller?: KafkaRaftController;
  producerIdManager?: KafkaProducerIdManager;
  transactionManager?: KafkaTransactionManager;
  shareStateManager?: KafkaShareStateManager;
  groupCoordinator?: KafkaGroupCoordinator;
  replicaManager?: KafkaReplicaManager;
}

export class KafkaBrokerServer {
  private readonly runtime: KafkaBrokerServerRuntime;
  private readonly settings: KafkaBrokerServerSettings;
  private readonly apiDispatcher: KafkaBrokerApiDispatcher;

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
    brokerMetadata: () => this.runtime.brokerMetadata(),
    hasCurrentMetadataLeader: () => this.runtime.requireController().hasCurrentMetadataLeader,
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireLogManager: () => this.runtime.requireLogManager(),
    requireTransactionManager: () => this.runtime.requireTransactionManager(),
    ensureTransactionPartition: (transactionalId, producerId, producerEpoch, topic, partition) =>
      this.runtime.ensureTransactionPartition(transactionalId, producerId, producerEpoch, topic, partition),
    refreshInSyncReplicas: (topic, partition, metadata, partitionLog, logManager) =>
      this.runtime.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager),
    waitForHighWatermark: (logManager, partitionLog, offset, timeoutMs, signal) =>
      this.runtime.waitForHighWatermark(logManager, partitionLog, offset, timeoutMs, signal),
  };
  private readonly topicAdminResponseHandler: KafkaTopicAdminResponseHandler;
  private readonly describeApiHandler: KafkaDescribeApiHandler;
  private readonly securityApiHandler: KafkaSecurityApiHandler;
  private readonly transactionMarkerManager: KafkaTransactionMarkerManager;
  private readonly fetchApiContext: KafkaFetchApiHandlerContext = {
    nodeId: () => this.nodeId,
    maxResponseBytes: () => this.maxResponseBytes,
    clusterResourceName,
    clientQuotaManager: this.clientQuotaManager,
    brokerMetadata: () => this.runtime.brokerMetadata(),
    hasCurrentMetadataLeader: () => this.runtime.requireController().hasCurrentMetadataLeader,
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireLogManager: () => this.runtime.requireLogManager(),
    fetchResponseDataBytesLimit: () => this.runtime.fetchResponseDataBytesLimit(),
    fetchResponseReservationBytes: () => this.runtime.fetchResponseReservationBytes(),
    recordFollowerFetch: (topic, partition, replicaId, fetchOffset, logStartOffset, metadata, partitionLog, logManager) =>
      this.runtime.recordFollowerFetch(
        topic, partition, replicaId, fetchOffset, logStartOffset, metadata, partitionLog, logManager,
      ),
  };
  private readonly transactionApiContext: KafkaTransactionApiContext = {
    internalTopicNames,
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
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    isAuthorizedByResourceType: (principal, clientHost, resourceType, operation) =>
      this.runtime.isAuthorizedByResourceType(principal, clientHost, resourceType, operation),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    requireLogManager: () => this.runtime.requireLogManager(),
    requireProducerIdManager: () => this.runtime.requireProducerIdManager(),
    requireTransactionManager: () => this.runtime.requireTransactionManager(),
    ensureTransactionPartition: (transactionalId, producerId, producerEpoch, topic, partition) =>
      this.runtime.ensureTransactionPartition(transactionalId, producerId, producerEpoch, topic, partition),
    appendTransactionMarkerPartitions: (logManager, marker, signal) =>
      this.runtime.appendTransactionMarkerPartitions(logManager, marker, signal),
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
      unknownTopicOrPartition,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    isTopicPartitionKnown: (topicName, partitionIndex) =>
      this.runtime.requireLogManager().getTopicPartitionMetadata(topicName)
        .some(({ partition }) => partition === partitionIndex),
    findGroupCoordinator: (groupId) => this.runtime.findGroupCoordinator(groupId),
    findTransactionCoordinator: (transactionalId) => this.runtime.findTransactionCoordinator(transactionalId),
    requireShareStateManager: () => this.runtime.requireShareStateManager(),
    brokerAddresses: () => this.runtime.brokerAddresses(),
  };
  private readonly consumerGroupApiContext: KafkaConsumerGroupApiContext = {
    errors: {
      groupAuthorizationFailed,
      invalidRequest,
      topicAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    listTopics: () => this.logManager?.listTopics() ?? [],
    groupAuthorizedOperations: (principal, clientHost, groupId) =>
      this.apiDispatcher.groupAuthorizedOperations(principal, clientHost, groupId),
  };
  private readonly shareGroupApiContext: KafkaShareGroupApiContext = {
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      groupAuthorizationFailed,
      topicAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    groupAuthorizedOperations: (principal, clientHost, groupId) =>
      this.apiDispatcher.groupAuthorizedOperations(principal, clientHost, groupId),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    requireLogManager: () => this.runtime.requireLogManager(),
    requireShareFetchManager: () => this.runtime.requireShareFetchManager(),
    requireShareStateManager: () => this.runtime.requireShareStateManager(),
    fetchResponseDataBytesLimit: () => this.runtime.fetchResponseDataBytesLimit(),
    fetchResponseReservationBytes: () => this.runtime.fetchResponseReservationBytes(),
    alterShareGroupOffsetsResponse: (apiVersion, body, principal, clientHost) =>
      this.runtime.alterShareGroupOffsetsResponse(apiVersion, body, principal, clientHost),
    deleteShareGroupOffsetsResponse: (apiVersion, body, principal, clientHost) =>
      this.runtime.deleteShareGroupOffsetsResponse(apiVersion, body, principal, clientHost),
    describeShareGroupOffsetsResponse: (apiVersion, groups, principal, clientHost) =>
      this.runtime.describeShareGroupOffsetsResponse(apiVersion, groups, principal, clientHost),
  };
  private replicaManager: KafkaReplicaManager | undefined;
  private readonly replicaProgressTracker: KafkaReplicaProgressTracker;
  private startTask: Promise<void> | undefined;
  private controllerForwardCorrelationId = 0;
  private get host(): string { return this.settings.host; }
  private get port(): number { return this.settings.port; }
  private get controllerBindHost(): string { return this.settings.controllerBindHost; }
  private get advertisedHost(): string { return this.settings.advertisedHost; }
  private get nodeId(): number { return this.settings.nodeId; }
  private get logDirectories(): readonly string[] { return this.settings.logDirectories; }
  private get autoCreateTopics(): boolean { return this.settings.autoCreateTopics; }
  private get defaultPartitions(): number { return this.settings.defaultPartitions; }
  private get defaultReplicationFactor(): number { return this.settings.defaultReplicationFactor; }
  private get minInSyncReplicas(): number { return this.settings.minInSyncReplicas; }
  private get replicaLagTimeMaxMs(): number { return this.settings.replicaLagTimeMaxMs; }
  private get brokers(): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] { return this.settings.brokers; }
  private get maxRequestBytes(): number { return this.settings.maxRequestBytes; }
  private get maxUnauthenticatedRequestBytes(): number { return this.settings.maxUnauthenticatedRequestBytes; }
  private get maxBufferedRequestBytes(): number { return this.settings.maxBufferedRequestBytes; }
  private get maxBufferedRequestBytesPerIp(): number { return this.settings.maxBufferedRequestBytesPerIp; }
  private get maxBufferedResponseBytes(): number { return this.settings.maxBufferedResponseBytes; }
  private get maxBufferedResponseBytesPerIp(): number { return this.settings.maxBufferedResponseBytesPerIp; }
  private get maxResponseBytes(): number { return this.settings.maxResponseBytes; }
  private get maxBatchBytes(): number { return this.settings.maxBatchBytes; }
  private get maxConnections(): number { return this.settings.maxConnections; }
  private get maxConnectionsPerIp(): number { return this.settings.maxConnectionsPerIp; }
  private get connectionsMaxIdleMs(): number { return this.settings.connectionsMaxIdleMs; }
  private get connectionsMaxReauthMs(): number { return this.settings.connectionsMaxReauthMs; }
  private get requestReceiveTimeoutMs(): number { return this.settings.requestReceiveTimeoutMs; }
  private get responseWriteTimeoutMs(): number { return this.settings.responseWriteTimeoutMs; }
  private get producerIdExpirationMs(): number { return this.settings.producerIdExpirationMs; }
  private get maxTransactionTimeoutMs(): number { return this.settings.maxTransactionTimeoutMs; }
  private get transaction2PcEnabled(): boolean { return this.settings.transaction2PcEnabled; }
  private get logSegmentBytes(): number { return this.settings.logSegmentBytes; }
  private get logSegmentMs(): bigint { return this.settings.logSegmentMs; }
  private get logRetentionMs(): bigint { return this.settings.logRetentionMs; }
  private get logRetentionBytes(): bigint { return this.settings.logRetentionBytes; }
  private get logRetentionCheckIntervalMs(): number { return this.settings.logRetentionCheckIntervalMs; }
  private get logAppendSyncIntervalMs(): number { return this.settings.logAppendSyncIntervalMs; }
  private get shareCoordinatorSnapshotUpdateRecordsPerSnapshot(): number { return this.settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot; }
  private get shareCoordinatorStateTopicPruneIntervalMs(): number { return this.settings.shareCoordinatorStateTopicPruneIntervalMs; }
  private get shareCoordinatorColdPartitionSnapshotIntervalMs(): number { return this.settings.shareCoordinatorColdPartitionSnapshotIntervalMs; }
  private get shareCoordinatorWriteTimeoutMs(): number { return this.settings.shareCoordinatorWriteTimeoutMs; }
  private get brokerTls(): KafkaTLSOptions | undefined { return this.settings.brokerTls; }
  private get controllerTls(): KafkaTLSOptions | undefined { return this.settings.controllerTls; }
  private get saslMechanisms(): readonly KafkaSaslMechanismName[] { return this.settings.saslMechanisms; }
  private readonly aclAuthorizer: KafkaAclAuthorizer | undefined;
  private get delegationTokenSecretKey(): string | undefined { return this.settings.delegationTokenSecretKey; }
  private get delegationTokenMaxLifetimeMs(): number { return this.settings.delegationTokenMaxLifetimeMs; }
  private get delegationTokenExpiryTimeMs(): number { return this.settings.delegationTokenExpiryTimeMs; }
  private get delegationTokenExpiryCheckIntervalMs(): number { return this.settings.delegationTokenExpiryCheckIntervalMs; }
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
  private get replicaFetchOffsets(): Map<string, Map<number, bigint>> {
    return this.replicaProgressTracker.replicaFetchOffsets;
  }
  private get replicaLogStartOffsets(): Map<string, Map<number, bigint>> {
    return this.replicaProgressTracker.replicaLogStartOffsets;
  }
  private get replicaFetchContactTimes(): Map<string, Map<number, number>> {
    return this.replicaProgressTracker.replicaFetchContactTimes;
  }
  private get replicaFetchLeaderEndOffsets(): Map<string, Map<number, bigint>> {
    return this.replicaProgressTracker.replicaFetchLeaderEndOffsets;
  }
  private get replicaLastCaughtUpTimes(): Map<string, Map<number, number>> {
    return this.replicaProgressTracker.replicaLastCaughtUpTimes;
  }
  private get partitionLeaderEpochs(): Map<string, number> {
    return this.replicaProgressTracker.partitionLeaderEpochs;
  }
  private get partitionFirstSeenAt(): Map<string, number> {
    return this.replicaProgressTracker.partitionFirstSeenAt;
  }
  private get partitionIsrUpdateTasks(): Map<string, Promise<void>> {
    return this.replicaProgressTracker.partitionIsrUpdateTasks;
  }
  private get replicaIsrRefreshTask(): Promise<void> | undefined {
    return this.replicaProgressTracker.refreshTask;
  }

  constructor(private readonly options: KafkaBrokerServerOptions) {
    this.runtime = createKafkaBrokerServerRuntime(this as unknown as BrokerServerRuntimeHost);
    this.clientTelemetryManager = new KafkaClientTelemetryManager({
      ...(options.clientTelemetryMaxBytes === undefined ? {} : { maxBytes: options.clientTelemetryMaxBytes }),
      ...(options.clientTelemetryExporter === undefined ? {} : { exporter: options.clientTelemetryExporter }),
    });
    this.settings = createKafkaBrokerServerSettings(options);















































    this.brokerLifecycle = new KafkaBrokerLifecycleManager({
      nodeId: () => this.nodeId,
      address: () => this.address,
      brokers: () => this.brokers,
      securityProtocol: () => {
        const secure = this.brokerTls !== undefined;
        if (this.saslMechanisms.length > 0) {
          return secure ? 3 : 2;
        }
        return secure ? 1 : 0;
      },
      controllerTls: () => this.controllerTls,
      isClosing: () => this.closing,
      getControllerEndpoints: (controller, logManager) => this.runtime.brokerLifecycleEndpoints(controller, logManager),
      sendHeartbeat: (logManager, controller, wantFence, wantShutDown) =>
        this.runtime.sendBrokerHeartbeat(logManager, controller, wantFence, wantShutDown),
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




    this.aclAuthorizer = options.aclAuthorizer === undefined
      ? undefined
      : new KafkaAclAuthorizer(options.aclAuthorizer);
    this.describeApiHandler = new KafkaDescribeApiHandler({
      clusterResourceName,
      internalTopicNames,
      zeroTopicId: ZERO_TOPIC_ID,
      requireLogManager: () => this.runtime.requireLogManager(),
      controllerLeaderId: () => this.runtime.requireController().leaderId,
      brokerAddresses: () => this.runtime.brokerAddresses(),
      getAclAuthorizer: () => this.aclAuthorizer,
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      isValidTopicName,
      isValidKafkaTopicName,
      compareTopicNames,
    });
        validateKafkaBrokerAddress(options, this.settings);
    validateKafkaTransactionSettings(options, this.settings);
    validateKafkaSaslAuthenticators(options, this.settings);
    validateKafkaListenerSecurity(options, this.settings);
    validateKafkaInterBrokerSettings(options, this.settings);
    validateKafkaRequestBudgets(options, this.settings);
    validateKafkaResponseBudgets(options, this.settings);
    validateKafkaStorageAndConnectionSettings(options, this.settings);
    this.topicAdminResponseHandler = new KafkaTopicAdminResponseHandler({
      clusterResourceName,
      defaultPartitions: () => this.defaultPartitions,
      defaultReplicationFactor: () => this.defaultReplicationFactor,
      brokers: () => this.brokers,
      nodeId: () => this.nodeId,
      isValidTopicName,
      isInternalTopic: (name) => internalTopicNames.has(name),
      clientQuotaManager: this.clientQuotaManager,
      requireLogManager: () => this.runtime.requireLogManager(),
      requireController: () => this.runtime.requireController(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      logStartOffsetLowWatermark: (topic, partition, metadata, partitionLog, logManager) =>
        this.runtime.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager),
      waitForLogStartOffset: (topic, partition, offset, metadata, partitionLog, logManager, deadline, signal) =>
        this.runtime.waitForLogStartOffset(topic, partition, offset, metadata, partitionLog, logManager, deadline, signal),
    });
    this.connectionManager = new KafkaBrokerConnectionManager({
      maxRequestBytes: this.maxRequestBytes,
      maxUnauthenticatedRequestBytes: this.maxUnauthenticatedRequestBytes,
      maxBufferedRequestBytes: this.maxBufferedRequestBytes,
      maxBufferedRequestBytesPerIp: this.maxBufferedRequestBytesPerIp,
      maxBufferedResponseBytes: this.maxBufferedResponseBytes,
      maxBufferedResponseBytesPerIp: this.maxBufferedResponseBytesPerIp,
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
        this.apiDispatcher.dispatch(request, signal, listener, clientHost, connectionId, saslSession, quotaContext),
      acceptWithQuota: (socket, listener) => this.acceptWithQuota(socket, listener),
    });
    this.securityApiHandler = new KafkaSecurityApiHandler({
      plainSaslAuthenticator: options.plainSaslAuthenticator,
      oauthBearerAuthenticator: options.oauthBearerAuthenticator,
      connectionsMaxReauthMs: this.connectionsMaxReauthMs,
      delegationTokenSecretKey: () => this.delegationTokenSecretKey,
      delegationTokenMaxLifetimeMs: this.delegationTokenMaxLifetimeMs,
      delegationTokenExpiryTimeMs: this.delegationTokenExpiryTimeMs,
      requireLogManager: () => this.runtime.requireLogManager(),
      requireController: () => this.runtime.requireController(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      forwardControllerRequest: (apiKey, apiVersion, body, endpoint, forwardContext) =>
        this.apiDispatcher.forwardControllerRequest(apiKey, apiVersion, body, endpoint, forwardContext),
      forwardScramAlterRequest: (body, broker) => this.apiDispatcher.forwardScramAlterRequest(body, broker),
      brokerAddresses: () => this.runtime.brokerAddresses(),
      dispatch: (request, signal, listener, clientHost, connectionId, saslSession, quotaContext) =>
        this.apiDispatcher.dispatch(request, signal, listener, clientHost, connectionId, saslSession, quotaContext),
    });
    this.transactionMarkerManager = new KafkaTransactionMarkerManager({
      nodeId: this.nodeId,
      clusterResourceName,
      maxBatchBytes: this.maxBatchBytes,
      brokerTls: this.brokerTls,
      interBrokerSasl: options.interBrokerSasl,
      interBrokerPrincipal: options.interBrokerPrincipal,
      brokerAddresses: () => this.runtime.brokerAddresses(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      waitForHighWatermark: (logManager, partitionLog, offset, timeoutMs, signal) =>
        this.runtime.waitForHighWatermark(logManager, partitionLog, offset, timeoutMs, signal),
    });
    this.replicaProgressTracker = new KafkaReplicaProgressTracker({
      nodeId: this.nodeId,
      minInSyncReplicas: this.minInSyncReplicas,
      replicaLagTimeMaxMs: this.replicaLagTimeMaxMs,
      isClosing: () => this.closing,
      reportRefreshError: (cause) => emitKafkaLog(this.options.onLog, {
        level: 'warn',
        component: 'replica',
        message: 'Kafka in-sync replica refresh failed; it will be retried',
        cause,
      }),
      logStartOffsetLowWatermark: (topic, partition, metadata, partitionLog, logManager) =>
        this.runtime.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager),
      refreshInSyncReplicas: (topic, partition, metadata, partitionLog, logManager) =>
        this.runtime.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager),
      submitInSyncReplicaChange: (topic, topicId, partition, metadata, newIsr, logManager) =>
        this.runtime.submitInSyncReplicaChange(topic, topicId, partition, metadata, newIsr, logManager),
    });

    this.apiDispatcher = createKafkaBrokerApiDispatcher(this, this.runtime);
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
    const resources: BrokerStartupResources = {};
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
    try {
      const listenersStartedAt = Date.now();
      await listen(server, this.port, this.host);
      await listen(controllerServer, logManager.storageIdentity.controllerEndpoint.port, this.controllerBindHost);
      brokerStartupDebug('listeners opened in %d ms', Date.now() - listenersStartedAt);
      const controller = await this.openAndRegisterController(logManager, resources);
      await this.openTransactionAndShareStateManagers(logManager, controller, resources);
      const address = this.address;
      if (!address) {
        throw new KafkaProtocolError('Kafka broker failed to acquire a listening address');
      }
      await this.openGroupCoordinator(logManager, controller, address, resources);
      this.shareFetchManager = new KafkaShareFetchManager(
        this.nodeId,
        logManager,
        () => this.runtime.createShareStateClient(),
        () => this.runtime.brokerAddresses(),
      );
      this.createAndStartReplicaManager(logManager, resources);
      await this.activateBroker(logManager, controller);
      brokerStartupDebug('broker %d startup completed in %d ms', this.nodeId, Date.now() - startupStartedAt);
      return address;
    } catch (cause) {
      brokerStartupDebug('broker %d startup failed after %d ms: %O', this.nodeId, Date.now() - startupStartedAt, cause);
      await this.runtime.stopReplicaIsrRefresh();
      await this.runtime.stopDelegationTokenExpirySweep();
      await this.runtime.stopBrokerLifecycle().catch(() => undefined);
      this.server = undefined;
      this.controllerServer = undefined;
      this.controller = undefined;
      this.groupCoordinator = undefined;
      const shareFetchManager = this.shareFetchManager;
      this.shareStateManager = undefined;
      this.shareFetchManager = undefined;
      this.replicaManager = undefined;
      this.producerIdManager = undefined;
      this.transactionManager = undefined;
      this.logManager = undefined;
      await Promise.all([closeListeningServer(server), closeListeningServer(controllerServer)]);
      await closeResourcesInOrder([
        () => resources.groupCoordinator?.close(),
        () => shareFetchManager?.close(),
        () => resources.shareStateManager?.close(),
        () => resources.replicaManager?.close(),
        () => resources.transactionManager?.close(),
        () => resources.producerIdManager?.close(),
        () => resources.controller?.close(),
        () => logManager.close(),
      ]);
      throw cause;
    }
  }

  private async openAndRegisterController(
    logManager: KafkaLogManager,
    resources: BrokerStartupResources,
  ): Promise<KafkaRaftController> {
    const startedAt = Date.now();
    const controller = await KafkaRaftController.open({
      logDirectory: this.options.logDirectory,
      identity: logManager.storageIdentity,
      ...(this.controllerTls === undefined ? {} : { tls: this.controllerTls }),
    });
    resources.controller = controller;
    await controller.start(logManager);
    brokerStartupDebug('controller started in %d ms', Date.now() - startedAt);
    this.controller = controller;
    const registrationStartedAt = Date.now();
    brokerStartupDebug('registering broker %d with the controller', this.nodeId);
    const registration = await this.runtime.registerBrokerWithController(logManager, controller);
    this.brokerEpochValue = registration.brokerEpoch;
    brokerStartupDebug('broker %d registered in %d ms', this.nodeId, Date.now() - registrationStartedAt);
    this.runtime.startBrokerHeartbeats(logManager, controller);
    return controller;
  }

  private async openTransactionAndShareStateManagers(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    resources: BrokerStartupResources,
  ): Promise<void> {
    const producerIdManagerStartedAt = Date.now();
    brokerStartupDebug('opening producer ID manager for broker %d', this.nodeId);
    const producerIdManager = KafkaProducerIdManager.open(() => this.runtime.allocateProducerIdRange());
    resources.producerIdManager = producerIdManager;
    this.producerIdManager = producerIdManager;
    brokerStartupDebug('producer ID manager opened in %d ms', Date.now() - producerIdManagerStartedAt);
    const transactionManagerStartedAt = Date.now();
    brokerStartupDebug('opening transaction manager for broker %d', this.nodeId);
    resources.transactionManager = await KafkaTransactionManager.open(
      this.options.logDirectory,
      logManager,
      producerIdManager,
      controller.isLeader,
      {
        brokerId: this.nodeId,
        maxTransactionTimeoutMs: this.maxTransactionTimeoutMs,
        transaction2PcEnabled: this.transaction2PcEnabled,
        writeTransactionMarkers: (request) => this.runtime.writeTransactionMarkers(logManager, request),
      },
    );
    this.transactionManager = resources.transactionManager;
    brokerStartupDebug('transaction manager opened in %d ms', Date.now() - transactionManagerStartedAt);
    const shareStateManagerStartedAt = Date.now();
    brokerStartupDebug('opening share state manager for broker %d', this.nodeId);
    resources.shareStateManager = await KafkaShareStateManager.open(logManager, this.nodeId, controller.isLeader, {
      snapshotUpdateRecordsPerSnapshot: this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot,
      stateTopicPruneIntervalMs: this.shareCoordinatorStateTopicPruneIntervalMs,
      coldPartitionSnapshotIntervalMs: this.shareCoordinatorColdPartitionSnapshotIntervalMs,
      writeTimeoutMs: this.shareCoordinatorWriteTimeoutMs,
    });
    this.shareStateManager = resources.shareStateManager;
    brokerStartupDebug('share state manager opened in %d ms', Date.now() - shareStateManagerStartedAt);
  }

  private async openGroupCoordinator(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    address: KafkaBrokerServerAddress,
    resources: BrokerStartupResources,
  ): Promise<void> {
    const startedAt = Date.now();
    brokerStartupDebug('opening group coordinator for broker %d', this.nodeId);
    const groupCoordinator = await KafkaGroupCoordinator.open(logManager, {
      nodeId: this.nodeId,
      host: address.host,
      port: address.port,
    }, controller.isLeader, {
      ...(this.options.groupInitialRebalanceDelayMs === undefined ? {} : {
        initialRebalanceDelayMs: this.options.groupInitialRebalanceDelayMs,
      }),
      ...(this.options.groupConsumerHeartbeatIntervalMs === undefined ? {} : {
        consumerHeartbeatIntervalMs: this.options.groupConsumerHeartbeatIntervalMs,
      }),
      ...(this.options.groupConsumerSessionTimeoutMs === undefined ? {} : {
        consumerSessionTimeoutMs: this.options.groupConsumerSessionTimeoutMs,
      }),
      ...(this.options.groupConsumerAssignors === undefined ? {} : {
        consumerAssignors: this.options.groupConsumerAssignors,
      }),
      ...(this.options.groupConsumerMigrationPolicy === undefined ? {} : {
        consumerGroupMigrationPolicy: this.options.groupConsumerMigrationPolicy,
      }),
      ...(this.options.groupConsumerMaxSize === undefined ? {} : {
        consumerMaxGroupSize: this.options.groupConsumerMaxSize,
      }),
      ...(this.options.groupClassicMaxSize === undefined ? {} : {
        classicGroupMaxSize: this.options.groupClassicMaxSize,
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
        this.runtime.createShareStateClient().initializeStates(groupId, partitions),
      alterShareGroupOffsetsState: (groupId, partitions) =>
        this.runtime.createShareStateClient().alterStates(groupId, partitions),
      deleteShareGroupOffsetsState: (groupId, partitions) =>
        this.runtime.createShareStateClient().deleteStates(groupId, partitions),
    } satisfies KafkaGroupCoordinatorOptions);
    resources.groupCoordinator = groupCoordinator;
    this.groupCoordinator = groupCoordinator;
    brokerStartupDebug('group coordinator opened in %d ms', Date.now() - startedAt);
  }

  private createAndStartReplicaManager(
    logManager: KafkaLogManager,
    resources: BrokerStartupResources,
  ): KafkaReplicaManager {
    const replicaManager = new KafkaReplicaManager({
      nodeId: this.nodeId,
      brokers: this.runtime.brokerAddresses(),
      logManager,
      maxBatchBytes: this.maxBatchBytes,
      ...(this.options.onLog === undefined ? {} : { onLog: this.options.onLog }),
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
      ...(this.options.interBrokerSasl === undefined ? {} : { sasl: this.options.interBrokerSasl }),
    });
    resources.replicaManager = replicaManager;
    this.replicaManager = replicaManager;
    const startedAt = Date.now();
    brokerStartupDebug('starting replica manager for broker %d', this.nodeId);
    replicaManager.start();
    brokerStartupDebug('replica manager started in %d ms', Date.now() - startedAt);
    return replicaManager;
  }

  private async activateBroker(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<void> {
    const heartbeatStopStartedAt = Date.now();
    brokerStartupDebug('stopping broker heartbeats before activating broker %d', this.nodeId);
    await this.runtime.stopBrokerHeartbeats();
    brokerStartupDebug('broker heartbeats stopped in %d ms', Date.now() - heartbeatStopStartedAt);
    const unfenceStartedAt = Date.now();
    brokerStartupDebug('waiting for broker %d to become active', this.nodeId);
    await this.runtime.waitForBrokerUnfenced(logManager, controller);
    brokerStartupDebug('broker %d became active in %d ms', this.nodeId, Date.now() - unfenceStartedAt);
    this.runtime.startBrokerHeartbeats(logManager, controller);
    this.runtime.startReplicaIsrRefresh(logManager);
    this.runtime.startDelegationTokenExpirySweep(logManager, controller);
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
    await this.runtime.stopReplicaIsrRefresh();
    await this.runtime.stopDelegationTokenExpirySweep();
    await this.runtime.stopBrokerLifecycle();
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
        await Promise.all(this.requestTasks);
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
        await closeResourcesInOrder([
          () => groupCoordinator?.close(),
          () => shareFetchManager?.close(),
          () => shareStateManager?.close(),
          () => transactionManager?.close(),
          () => producerIdManager?.close(),
          () => controller?.close(),
          () => logManager?.close(),
          () => {
            this.closing = false;
            this.closeTask = undefined;
          },
        ]);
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
    let principal: string | null | undefined;
    if (mapper === undefined) {
      if (typeof commonName === 'string' && commonName.length > 0) {
        principal = `User:${commonName}`;
      }
    } else {
      principal = await mapper(certificate, socket.remoteAddress ?? '');
    }
    if (typeof principal !== 'string' || principal.length === 0) {
      return false;
    }
    saslSession.principal = principal;
    return true;
  }





































































  private serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    return this.securityApiHandler.serializeDelegationTokenMutation(operation);
  }

  private forwardBrokerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    return this.apiDispatcher.forwardBrokerRequest(apiKey, apiVersion, body, broker);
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

async function closeResourcesInOrder(
  closeActions: readonly (() => void | Promise<void>)[],
): Promise<void> {
  let failed = false;
  let lastFailure: unknown;
  for (const close of closeActions) {
    try {
      await close();
    } catch (cause) {
      failed = true;
      lastFailure = cause;
    }
  }
  if (failed) {
    throw lastFailure;
  }
}
