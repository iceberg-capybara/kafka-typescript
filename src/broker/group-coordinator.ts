import {
  coordinatorNotAvailable,
  groupDeletionFailed,
  groupIdNotFound,
  inconsistentGroupProtocol,
  invalidGroupId,
  invalidRequest,
  nonEmptyGroup,
  requestTimedOut,
} from '../protocol/error-codes.js';
import { KafkaShareGroupCoordinator } from './share-group-coordinator.js';
import type { KafkaShareGroupStateDeletion, KafkaShareGroupStateDeletionResult, KafkaShareGroupStateInitialization, KafkaShareGroupStateInitializationResult } from './share-group-coordinator.js';
export type { KafkaShareGroupStateDeletion, KafkaShareGroupStateDeletionResult, KafkaShareGroupStateInitialization, KafkaShareGroupStateInitializationResult } from './share-group-coordinator.js';
import { KafkaClassicGroupCoordinator } from './classic-group-coordinator.js';
import { KafkaConsumerGroupCoordinator } from './consumer-group-coordinator.js';
import { KafkaOffsetCoordinator, encodeOffsetCommitKey, offsetKeyIdentity, offsetsTopic } from './offset-coordinator.js';
import type { KafkaOffsetCommitTopicRequest, KafkaOffsetFetchTopicRequest, OffsetCommitResponseTopic, OffsetValue, PendingOffsetKey } from './offset-coordinator.js';
export type { KafkaOffsetCommitPartitionRequest, KafkaOffsetCommitTopicRequest, KafkaOffsetFetchTopicRequest } from './offset-coordinator.js';
import type { ConsumerGroup, GroupMember, JoinGroupResponse, JoinWaiter, SyncGroupResponse, SyncWaiter } from './classic-group-coordinator.js';
import {
  compareKafkaStrings,
} from './consumer-group-assignor.js';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { KafkaStreamsGroupCoordinator } from './streams-group-coordinator.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import {
  type KafkaJoinGroupRequest,
  type KafkaLeaveGroupMember,
  type KafkaLeaveGroupResponse,
  type KafkaSyncGroupRequest,
} from '../protocol/consumer.js';
import { KafkaDecoder } from '../protocol/codec.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import {
  decodeKafkaClassicGroupMetadataKey,
  decodeKafkaClassicGroupMetadataValue,
  encodeKafkaClassicGroupMetadataKey,
  encodeKafkaClassicGroupMetadataValue,
  type KafkaClassicGroupMetadata,
  type KafkaClassicGroupMemberMetadata,
} from '../protocol/classic-group-record.js';
import {
  encodeConsumerGroupRecordKey,
  encodeConsumerGroupRecordValue,
  decodeConsumerGroupRecordKey,
  decodeConsumerGroupRecordValue,
  type KafkaConsumerGroupRecordKey,
} from '../protocol/consumer-group-record.js';
import type {
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
  KafkaConsumerGroupTopicPartitions,
} from '../protocol/consumer-group.js';
import {
  decodeShareGroupRecordKey,
  decodeShareGroupRecordValue,
  encodeShareGroupRecordKey,
  encodeShareGroupRecordValue,
  type KafkaShareGroupRecordKey,
  type KafkaShareGroupStateTopic,
  type KafkaShareGroupStateTopicPartitions,
} from '../protocol/share-group-record.js';
import {
  decodeStreamsGroupRecordKey,
  encodeStreamsGroupRecordKey,
  type KafkaStreamsGroupRecordKey,
} from '../protocol/streams-group-record.js';
import type {
  KafkaStreamsGroupDescribeResponse,
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupTopology,
  KafkaStreamsGroupTopologyDescription,
  KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  KafkaStreamsGroupTopologyDescriptionUpdateResponse,
} from '../protocol/streams-group.js';
import type {
  KafkaShareGroupDescribeResponse,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
} from '../protocol/share.js';
import type { KafkaTxnOffsetCommitRequestV0 } from '../protocol/transaction.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type {
  KafkaDescribedConsumerGroup,
  KafkaDescribedConsumerGroupAssignment,
} from '../protocol/consumer-group-admin.js';
import type {
  KafkaDeletedGroup,
  KafkaDescribedGroup,
  KafkaListedGroup,
} from '../protocol/group-admin.js';
import type {
  KafkaOffsetDeleteRequestOptions,
  KafkaOffsetDeleteResponse,
} from '../protocol/offset-admin.js';
import type {
  KafkaAlterShareGroupOffsetsRequest,
  KafkaAlterShareGroupOffsetsResponse,
  KafkaDeleteShareGroupOffsetsRequest,
  KafkaDeleteShareGroupOffsetsResponse,
} from '../protocol/share-offsets.js';

import {
  cloneStreamsGroupState,
  streamsGroupMetadataWrite,
} from './streams-group-state.js';
import type {
  StreamsGroupMemberState,
  StreamsGroupRecordWrite,
  StreamsGroupState,
} from './streams-group-state.js';

import {
  cloneShareGroupState,
  cloneShareTopicPartitions,
  newShareGroupMemberState,
  newShareGroupState,
  shareHeartbeatError,
  validateShareGroupHeartbeatRequest,
} from './share-group-state.js';
import type {
  ShareGroupMemberState,
  ShareGroupRecordWrite,
  ShareGroupState,
} from './share-group-state.js';

import {
  emptyConsumerGroupCurrentAssignment,
  flattenConsumerGroupPartitions,
  groupConsumerGroupPartitions,
  newConsumerGroupMemberState,
  newConsumerGroupState,
  protocolConsumerGroupPartitions,
} from './consumer-group-state.js';
import type {
  ConsumerGroupMemberState,
  ConsumerGroupRecordWrite,
  ConsumerGroupState,
} from './consumer-group-state.js';

const defaultOffsetsTopicPartitions = 50;
const defaultOffsetRetentionMs = 7 * 24 * 60 * 60 * 1000;
const storedDescriptionTopologyEpochNone = -1;
const storedDescriptionTopologyEpochUncertain = -2;
const memberExpirationRetryBaseMs = 1_000;
const memberExpirationRetryMaxMs = 30_000;

export interface KafkaCoordinatorAddress {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaGroupCoordinatorOptions {
  readonly initialRebalanceDelayMs?: number;
  readonly consumerHeartbeatIntervalMs?: number;
  readonly consumerSessionTimeoutMs?: number;
  readonly consumerAssignors?: readonly ('uniform' | 'range')[];
  readonly consumerMaxGroupSize?: number;
  readonly shareGroupHeartbeatIntervalMs?: number;
  readonly shareGroupSessionTimeoutMs?: number;
  readonly shareGroupMaxSize?: number;
  readonly streamsGroupHeartbeatIntervalMs?: number;
  readonly streamsGroupSessionTimeoutMs?: number;
  readonly streamsGroupMaxSize?: number;
  readonly streamsGroupInternalTopicCreationTimeoutMs?: number;
  readonly streamsGroupDefaultReplicationFactor?: number;
  readonly streamsGroupTopologyDescriptionPlugin?: KafkaStreamsGroupTopologyDescriptionPlugin;
  readonly initializeShareGroupState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
  readonly alterShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
  readonly deleteShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateDeletion[],
  ) => Promise<readonly KafkaShareGroupStateDeletionResult[]>;
}

export interface KafkaStreamsGroupTopologyDescriptionPlugin {
  setTopology(
    groupId: string,
    topologyEpoch: number,
    description: KafkaStreamsGroupTopologyDescription,
  ): Promise<void>;
  getTopology(groupId: string, topologyEpoch: number): Promise<KafkaStreamsGroupTopologyDescription | null>;
  deleteTopology(groupId: string): Promise<void>;
}

export class KafkaStreamsTopologyDescriptionPermanentFailure extends Error {}

export class KafkaStreamsTopologyDescriptionTransientFailure extends Error {}

































export class KafkaGroupCoordinator {
  private readonly groups = new Map<string, ConsumerGroup>();
  private readonly pendingClassicMemberIds = new Map<string, number>();
  private readonly consumerGroups = new Map<string, ConsumerGroupState>();
  private readonly shareGroups = new Map<string, ShareGroupState>();
  private readonly streamsGroups = new Map<string, StreamsGroupState>();
  private readonly streamsGroupCoordinator: KafkaStreamsGroupCoordinator;
  private readonly streamsTopologyDescriptionBackoffs: KafkaStreamsGroupCoordinator['streamsTopologyDescriptionBackoffs'];
  private readonly offsets = new Map<string, Map<string, Map<number, OffsetValue>>>();
  private readonly offsetGroupEmptySince = new Map<string, bigint>();
  private readonly offsetLogCursors = new Map<number, bigint>();
  private readonly pendingOffsetLogCursors = new Map<number, bigint>();
  private readonly pendingTransactionalOffsets = new Map<string, Map<string, PendingOffsetKey>>();
  private readonly abortedOffsetTransactions = new Map<number, Map<string, bigint[]>>();
  private readonly offsetRecoveryTails = new Map<number, Promise<void>>();
  private readonly offsetMutationTails = new Map<number, Promise<void>>();
  private readonly pendingClassicGroupWrites = new Set<Promise<boolean>>();
  private readonly pendingClassicGroupTombstones = new Map<string, Promise<boolean>>();
  private readonly pendingGroupDeletions = new Map<string, Promise<void>>();
  private readonly consumerHeartbeatIntervalMs: number;
  private readonly consumerSessionTimeoutMs: number;
  private readonly consumerAssignors: readonly ('uniform' | 'range')[];
  private readonly consumerMaxGroupSize: number;
  private readonly shareGroupHeartbeatIntervalMs: number;
  private readonly shareGroupSessionTimeoutMs: number;
  private readonly shareGroupMaxSize: number;
  private readonly streamsGroupHeartbeatIntervalMs: number;
  private readonly streamsGroupSessionTimeoutMs: number;
  private readonly streamsGroupMaxSize: number;
  private readonly streamsGroupInternalTopicCreationTimeoutMs: number;
  private readonly streamsGroupDefaultReplicationFactor: number;
  private readonly streamsGroupTopologyDescriptionPlugin: KafkaStreamsGroupTopologyDescriptionPlugin | undefined;
  private readonly classicGroupCoordinator: KafkaClassicGroupCoordinator;
  private readonly consumerGroupCoordinator: KafkaConsumerGroupCoordinator;
  private readonly shareGroupCoordinator: KafkaShareGroupCoordinator;
  private readonly offsetCoordinator: KafkaOffsetCoordinator;
  private readonly memberIdSequence = { value: 0 };
  private closed = false;

  private constructor(
    private readonly logManager: KafkaLogManager,
    private readonly broker: KafkaCoordinatorAddress,
    private readonly options: KafkaGroupCoordinatorOptions,
  ) {
    this.consumerHeartbeatIntervalMs = options.consumerHeartbeatIntervalMs ?? 5_000;
    this.consumerSessionTimeoutMs = options.consumerSessionTimeoutMs ?? 45_000;
    this.consumerAssignors = options.consumerAssignors ?? ['uniform', 'range'];
    this.consumerMaxGroupSize = options.consumerMaxGroupSize ?? 0x7fff_ffff;
    this.shareGroupHeartbeatIntervalMs = options.shareGroupHeartbeatIntervalMs ?? 5_000;
    this.shareGroupSessionTimeoutMs = options.shareGroupSessionTimeoutMs ?? 45_000;
    this.shareGroupMaxSize = options.shareGroupMaxSize ?? 200;
    this.streamsGroupHeartbeatIntervalMs = options.streamsGroupHeartbeatIntervalMs ?? 5_000;
    this.streamsGroupSessionTimeoutMs = options.streamsGroupSessionTimeoutMs ?? 45_000;
    this.streamsGroupMaxSize = options.streamsGroupMaxSize ?? 200;
    this.streamsGroupInternalTopicCreationTimeoutMs = options.streamsGroupInternalTopicCreationTimeoutMs ?? 5_000;
    this.streamsGroupDefaultReplicationFactor = options.streamsGroupDefaultReplicationFactor ?? 1;
    this.streamsGroupTopologyDescriptionPlugin = options.streamsGroupTopologyDescriptionPlugin;
    const initialRebalanceDelayMs = options.initialRebalanceDelayMs ?? 3_000;
    if (!Number.isInteger(this.consumerHeartbeatIntervalMs) || this.consumerHeartbeatIntervalMs < 1 ||
      !Number.isInteger(this.consumerSessionTimeoutMs) || this.consumerSessionTimeoutMs < 1 ||
      !Number.isInteger(initialRebalanceDelayMs) || initialRebalanceDelayMs < 0 ||
      initialRebalanceDelayMs > 0x7fff_ffff ||
      !Number.isInteger(this.consumerMaxGroupSize) || this.consumerMaxGroupSize < 1 ||
      !Number.isInteger(this.shareGroupHeartbeatIntervalMs) || this.shareGroupHeartbeatIntervalMs < 1 ||
      !Number.isInteger(this.shareGroupSessionTimeoutMs) || this.shareGroupSessionTimeoutMs < 1 ||
      !Number.isInteger(this.shareGroupMaxSize) || this.shareGroupMaxSize < 1 ||
      !Number.isInteger(this.streamsGroupHeartbeatIntervalMs) || this.streamsGroupHeartbeatIntervalMs < 1 ||
      !Number.isInteger(this.streamsGroupSessionTimeoutMs) || this.streamsGroupSessionTimeoutMs < 1 ||
      !Number.isInteger(this.streamsGroupMaxSize) || this.streamsGroupMaxSize < 1 ||
      !Number.isInteger(this.streamsGroupInternalTopicCreationTimeoutMs) ||
      this.streamsGroupInternalTopicCreationTimeoutMs < 0 ||
      !Number.isInteger(this.streamsGroupDefaultReplicationFactor) ||
      this.streamsGroupDefaultReplicationFactor < 1 ||
      (this.streamsGroupTopologyDescriptionPlugin !== undefined && (
        typeof this.streamsGroupTopologyDescriptionPlugin.setTopology !== 'function' ||
        typeof this.streamsGroupTopologyDescriptionPlugin.getTopology !== 'function' ||
        typeof this.streamsGroupTopologyDescriptionPlugin.deleteTopology !== 'function'
      )) ||
      this.consumerAssignors.length === 0 || this.consumerAssignors.some((assignor) =>
        assignor !== 'uniform' && assignor !== 'range')) {
      throw new KafkaProtocolError('Kafka consumer group coordinator settings are invalid');
    }
    this.classicGroupCoordinator = new KafkaClassicGroupCoordinator({
      brokerNodeId: this.broker.nodeId,
      memberIdSequence: this.memberIdSequence,
      groups: this.groups,
      pendingClassicMemberIds: this.pendingClassicMemberIds,
      pendingClassicGroupTombstones: this.pendingClassicGroupTombstones,
      pendingGroupDeletions: this.pendingGroupDeletions,
      consumerGroups: this.consumerGroups,
      offsetGroupEmptySince: this.offsetGroupEmptySince,
      isClosed: () => this.closed,
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      offsetLogNeedsRecovery: (partition) => this.offsetLogNeedsRecovery(partition),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      appendClassicGroupMetadata: (group, assignments) => this.appendClassicGroupMetadata(group, assignments),
      queueClassicGroupMetadataTombstone: (groupId) => this.queueClassicGroupMetadataTombstone(groupId),
    }, initialRebalanceDelayMs);
    this.shareGroupCoordinator = new KafkaShareGroupCoordinator({
      shareGroups: this.shareGroups,
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      logManager: this.logManager,
      options: this.options,
      shareGroupHeartbeatIntervalMs: this.shareGroupHeartbeatIntervalMs,
      shareGroupSessionTimeoutMs: this.shareGroupSessionTimeoutMs,
      shareGroupMaxSize: this.shareGroupMaxSize,
      isClosed: () => this.closed,
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendShareGroupRecords: (partition, writes) => this.appendShareGroupRecords(partition, writes),
      persistShareGroupStateMetadata: (partition, groupId, group) =>
        this.persistShareGroupStateMetadata(partition, groupId, group),
      initializeShareGroupStatePartitions: (groupId, partition) =>
        this.initializeShareGroupStatePartitions(groupId, partition),
      expireShareGroupMember: (groupId, memberId, heartbeatAt) =>
        this.expireShareGroupMember(groupId, memberId, heartbeatAt),
      runMemberExpiration: (member, heartbeatAt, isCurrentMember, expire, retryDelayMs) =>
        this.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs),
    });
    this.consumerGroupCoordinator = new KafkaConsumerGroupCoordinator({
      brokerNodeId: this.broker.nodeId,
      memberIdSequence: this.memberIdSequence,
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      logManager: this.logManager,
      consumerAssignors: this.consumerAssignors,
      consumerHeartbeatIntervalMs: this.consumerHeartbeatIntervalMs,
      consumerSessionTimeoutMs: this.consumerSessionTimeoutMs,
      consumerMaxGroupSize: this.consumerMaxGroupSize,
      isClosed: () => this.closed,
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendConsumerGroupRecords: (partition, writes) => this.appendConsumerGroupRecords(partition, writes),
      runMemberExpiration: (member, heartbeatAt, isCurrentMember, expire, retryDelayMs) =>
        this.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs),
      joinConsumerGroupHeartbeat: (apiVersion, request, clientId, clientHost, partition) =>
        this.joinConsumerGroupHeartbeat(apiVersion, request, clientId, clientHost, partition),
      updateConsumerGroupHeartbeat: (apiVersion, request, clientId, clientHost, partition) =>
        this.updateConsumerGroupHeartbeat(apiVersion, request, clientId, clientHost, partition),
      leaveConsumerGroupHeartbeat: (groupId, memberId, partition) =>
        this.leaveConsumerGroupHeartbeat(groupId, memberId, partition),
      leaveStaticConsumerGroupHeartbeat: (groupId, memberId, instanceId, partition) =>
        this.leaveStaticConsumerGroupHeartbeat(groupId, memberId, instanceId, partition),
      touchConsumerGroupMember: (groupId, memberId, member) =>
        this.touchConsumerGroupMember(groupId, memberId, member),
      expireConsumerGroupMember: (groupId, memberId, heartbeatAt) =>
        this.expireConsumerGroupMember(groupId, memberId, heartbeatAt),
    });
    this.offsetCoordinator = new KafkaOffsetCoordinator({
      offsetsTopic,
      offsetsPartitions: () => this.offsetsPartitions,
      offsets: this.offsets,
      offsetGroupEmptySince: this.offsetGroupEmptySince,
      pendingTransactionalOffsets: this.pendingTransactionalOffsets,
      abortedOffsetTransactions: this.abortedOffsetTransactions,
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      logManager: this.logManager,
      partitionFor: (groupId) => this.partitionFor(groupId),
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendOffsetLogBatch: (partition, offsetLog, batch) => this.appendOffsetLogBatch(partition, offsetLog, batch),
    });
    this.streamsGroupCoordinator = new KafkaStreamsGroupCoordinator({
      logManager: this.logManager,
      streamsGroups: this.streamsGroups,
      streamsGroupHeartbeatIntervalMs: this.streamsGroupHeartbeatIntervalMs,
      streamsGroupSessionTimeoutMs: this.streamsGroupSessionTimeoutMs,
      streamsGroupMaxSize: this.streamsGroupMaxSize,
      streamsGroupInternalTopicCreationTimeoutMs: this.streamsGroupInternalTopicCreationTimeoutMs,
      streamsGroupDefaultReplicationFactor: this.streamsGroupDefaultReplicationFactor,
      streamsGroupTopologyDescriptionPlugin: this.streamsGroupTopologyDescriptionPlugin,
      offsetsPartitions: () => this.offsetsPartitions,
      hasConflictingGroupProtocol: (groupId) => {
        const classicGroup = this.groups.get(groupId);
        return (classicGroup !== undefined && classicGroup.members.size > 0) ||
          this.consumerGroups.has(groupId) || this.shareGroups.has(groupId);
      },
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendOffsetLogBatch: (partition, offsetLog, batch) => this.appendOffsetLogBatch(partition, offsetLog, batch),
      appendStreamsGroupRecords: (partition, writes) => this.appendStreamsGroupRecords(partition, writes),
      persistStreamsTopologyDescriptionState: (groupId, storedEpoch, failedEpoch) =>
        this.persistStreamsTopologyDescriptionState(groupId, storedEpoch, failedEpoch),
      isClosed: () => this.closed,
      runMemberExpiration: (member, heartbeatAt, isCurrentMember, expire, retryDelayMs) =>
        this.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs),
      isPermanentTopologyDescriptionFailure: (cause) =>
        cause instanceof KafkaStreamsTopologyDescriptionPermanentFailure,
    });
    this.streamsTopologyDescriptionBackoffs = this.streamsGroupCoordinator.streamsTopologyDescriptionBackoffs;
  }

  static async open(
    logManager: KafkaLogManager,
    broker: KafkaCoordinatorAddress,
    isControllerLeader: boolean,
    options: KafkaGroupCoordinatorOptions = {},
  ): Promise<KafkaGroupCoordinator> {
    if (!logManager.getTopic(offsetsTopic) && isControllerLeader) {
      await logManager.ensureTopic(offsetsTopic, defaultOffsetsTopicPartitions);
    }
    const coordinator = new KafkaGroupCoordinator(logManager, broker, options);
    await coordinator.recoverOffsets();
    coordinator.activateRecoveredClassicGroupMembers();
    coordinator.activateRecoveredConsumerGroupMembers();
    coordinator.activateRecoveredShareGroupMembers();
    coordinator.activateRecoveredStreamsGroupMembers();
    return coordinator;
  }

  private get offsetsPartitions(): readonly (KafkaPartitionLog | undefined)[] {
    return this.logManager.getTopic(offsetsTopic) ?? [];
  }

  private async appendOffsetLogBatch(
    partition: number,
    offsetLog: KafkaPartitionLog,
    batch: Uint8Array,
  ): Promise<void> {
    const metadata = this.logManager.getTopicPartitionMetadata(offsetsTopic)[partition];
    if (!metadata || metadata.leaderId !== this.broker.nodeId) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka consumer group coordinator is not available');
    }
    const decoded = decodeRecordSetWithPosition(batch);
    const firstBatch = decoded.batches[0];
    if (!firstBatch || decoded.nextOffset === null || decoded.nextOffset <= firstBatch.baseOffset) {
      throw new KafkaProtocolError('Kafka coordinator record batch has an invalid offset range');
    }
    const offsetDelta = decoded.nextOffset - firstBatch.baseOffset;
    const appendOffset = await offsetLog.append(batch, metadata.leaderEpoch);
    this.logManager.notifyRecordsAppended();
    const replicated = await this.logManager.waitForHighWatermark(
      offsetLog,
      appendOffset + offsetDelta,
      30_000,
    );
    if (!replicated) {
      throw new KafkaProduceError(requestTimedOut, 'Kafka coordinator records were not replicated before the timeout');
    }
    const currentMetadata = this.logManager.getTopicPartitionMetadata(offsetsTopic)[partition];
    if (currentMetadata?.leaderId !== this.broker.nodeId || currentMetadata.leaderEpoch !== metadata.leaderEpoch) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka consumer group coordinator changed during replication');
    }
  }

  findCoordinator(groupId: string): { readonly errorCode: number; readonly broker: KafkaCoordinatorAddress } {
    return {
      errorCode: groupId.length === 0
        ? invalidGroupId
        : this.isCoordinatorAvailable(groupId) ? 0 : coordinatorNotAvailable,
      broker: this.broker,
    };
  }

  partitionForGroup(groupId: string): number {
    return this.partitionFor(groupId);
  }

  async consumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.consumerGroupHeartbeat(apiVersion, request, clientId, clientHost); }

  async shareGroupHeartbeat(
    apiVersion: number,
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    if (request.groupId.length === 0) {
      return shareHeartbeatError(invalidGroupId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    const validationError = validateShareGroupHeartbeatRequest(apiVersion, request);
    if (validationError !== 0) {
      return shareHeartbeatError(validationError);
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return shareHeartbeatError(coordinatorNotAvailable);
      }
      const classicGroup = this.groups.get(request.groupId);
      if ((classicGroup && classicGroup.members.size > 0) || this.consumerGroups.has(request.groupId)) {
        return shareHeartbeatError(inconsistentGroupProtocol);
      }
      if (request.memberEpoch === -1) {
        return this.leaveShareGroupHeartbeat(request.groupId, request.memberId, partition);
      }
      return this.updateShareGroupHeartbeat(request, clientId, clientHost, partition);
    });
  }

  async streamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.streamsGroupCoordinator.streamsGroupHeartbeat(apiVersion, request, clientId, clientHost);
  }

  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    return this.streamsGroupCoordinator.streamsGroupTopologyDescriptionUpdate(request);
  }

  private isStreamsTopologyDescriptionRequired(groupId: string): boolean {
    return this.streamsGroupCoordinator.isStreamsTopologyDescriptionRequired(groupId);
  }

  private armStreamsTopologyDescriptionBackoff(groupId: string, topologyEpoch: number): void {
    this.streamsGroupCoordinator.armStreamsTopologyDescriptionBackoff(groupId, topologyEpoch);
  }

  private persistStreamsTopologyDescriptionState(
    groupId: string,
    storedEpoch: number | undefined,
    failedEpoch: number | undefined,
  ): Promise<boolean> {
    return this.streamsGroupCoordinator.persistStreamsTopologyDescriptionState(groupId, storedEpoch, failedEpoch);
  }

  private acquireStreamsTopologyDescriptionOperation(groupId: string): Promise<() => void> {
    return this.streamsGroupCoordinator.acquireStreamsTopologyDescriptionOperation(groupId);
  }

  private updateStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.streamsGroupCoordinator.updateStreamsGroupHeartbeat(apiVersion, request, clientId, clientHost, partition);
  }

  private leaveStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.streamsGroupCoordinator.leaveStreamsGroupHeartbeat(apiVersion, request, partition);
  }

  private appendStreamsGroupRecords(
    partition: number,
    writes: readonly StreamsGroupRecordWrite[],
  ): Promise<boolean> {
    return this.streamsGroupCoordinator.appendStreamsGroupRecords(partition, writes);
  }

  private configureStreamsInternalTopics(topology: KafkaStreamsGroupTopology): Promise<boolean> {
    return this.streamsGroupCoordinator.configureStreamsInternalTopics(topology);
  }

  private touchStreamsGroupMember(groupId: string, memberId: string, member: StreamsGroupMemberState): void {
    this.streamsGroupCoordinator.touchStreamsGroupMember(groupId, memberId, member);
  }

  private runMemberExpiration(
    member: { heartbeatTimer: ReturnType<typeof setTimeout> | undefined; lastHeartbeatAt: number },
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs = memberExpirationRetryBaseMs,
  ): void {
    const retryAfterFailure = (cause: unknown): void => {
      if (this.closed || member.lastHeartbeatAt !== heartbeatAt || !isCurrentMember()) {
        return;
      }
      try {
        process.emitWarning(
          cause instanceof Error ? cause : new Error(String(cause)),
          { code: 'KAFKA_GROUP_MEMBER_EXPIRATION_RETRY' },
        );
      } catch {
        // Keep a warning handler failure from escaping the timer callback.
      }
      const timer = setTimeout(() => {
        if (member.heartbeatTimer === timer) {
          member.heartbeatTimer = undefined;
        }
        this.runMemberExpiration(
          member,
          heartbeatAt,
          isCurrentMember,
          expire,
          Math.min(retryDelayMs * 2, memberExpirationRetryMaxMs),
        );
      }, retryDelayMs);
      member.heartbeatTimer = timer;
      timer.unref?.();
    };
    let expiration: Promise<void>;
    try {
      expiration = expire();
    } catch (cause) {
      retryAfterFailure(cause);
      return;
    }
    void expiration.catch(retryAfterFailure);
  }

  private activateRecoveredStreamsGroupMembers(): void {
    this.streamsGroupCoordinator.activateRecoveredStreamsGroupMembers();
  }

  private expireStreamsGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    return this.streamsGroupCoordinator.expireStreamsGroupMember(groupId, memberId, heartbeatAt);
  }

  private removeExpiredStreamsGroupMember(groupId: string, memberId: string, partition: number): Promise<void> {
    return this.streamsGroupCoordinator.removeExpiredStreamsGroupMember(groupId, memberId, partition);
  }

  describeShareGroups(
    groupIds: readonly string[],
    includeAuthorizedOperations = false,
  ): KafkaShareGroupDescribeResponse { return this.shareGroupCoordinator.describeShareGroups(groupIds, includeAuthorizedOperations); }

  describeStreamsGroups(
    groupIds: readonly string[],
    includeTopologyDescription = false,
  ): Promise<KafkaStreamsGroupDescribeResponse> {
    return this.streamsGroupCoordinator.describeStreamsGroups(groupIds, includeTopologyDescription);
  }

  shareGroupInitializedPartitions(groupId: string): readonly KafkaShareGroupStateTopicPartitions[] { return this.shareGroupCoordinator.shareGroupInitializedPartitions(groupId); }

  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> { return this.shareGroupCoordinator.alterShareGroupOffsets(request); }

  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> { return this.shareGroupCoordinator.deleteShareGroupOffsets(request); }

  private async updateShareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> { return this.shareGroupCoordinator.updateShareGroupHeartbeat(request, clientId, clientHost, partition); }

  private async persistShareGroupStateMetadata(
    partition: number,
    groupId: string,
    group: ShareGroupState,
  ): Promise<boolean> {
    const encodeTopicPartitions = (
      topics: ReadonlyMap<string, { readonly topicName: string; readonly partitions: ReadonlySet<number> }>,
    ): KafkaShareGroupStateTopicPartitions[] => [...topics]
      .sort(([left], [right]) => compareKafkaStrings(left, right))
      .map(([topicId, topic]) => ({
        topicId,
        topicName: topic.topicName,
        partitions: [...topic.partitions].sort((left, right) => left - right),
      }));
    return this.appendShareGroupRecords(partition, [{
      key: { type: 'share-group-state-partition-metadata', groupId },
      value: {
        type: 'share-group-state-partition-metadata',
        initializingTopics: encodeTopicPartitions(group.initializingTopicPartitions),
        initializedTopics: encodeTopicPartitions(group.initializedTopicPartitions),
        deletingTopics: [...group.deletingTopics]
          .sort(([left], [right]) => compareKafkaStrings(left, right))
          .map(([topicId, topicName]) => ({ topicId, topicName })),
      },
    }]);
  }

  private async initializeShareGroupStatePartitions(groupId: string, offsetPartition: number): Promise<number> {
    const group = this.shareGroups.get(groupId);
    if (!group) {
      return 0;
    }
    const requestedByTopic = new Map<string, {
      readonly topicName: string;
      readonly partitions: Map<number, KafkaShareGroupStateInitialization>;
    }>();
    for (const member of group.members.values()) {
      for (const topicName of member.subscribedTopicNames) {
        const topicId = this.logManager.getTopicId(topicName);
        if (!topicId) {
          continue;
        }
        const metadata = this.logManager.getTopicPartitionMetadata(topicName);
        if (metadata.length === 0) {
          continue;
        }
        const knownTopic = group.initializedTopicPartitions.has(topicId) ||
          group.initializingTopicPartitions.has(topicId);
        let topic = requestedByTopic.get(topicId);
        if (!topic) {
          topic = { topicName, partitions: new Map() };
          requestedByTopic.set(topicId, topic);
        }
        for (const partition of metadata) {
          if (group.initializedTopicPartitions.get(topicId)?.partitions.has(partition.partition)) {
            continue;
          }
          topic.partitions.set(partition.partition, {
            topicId,
            partition: partition.partition,
            leaderEpoch: partition.leaderEpoch,
            stateEpoch: group.groupEpoch,
            startOffset: knownTopic ? 0n : -1n,
          });
        }
      }
    }
    const pending = [...requestedByTopic.values()].flatMap((topic) => [...topic.partitions.values()]);
    if (pending.length === 0) {
      return 0;
    }

    const initializer = this.options.initializeShareGroupState;
    if (initializer) {
      let results: readonly KafkaShareGroupStateInitializationResult[];
      try {
        results = await initializer(groupId, pending);
      } catch {
        return coordinatorNotAvailable;
      }
      const failed = results.find((result) => result.errorCode !== 0);
      if (failed) {
        return failed.errorCode;
      }
      if (results.length !== pending.length) {
        return coordinatorNotAvailable;
      }
    }

    const current = this.shareGroups.get(groupId);
    if (!current) {
      return coordinatorNotAvailable;
    }
    const initialized = cloneShareGroupState(current, groupId);
    for (const [topicId, topic] of requestedByTopic) {
      const entry = initialized.initializedTopicPartitions.get(topicId) ?? {
        topicName: topic.topicName,
        partitions: new Set<number>(),
      };
      for (const partition of topic.partitions.keys()) {
        entry.partitions.add(partition);
        const initializing = initialized.initializingTopicPartitions.get(topicId);
        initializing?.partitions.delete(partition);
        if (initializing?.partitions.size === 0) {
          initialized.initializingTopicPartitions.delete(topicId);
        }
      }
      initialized.initializedTopicPartitions.set(topicId, entry);
    }
    const encodeTopicPartitions = (
      topics: ReadonlyMap<string, { readonly topicName: string; readonly partitions: ReadonlySet<number> }>,
    ): KafkaShareGroupStateTopicPartitions[] => [...topics]
      .sort(([left], [right]) => compareKafkaStrings(left, right))
      .map(([topicId, topic]) => ({
        topicId,
        topicName: topic.topicName,
        partitions: [...topic.partitions].sort((left, right) => left - right),
      }));
    const initializedTopics = encodeTopicPartitions(initialized.initializedTopicPartitions);
    const initializingTopics = encodeTopicPartitions(initialized.initializingTopicPartitions);
    const deletingTopics: KafkaShareGroupStateTopic[] = [...initialized.deletingTopics]
      .sort(([left], [right]) => compareKafkaStrings(left, right))
      .map(([topicId, topicName]) => ({ topicId, topicName }));
    const written = await this.appendShareGroupRecords(offsetPartition, [{
      key: { type: 'share-group-state-partition-metadata', groupId },
      value: {
        type: 'share-group-state-partition-metadata',
        initializingTopics,
        initializedTopics,
        deletingTopics,
      },
    }]);
    return written ? 0 : coordinatorNotAvailable;
  }

  private async leaveShareGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> { return this.shareGroupCoordinator.leaveShareGroupHeartbeat(groupId, memberId, partition); }

  private async appendShareGroupRecords(
    partition: number,
    writes: readonly ShareGroupRecordWrite[],
  ): Promise<boolean> {
    if (writes.length === 0) {
      return true;
    }
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog) {
      return false;
    }
    try {
      const timestamp = Date.now();
      const batch = encodeRecordBatch(writes.map(({ key, value }) => ({
        key: encodeShareGroupRecordKey(key),
        value: value === null ? null : encodeShareGroupRecordValue(value),
        timestamp,
      })), this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
    } catch {
      return false;
    }
    await this.refreshOffsetLogPartition(partition);
    return true;
  }

  private async joinConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.joinConsumerGroupHeartbeat(apiVersion, request, clientId, clientHost, partition); }

  private async updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.updateConsumerGroupHeartbeat(apiVersion, request, clientId, clientHost, partition); }

  private async leaveConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.leaveConsumerGroupHeartbeat(groupId, memberId, partition); }

  private async leaveStaticConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    instanceId: string | null,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.leaveStaticConsumerGroupHeartbeat(groupId, memberId, instanceId, partition); }

  private async appendConsumerGroupRecords(
    partition: number,
    writes: readonly ConsumerGroupRecordWrite[],
  ): Promise<boolean> {
    if (writes.length === 0) {
      return true;
    }
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog) {
      return false;
    }
    const timestamp = Date.now();
    try {
      const batch = encodeRecordBatch(writes.map(({ key, value }) => ({
        key: encodeConsumerGroupRecordKey(key),
        value: value === null ? null : encodeConsumerGroupRecordValue(value),
        timestamp,
      })), this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
    } catch {
      return false;
    }
    await this.refreshOffsetLogPartition(partition);
    return true;
  }

  private async appendClassicGroupMetadata(
    group: ConsumerGroup,
    assignments: ReadonlyMap<string, Uint8Array>,
  ): Promise<boolean> {
    const partition = this.partitionFor(group.groupId);
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog || !this.isCoordinatorAvailable(group.groupId)) {
      return false;
    }
    const members: KafkaClassicGroupMemberMetadata[] = [];
    for (const member of group.members.values()) {
      const subscription = member.protocols.get(group.protocolName);
      const assignment = assignments.get(member.memberId);
      if (subscription === undefined || assignment === undefined) {
        return false;
      }
      members.push({
        memberId: member.memberId,
        groupInstanceId: member.groupInstanceId,
        clientId: member.clientId,
        clientHost: member.clientHost,
        rebalanceTimeoutMs: member.rebalanceTimeoutMs,
        sessionTimeoutMs: member.sessionTimeoutMs,
        subscription,
        assignment,
      });
    }
    const currentStateTimestamp = BigInt(Date.now());
    try {
      const record = encodeRecordBatch([{
        key: encodeKafkaClassicGroupMetadataKey(group.groupId),
        value: encodeKafkaClassicGroupMetadataValue({
          protocolType: group.protocolType,
          generationId: group.generationId,
          protocolName: group.protocolName,
          leaderId: group.leaderId,
          currentStateTimestamp,
          members,
        }),
        timestamp: Date.now(),
      }], this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, record);
    } catch {
      return false;
    }
    group.currentStateTimestamp = currentStateTimestamp;
    group.persisted = true;
    try {
      await this.refreshOffsetLogPartition(partition);
      return true;
    } catch {
      return false;
    }
  }

  private queueClassicGroupMetadataTombstone(groupId: string): void {
    const partition = this.partitionFor(groupId);
    const write = this.withOffsetPartitionMutation(partition, async () => {
      const offsetLog = this.offsetsPartitions[partition];
      if (!offsetLog) {
        return false;
      }
      const batch = encodeRecordBatch([{
        key: encodeKafkaClassicGroupMetadataKey(groupId),
        value: null,
        timestamp: Date.now(),
      }], this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
      return true;
    }).then((persisted) => persisted, () => false);
    this.pendingClassicGroupWrites.add(write);
    this.pendingClassicGroupTombstones.set(groupId, write);
    void write.then(() => {
      this.pendingClassicGroupWrites.delete(write);
      if (this.pendingClassicGroupTombstones.get(groupId) === write) {
        this.pendingClassicGroupTombstones.delete(groupId);
      }
    });
  }

  private activateRecoveredClassicGroupMembers(): void {
    for (const [groupId, group] of this.groups) {
      for (const [memberId, member] of group.members) {
        if (!member.heartbeatTimer) {
          this.refreshMemberTimer(group, member);
        }
        if (memberId === group.leaderId) {
          this.offsetGroupEmptySince.delete(groupId);
        }
      }
    }
  }

  private touchConsumerGroupMember(
    groupId: string,
    memberId: string,
    member: ConsumerGroupMemberState,
  ): void { this.consumerGroupCoordinator.touchConsumerGroupMember(groupId, memberId, member); }

  private activateRecoveredConsumerGroupMembers(): void { this.consumerGroupCoordinator.activateRecoveredConsumerGroupMembers(); }

  private touchShareGroupMember(
    groupId: string,
    memberId: string,
    member: ShareGroupMemberState,
  ): void { this.shareGroupCoordinator.touchShareGroupMember(groupId, memberId, member); }

  private activateRecoveredShareGroupMembers(): void { this.shareGroupCoordinator.activateRecoveredShareGroupMembers(); }

  private async expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> { return this.shareGroupCoordinator.expireShareGroupMember(groupId, memberId, heartbeatAt); }

  private async expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> { return this.consumerGroupCoordinator.expireConsumerGroupMember(groupId, memberId, heartbeatAt); }

  listGroups(statesFilter: readonly string[], typesFilter: readonly string[]): readonly KafkaListedGroup[] {
    const stateFilter = new Set(statesFilter.map((state) => state.trim().toLowerCase()));
    const typeFilter = new Set(typesFilter.map((type) => type.trim().toLowerCase()));
    const groupIds = new Set(this.groups.keys());
    for (const groupId of this.consumerGroups.keys()) {
      groupIds.add(groupId);
    }
    for (const groupId of this.shareGroups.keys()) {
      groupIds.add(groupId);
    }
    for (const groupId of this.offsets.keys()) {
      if (this.hasCommittedOffsets(groupId) || this.hasPendingTransactionalOffsets(groupId)) {
        groupIds.add(groupId);
      }
    }
    for (const groupId of this.pendingOffsetGroupIds()) {
      groupIds.add(groupId);
    }
    const listed: KafkaListedGroup[] = [];
    for (const groupId of groupIds) {
      const consumerGroup = this.consumerGroups.get(groupId);
      if (consumerGroup) {
        const state = describeConsumerGroupState(consumerGroup);
        if ((stateFilter.size > 0 && !stateFilter.has(state.toLowerCase())) ||
          (typeFilter.size > 0 && !typeFilter.has('consumer'))) {
          continue;
        }
        listed.push({ groupId, protocolType: 'consumer', state, type: 'consumer' });
        continue;
      }
      const shareGroup = this.shareGroups.get(groupId);
      if (shareGroup) {
        const state = shareGroup.members.size === 0 ? 'Empty' : 'Stable';
        if ((stateFilter.size > 0 && !stateFilter.has(state.toLowerCase())) ||
          (typeFilter.size > 0 && !typeFilter.has('share'))) {
          continue;
        }
        listed.push({ groupId, protocolType: 'share', state, type: 'share' });
        continue;
      }
      const group = this.groups.get(groupId);
      const state = group ? describeGroupState(group.state) : 'Empty';
      if ((stateFilter.size > 0 && !stateFilter.has(state.toLowerCase())) ||
        (typeFilter.size > 0 && !typeFilter.has('classic'))) {
        continue;
      }
      listed.push({ groupId, protocolType: group?.protocolType ?? '', state, type: 'classic' });
    }
    return listed.sort((left, right) => compareKafkaStrings(left.groupId, right.groupId));
  }

  describeGroups(groupIds: readonly string[], apiVersion: number): readonly KafkaDescribedGroup[] {
    return groupIds.map((groupId) => {
      const group = this.groups.get(groupId);
      const hasOffsets = !group && (this.hasCommittedOffsets(groupId) || this.hasPendingTransactionalOffsets(groupId));
      if (!group && !hasOffsets) {
        return {
          errorCode: apiVersion >= 6 ? groupIdNotFound : 0,
          ...(apiVersion >= 6 ? { errorMessage: null } : {}),
          groupId,
          groupState: '',
          protocolType: '',
          protocolData: '',
          members: [],
          authorizedOperations: -0x8000_0000,
        };
      }
      const isStable = group?.state === 'stable';
      return {
        errorCode: 0,
        ...(apiVersion >= 6 ? { errorMessage: null } : {}),
        groupId,
        groupState: group ? describeGroupState(group.state) : 'Empty',
        protocolType: group?.protocolType ?? '',
        protocolData: isStable ? group.protocolName : '',
        members: group
          ? [...group.members.values()].map((member) => ({
            memberId: member.memberId,
            clientId: member.clientId,
            clientHost: member.clientHost,
            memberMetadata: isStable
              ? member.protocols.get(group.protocolName) ?? new Uint8Array()
              : new Uint8Array(),
            memberAssignment: isStable ? member.assignment : new Uint8Array(),
          }))
          : [],
        authorizedOperations: -0x8000_0000,
      };
    });
  }

  describeConsumerGroups(groupIds: readonly string[]): readonly KafkaDescribedConsumerGroup[] {
    return groupIds.map((groupId) => {
      const group = this.consumerGroups.get(groupId);
      if (groupId.length === 0 || !group) {
        return {
          errorCode: groupId.length === 0 ? invalidGroupId : groupIdNotFound,
          errorMessage: null,
          groupId,
          groupState: '',
          groupEpoch: 0,
          assignmentEpoch: 0,
          assignorName: '',
          members: [],
          authorizedOperations: -0x8000_0000,
        };
      }
      const assignorName = [...group.members.values()]
        .map((member) => member.metadata.serverAssignor)
        .find((assignor): assignor is string => assignor !== null) ?? this.consumerAssignors[0] ?? '';
      const describeAssignment = (
        topicPartitions: readonly KafkaConsumerGroupTopicPartitions[],
      ): KafkaDescribedConsumerGroupAssignment => ({
        topicPartitions: topicPartitions.flatMap(({ topicId, partitions }) => {
          const topicName = this.logManager.getTopicName(topicId);
          return topicName === undefined ? [] : [{ topicId, topicName, partitions: [...partitions] }];
        }),
      });
      const members = [...group.members.values()]
        .sort((left, right) => compareKafkaStrings(left.metadata.memberId, right.metadata.memberId))
        .map((member) => {
          const currentAssignment = groupConsumerGroupPartitions([
            ...flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions),
            ...flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation),
          ]);
          return {
            memberId: member.metadata.memberId,
            instanceId: member.metadata.instanceId,
            rackId: member.metadata.rackId,
            memberEpoch: member.currentAssignment.memberEpoch,
            clientId: member.metadata.clientId,
            clientHost: member.metadata.clientHost,
            subscribedTopicNames: [...member.metadata.subscribedTopicNames],
            subscribedTopicRegex: member.metadata.subscribedTopicRegex,
            assignment: describeAssignment(protocolConsumerGroupPartitions(currentAssignment)),
            targetAssignment: describeAssignment(group.targetAssignments.get(member.metadata.memberId) ?? []),
            memberType: member.metadata.classicMemberMetadata === null ? 1 : 0,
          };
        });
      return {
        errorCode: 0,
        errorMessage: null,
        groupId,
        groupState: describeConsumerGroupState(group),
        groupEpoch: group.groupEpoch,
        assignmentEpoch: group.assignmentEpoch,
        assignorName,
        members,
        authorizedOperations: -0x8000_0000,
      };
    });
  }

  async deleteGroups(groupIds: readonly string[]): Promise<readonly KafkaDeletedGroup[]> {
    const uniqueGroupIds = [...new Set(groupIds)];
    const groupLocks = new Map<string, { readonly previous: Promise<void>; readonly release: () => void }>();
    const topologyDescriptionReleases: Array<() => void> = [];
    for (const groupId of uniqueGroupIds) {
      if (groupId.length === 0) {
        continue;
      }
      const previous = this.pendingGroupDeletions.get(groupId) ?? Promise.resolve();
      let release = (): void => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      this.pendingGroupDeletions.set(groupId, previous.then(() => gate));
      groupLocks.set(groupId, { previous, release });
    }

    try {
      await Promise.all([...groupLocks.values()].map(({ previous }) => previous));
      for (const groupId of [...uniqueGroupIds].sort(compareKafkaStrings)) {
        topologyDescriptionReleases.push(
          await this.streamsGroupCoordinator.acquireStreamsTopologyDescriptionOperation(groupId),
        );
      }
      const groupsByPartition = new Map<number, string[]>();
      const immediateResults = new Map<string, KafkaDeletedGroup>();
      for (const groupId of uniqueGroupIds) {
        const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(groupId);
        const partitionGroupIds = groupsByPartition.get(partition) ?? [];
        partitionGroupIds.push(groupId);
        groupsByPartition.set(partition, partitionGroupIds);
      }

      const partitionResults = await Promise.all([...groupsByPartition].map(([partition, partitionGroupIds]) =>
        this.withOffsetPartitionMutation(partition, async () => {
          try {
            return await this.deleteGroupsFromPartition(partition, partitionGroupIds);
          } catch (cause) {
            const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
            const errorMessage = cause instanceof Error ? cause.message : null;
            return partitionGroupIds.map((groupId) => ({ groupId, errorCode, errorMessage }));
          }
        })));
      for (const results of partitionResults) {
        for (const result of results) {
          immediateResults.set(result.groupId, result);
        }
      }
      return uniqueGroupIds.map((groupId) => immediateResults.get(groupId) ?? {
        groupId,
        errorCode: coordinatorNotAvailable,
      });
    } finally {
      for (const release of topologyDescriptionReleases.reverse()) {
        release();
      }
      for (const [groupId, lock] of groupLocks) {
        lock.release();
        const pending = this.pendingGroupDeletions.get(groupId);
        if (pending) {
          void pending.then(() => {
            if (this.pendingGroupDeletions.get(groupId) === pending) {
              this.pendingGroupDeletions.delete(groupId);
            }
          });
        }
      }
    }
  }

  async joinGroup(
    request: KafkaJoinGroupRequest & {
      readonly apiVersion?: number;
      readonly clientId?: string;
      readonly clientHost?: string;
    },
    signal?: AbortSignal,
  ): Promise<JoinGroupResponse> { return this.classicGroupCoordinator.joinGroup(request, signal); }

  heartbeat(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
  }): number { return this.classicGroupCoordinator.heartbeat(request); }

  async leaveGroup(request: {
    readonly groupId: string;
    readonly members: readonly KafkaLeaveGroupMember[];
  }): Promise<KafkaLeaveGroupResponse> { return this.classicGroupCoordinator.leaveGroup(request); }

  async syncGroup(
    request: KafkaSyncGroupRequest,
    signal?: AbortSignal,
  ): Promise<SyncGroupResponse> { return this.classicGroupCoordinator.syncGroup(request, signal); }

  async commitOffsets(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitOffsets(request); }

  private async commitOffsetsWithPartitionLock(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitOffsetsWithPartitionLock(request); }

  async commitTransactionalOffsets(
    request: KafkaTxnOffsetCommitRequestV0 & { readonly apiVersion: number },
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitTransactionalOffsets(request, transactionManager); }

  private async commitTransactionalOffsetsWithPartitionLock(
    request: KafkaTxnOffsetCommitRequestV0 & { readonly apiVersion: number },
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitTransactionalOffsetsWithPartitionLock(request, transactionManager); }

  async deleteOffsets(request: KafkaOffsetDeleteRequestOptions): Promise<KafkaOffsetDeleteResponse> { return this.offsetCoordinator.deleteOffsets(request); }

  private async deleteOffsetsWithPartitionLock(
    request: KafkaOffsetDeleteRequestOptions,
    offsetLogPartition: number,
  ): Promise<KafkaOffsetDeleteResponse> { return this.offsetCoordinator.deleteOffsetsWithPartitionLock(request, offsetLogPartition); }

  async fetchOffsets(groupId: string, topics: readonly KafkaOffsetFetchTopicRequest[]): Promise<readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly committedOffset: bigint;
      readonly committedLeaderEpoch: number;
      readonly metadata: string | null;
      readonly errorCode: number;
    }[];
  }[]> { return this.offsetCoordinator.fetchOffsets(groupId, topics); }

  async fetchOffsetsResult(
    groupId: string,
    topics: readonly KafkaOffsetFetchTopicRequest[] | null,
    options: {
      readonly apiVersion?: number;
      readonly memberId?: string | null;
      readonly memberEpoch?: number;
      readonly requireStable?: boolean;
    } = {},
  ): Promise<{
    readonly errorCode: number;
    readonly topics: readonly {
      readonly name: string;
      readonly partitions: readonly {
        readonly partitionIndex: number;
        readonly committedOffset: bigint;
        readonly committedLeaderEpoch: number;
        readonly metadata: string | null;
        readonly errorCode: number;
      }[];
    }[];
  }> { return this.offsetCoordinator.fetchOffsetsResult(groupId, topics, options); }

  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    for (const group of this.groups.values()) {
      if (group.rebalanceTimer) {
        clearTimeout(group.rebalanceTimer);
        group.rebalanceTimer = undefined;
      }
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
      for (const waiter of group.joinWaiters.splice(0)) {
        this.removeJoinAbortListener(waiter);
        waiter.resolve(this.joinError(coordinatorNotAvailable, waiter.memberId));
      }
      for (const waiter of group.syncWaiters.splice(0)) {
        this.clearSyncWaiter(waiter);
        waiter.resolve(this.syncError(coordinatorNotAvailable));
      }
    }
    for (const group of this.consumerGroups.values()) {
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
    }
    for (const group of this.shareGroups.values()) {
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
    }
    this.streamsGroupCoordinator.close();
    this.groups.clear();
    this.consumerGroups.clear();
    this.shareGroups.clear();
    this.streamsGroups.clear();
    await Promise.all([...this.offsetRecoveryTails.values(), ...this.pendingClassicGroupWrites]);
  }

  private async deleteGroupsFromPartition(
    partition: number,
    groupIds: readonly string[],
  ): Promise<readonly KafkaDeletedGroup[]> {
    await this.refreshOffsetLogPartition(partition);
    let eligibleGroupIds: string[] = [];
    const results = new Map<string, KafkaDeletedGroup>();
    for (const groupId of groupIds) {
      if (!this.isCoordinatorAvailable(groupId)) {
        results.set(groupId, { groupId, errorCode: coordinatorNotAvailable });
        continue;
      }
      const group = this.groups.get(groupId);
      const consumerGroup = this.consumerGroups.get(groupId);
      const shareGroup = this.shareGroups.get(groupId);
      const streamsGroup = this.streamsGroups.get(groupId);
      if (group && group.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (consumerGroup && consumerGroup.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (shareGroup && shareGroup.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (streamsGroup && streamsGroup.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (!group && !consumerGroup && !shareGroup && !streamsGroup && !this.hasCommittedOffsets(groupId) &&
        !this.hasPendingTransactionalOffsets(groupId)) {
        results.set(groupId, { groupId, errorCode: groupIdNotFound });
        continue;
      }
      eligibleGroupIds.push(groupId);
    }
    const plugin = this.streamsGroupTopologyDescriptionPlugin;
    if (plugin && eligibleGroupIds.length > 0) {
      const pluginDeleteGroupIds = eligibleGroupIds.filter((groupId) => {
        const group = this.streamsGroups.get(groupId);
        return group !== undefined &&
          group.storedDescriptionTopologyEpoch !== storedDescriptionTopologyEpochNone;
      });
      const barrierWrites = pluginDeleteGroupIds.flatMap((groupId) => {
        const group = this.streamsGroups.get(groupId);
        if (!group || group.storedDescriptionTopologyEpoch === storedDescriptionTopologyEpochUncertain) {
          return [];
        }
        const next = cloneStreamsGroupState(group);
        next.storedDescriptionTopologyEpoch = storedDescriptionTopologyEpochUncertain;
        return [streamsGroupMetadataWrite(next)];
      });
      let deleteGroupIds = pluginDeleteGroupIds;
      if (barrierWrites.length > 0 && !await this.appendStreamsGroupRecords(partition, barrierWrites)) {
        for (const groupId of pluginDeleteGroupIds) {
          results.set(groupId, { groupId, errorCode: coordinatorNotAvailable });
        }
        deleteGroupIds = [];
      } else {
        const deleteResults = await Promise.all(deleteGroupIds.map(async (groupId) => {
          try {
            await plugin.deleteTopology(groupId);
            return { groupId, errorCode: 0 } as const;
          } catch (cause) {
            return {
              groupId,
              errorCode: groupDeletionFailed,
              errorMessage: cause instanceof Error ? cause.message : String(cause),
            } as const;
          }
        }));
        const failedDeletes = new Set<string>();
        for (const result of deleteResults) {
          if (result.errorCode !== 0) {
            failedDeletes.add(result.groupId);
            results.set(result.groupId, result);
          }
        }
        deleteGroupIds = deleteGroupIds.filter((groupId) => !failedDeletes.has(groupId));
      }
      eligibleGroupIds = eligibleGroupIds.filter((groupId) => !pluginDeleteGroupIds.includes(groupId) ||
        deleteGroupIds.includes(groupId));
    }
    if (eligibleGroupIds.length === 0) {
      return groupIds.map((groupId) => results.get(groupId) ?? { groupId, errorCode: coordinatorNotAvailable });
    }

    const offsetLog = this.offsetsPartitions[partition];
    const tombstonesByKey = new Map<string, { readonly key: Uint8Array; readonly value: null }>();
    const consumerGroupTombstones = new Map<string, KafkaConsumerGroupRecordKey>();
    const shareGroupTombstones = new Map<string, KafkaShareGroupRecordKey>();
    const streamsGroupTombstones = new Map<string, KafkaStreamsGroupRecordKey>();
    for (const groupId of eligibleGroupIds) {
      const consumerGroup = this.consumerGroups.get(groupId);
      const shareGroup = this.shareGroups.get(groupId);
      const streamsGroup = this.streamsGroups.get(groupId);
      if (consumerGroup) {
        const addConsumerGroupTombstone = (key: KafkaConsumerGroupRecordKey): void => {
          consumerGroupTombstones.set(JSON.stringify(key), key);
        };
        for (const memberId of consumerGroup.members.keys()) {
          addConsumerGroupTombstone({ type: 'member-metadata', groupId, memberId });
          addConsumerGroupTombstone({ type: 'current-assignment', groupId, memberId });
        }
        for (const memberId of consumerGroup.targetAssignments.keys()) {
          addConsumerGroupTombstone({ type: 'target-assignment', groupId, memberId });
        }
        addConsumerGroupTombstone({ type: 'target-assignment-metadata', groupId });
        addConsumerGroupTombstone({ type: 'group-metadata', groupId });
      }
      if (shareGroup) {
        const addShareGroupTombstone = (key: KafkaShareGroupRecordKey): void => {
          shareGroupTombstones.set(JSON.stringify(key), key);
        };
        for (const memberId of shareGroup.members.keys()) {
          addShareGroupTombstone({ type: 'share-group-member-metadata', groupId, memberId });
          addShareGroupTombstone({ type: 'share-group-current-assignment', groupId, memberId });
        }
        for (const memberId of shareGroup.targetAssignments.keys()) {
          addShareGroupTombstone({ type: 'share-group-target-assignment', groupId, memberId });
        }
        addShareGroupTombstone({ type: 'share-group-target-assignment-metadata', groupId });
        addShareGroupTombstone({ type: 'share-group-state-partition-metadata', groupId });
        addShareGroupTombstone({ type: 'share-group-metadata', groupId });
      }
      if (streamsGroup) {
        const addStreamsGroupTombstone = (key: KafkaStreamsGroupRecordKey): void => {
          streamsGroupTombstones.set(JSON.stringify(key), key);
        };
        for (const memberId of streamsGroup.members.keys()) {
          addStreamsGroupTombstone({ type: 'streams-group-member-metadata', groupId, memberId });
          addStreamsGroupTombstone({ type: 'streams-group-current-assignment', groupId, memberId });
        }
        for (const memberId of streamsGroup.targetAssignments.keys()) {
          addStreamsGroupTombstone({ type: 'streams-group-target-assignment', groupId, memberId });
        }
        addStreamsGroupTombstone({ type: 'streams-group-target-assignment-metadata', groupId });
        addStreamsGroupTombstone({ type: 'streams-group-topology', groupId });
        addStreamsGroupTombstone({ type: 'streams-group-metadata', groupId });
      }
      const groupOffsets = this.offsets.get(groupId);
      for (const [topic, partitions] of groupOffsets ?? []) {
        for (const partitionIndex of partitions.keys()) {
          tombstonesByKey.set(offsetKeyIdentity(groupId, topic, partitionIndex), {
            key: encodeOffsetCommitKey(groupId, topic, partitionIndex),
            value: null,
          });
        }
      }
      for (const pendingOffset of this.pendingOffsetKeysForGroup(groupId)) {
        tombstonesByKey.set(
          offsetKeyIdentity(groupId, pendingOffset.topic, pendingOffset.partitionIndex),
          {
            key: encodeOffsetCommitKey(groupId, pendingOffset.topic, pendingOffset.partitionIndex),
            value: null,
          },
        );
      }
    }
    const tombstones = [...tombstonesByKey.values()];
    const consumerRecordTombstones = [...consumerGroupTombstones.values()]
      .sort((left, right) => Number(left.type === 'group-metadata') - Number(right.type === 'group-metadata'))
      .map((key) => ({ key: encodeConsumerGroupRecordKey(key), value: null }));
    const shareRecordTombstones = [...shareGroupTombstones.values()]
      .sort((left, right) => Number(left.type === 'share-group-metadata') - Number(right.type === 'share-group-metadata'))
      .map((key) => ({ key: encodeShareGroupRecordKey(key), value: null }));
    const streamsRecordTombstones = [...streamsGroupTombstones.values()]
      .sort((left, right) => Number(left.type === 'streams-group-metadata') - Number(right.type === 'streams-group-metadata'))
      .map((key) => ({ key: encodeStreamsGroupRecordKey(key), value: null }));
    const classicGroupRecordTombstones = eligibleGroupIds.map((groupId) => ({
      key: encodeKafkaClassicGroupMetadataKey(groupId),
      value: null,
    }));
    const recordTombstones = [
      ...tombstones.map(({ key, value }) => ({ key, value })),
      ...classicGroupRecordTombstones,
      ...consumerRecordTombstones,
      ...shareRecordTombstones,
      ...streamsRecordTombstones,
    ];
    if (recordTombstones.length > 0 && !offsetLog) {
      return groupIds.map((groupId) => results.get(groupId) ?? {
        groupId,
        errorCode: coordinatorNotAvailable,
      });
    }
    if (offsetLog && recordTombstones.length > 0) {
      const timestamp = Date.now();
      let batch: Uint8Array;
      try {
        batch = encodeRecordBatch(
          recordTombstones.map((record) => ({ ...record, timestamp })),
          this.logManager.maxBatchBytes,
        );
      } catch {
        return groupIds.map((groupId) => results.get(groupId) ?? { groupId, errorCode: invalidRequest });
      }
      try {
        await this.appendOffsetLogBatch(partition, offsetLog, batch);
      } catch (cause) {
        const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        const errorMessage = cause instanceof Error ? cause.message : null;
        return groupIds.map((groupId) => results.get(groupId) ?? {
          groupId,
          errorCode,
          errorMessage,
        });
      }
      await this.refreshOffsetLogPartition(partition);
    }

    for (const groupId of eligibleGroupIds) {
      this.offsets.delete(groupId);
      const group = this.groups.get(groupId);
      if (group) {
        this.removeGroup(group, false);
      }
      const consumerGroup = this.consumerGroups.get(groupId);
      if (consumerGroup) {
        for (const member of consumerGroup.members.values()) {
          if (member.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
        }
        this.consumerGroups.delete(groupId);
      }
      const shareGroup = this.shareGroups.get(groupId);
      if (shareGroup) {
        for (const member of shareGroup.members.values()) {
          if (member.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
        }
        this.shareGroups.delete(groupId);
      }
      this.streamsGroups.delete(groupId);
      this.streamsGroupCoordinator.clearTopologyDescriptionBackoff(groupId);
      results.set(groupId, { groupId, errorCode: 0 });
    }
    return groupIds.map((groupId) => results.get(groupId) ?? { groupId, errorCode: coordinatorNotAvailable });
  }

  private async withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    const previous = this.offsetMutationTails.get(partition) ?? Promise.resolve();
    let release = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = previous.then(() => gate);
    this.offsetMutationTails.set(partition, tail);
    await previous;
    try {
      return await operation();
    } finally {
      release();
      if (this.offsetMutationTails.get(partition) === tail) {
        void tail.then(() => {
          if (this.offsetMutationTails.get(partition) === tail) {
            this.offsetMutationTails.delete(partition);
          }
        });
      }
    }
  }

  private validateOffsetCommitMember(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion?: number;
    readonly isTransactional?: boolean;
  }): number { return this.offsetCoordinator.validateOffsetCommitMember(request); }

  private validateModernOffsetCommitPartition(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly memberId: string;
      readonly apiVersion: number;
      readonly isTransactional?: boolean;
    },
    topicName: string,
    partitionIndex: number,
  ): number { return this.offsetCoordinator.validateModernOffsetCommitPartition(request, topicName, partitionIndex); }

  private validateOffsetFetchMember(request: {
    readonly groupId: string;
    readonly memberId: string | null;
    readonly memberEpoch: number;
  }): number { return this.offsetCoordinator.validateOffsetFetchMember(request); }

  private scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void { this.classicGroupCoordinator.scheduleRebalance(group, timeoutMs); }

  private refreshRebalanceTimerRef(group: ConsumerGroup): void { this.classicGroupCoordinator.refreshRebalanceTimerRef(group); }

  private maybeCompleteRebalance(group: ConsumerGroup): void { this.classicGroupCoordinator.maybeCompleteRebalance(group); }

  private beginRebalance(group: ConsumerGroup): void { this.classicGroupCoordinator.beginRebalance(group); }

  private completeRebalance(group: ConsumerGroup): void { this.classicGroupCoordinator.completeRebalance(group); }

  private selectProtocol(
    group: ConsumerGroup,
    candidate?: ReadonlyMap<string, Uint8Array>,
    replacingMemberId?: string,
  ): string | undefined { return this.classicGroupCoordinator.selectProtocol(group, candidate, replacingMemberId); }

  private maxRebalanceTimeout(group: ConsumerGroup): number { return this.classicGroupCoordinator.maxRebalanceTimeout(group); }

  private refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void { this.classicGroupCoordinator.refreshMemberTimer(group, member); }

  private removeMember(group: ConsumerGroup, memberId: string): void { this.classicGroupCoordinator.removeMember(group, memberId); }

  private removeMemberAndRebalance(group: ConsumerGroup, memberId: string): void { this.classicGroupCoordinator.removeMemberAndRebalance(group, memberId); }

  private removeGroup(group: ConsumerGroup, persistTombstone = true): void { this.classicGroupCoordinator.removeGroup(group, persistTombstone); }

  private removeJoinWaiter(group: ConsumerGroup, waiter: JoinWaiter): void { this.classicGroupCoordinator.removeJoinWaiter(group, waiter); }

  private removeJoinAbortListener(waiter: JoinWaiter): void { this.classicGroupCoordinator.removeJoinAbortListener(waiter); }

  private removeSyncWaiter(group: ConsumerGroup, waiter: SyncWaiter): void { this.classicGroupCoordinator.removeSyncWaiter(group, waiter); }

  private clearSyncWaiter(waiter: SyncWaiter): void { this.classicGroupCoordinator.clearSyncWaiter(waiter); }

  private joinError(errorCode: number, memberId: string): JoinGroupResponse { return this.classicGroupCoordinator.joinError(errorCode, memberId); }

  private syncError(errorCode: number): SyncGroupResponse { return this.classicGroupCoordinator.syncError(errorCode); }

  private syncSuccess(group: ConsumerGroup, assignment: Uint8Array): SyncGroupResponse { return this.classicGroupCoordinator.syncSuccess(group, assignment); }

  private classicMemberReservationKey(groupId: string, memberId: string): string { return this.classicGroupCoordinator.classicMemberReservationKey(groupId, memberId); }

  private prunePendingClassicMemberIds(): void { this.classicGroupCoordinator.prunePendingClassicMemberIds(); }

  private createMemberId(): string { return this.classicGroupCoordinator.createMemberId(); }

  private partitionFor(groupId: string): number {
    const partitionCount = this.offsetsPartitions.length ||
      this.logManager.getTopicPartitionMetadata(offsetsTopic).length;
    if (partitionCount === 0) {
      return -1;
    }
    let hash = 0;
    for (let index = 0; index < groupId.length; index += 1) {
      hash = (Math.imul(hash, 31) + groupId.charCodeAt(index)) | 0;
    }
    const positiveHash = hash === -0x8000_0000 ? 0 : Math.abs(hash);
    return positiveHash % partitionCount;
  }

  private isCoordinatorAvailable(groupId: string): boolean {
    if (this.closed) {
      return false;
    }
    const partition = this.partitionFor(groupId);
    if (partition < 0 || this.offsetsPartitions[partition] === undefined) {
      return false;
    }
    const leaderId = this.logManager.getTopicPartitionMetadata(offsetsTopic)[partition]?.leaderId;
    return leaderId === this.broker.nodeId;
  }

  private setOffset(groupId: string, topic: string, partition: number, value: OffsetValue): void { this.offsetCoordinator.setOffset(groupId, topic, partition, value); }

  private deleteOffset(groupId: string, topic: string, partition: number): void { this.offsetCoordinator.deleteOffset(groupId, topic, partition); }

  private getOffset(groupId: string, topic: string, partition: number): OffsetValue | undefined { return this.offsetCoordinator.getOffset(groupId, topic, partition); }

  private isOffsetGroupActive(groupId: string): boolean { return this.offsetCoordinator.isOffsetGroupActive(groupId); }

  private shouldRetainActiveGroupOffset(groupId: string, topic: string): boolean { return this.offsetCoordinator.shouldRetainActiveGroupOffset(groupId, topic); }

  private updateOffsetGroupEmptySince(
    groupId: string,
    wasActive: boolean,
    timestamp: bigint,
    memberRemoved: boolean,
  ): void { this.offsetCoordinator.updateOffsetGroupEmptySince(groupId, wasActive, timestamp, memberRemoved); }

  private hasCommittedOffsets(groupId: string): boolean { return this.offsetCoordinator.hasCommittedOffsets(groupId); }

  private hasPendingTransactionalOffsets(groupId: string): boolean { return this.offsetCoordinator.hasPendingTransactionalOffsets(groupId); }

  private hasPendingTransactionalOffset(groupId: string, topic: string, partitionIndex: number): boolean { return this.offsetCoordinator.hasPendingTransactionalOffset(groupId, topic, partitionIndex); }

  private pendingOffsetKeysForGroup(groupId: string): PendingOffsetKey[] { return this.offsetCoordinator.pendingOffsetKeysForGroup(groupId); }

  private pendingOffsetGroupIds(): Set<string> { return this.offsetCoordinator.pendingOffsetGroupIds(); }

  private addPendingTransactionalOffset(producerId: bigint, offset: PendingOffsetKey): void { this.offsetCoordinator.addPendingTransactionalOffset(producerId, offset); }

  private applyClassicGroupMetadata(groupId: string, value: KafkaClassicGroupMetadata | null): void {
    let group = this.groups.get(groupId);
    if (value === null) {
      if (group) {
        this.removeGroup(group, false);
      } else {
        this.groups.delete(groupId);
      }
      return;
    }

    if (!group) {
      group = {
        groupId,
        members: new Map(),
        joinWaiters: [],
        syncWaiters: [],
        assignments: new Map(),
        state: 'stable',
        generationId: value.generationId,
        leaderId: value.leaderId ?? '',
        protocolType: value.protocolType,
        protocolName: value.protocolName ?? '',
        currentStateTimestamp: value.currentStateTimestamp,
        persisted: true,
        rebalanceTimer: undefined,
        initialRebalanceDelay: false,
      };
    }
    if (group.rebalanceTimer) {
      clearTimeout(group.rebalanceTimer);
      group.rebalanceTimer = undefined;
    }
    for (const member of group.members.values()) {
      if (member.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
        member.heartbeatTimer = undefined;
      }
    }
    group.members.clear();
    group.assignments.clear();
    group.state = 'stable';
    group.generationId = value.generationId;
    group.leaderId = value.leaderId ?? '';
    group.protocolType = value.protocolType;
    group.protocolName = value.protocolName ?? '';
    group.currentStateTimestamp = value.currentStateTimestamp;
    group.persisted = true;
    group.initialRebalanceDelay = false;
    this.groups.set(groupId, group);

    for (const recordMember of value.members) {
      const member: GroupMember = {
        memberId: recordMember.memberId,
        groupInstanceId: recordMember.groupInstanceId,
        clientId: recordMember.clientId,
        clientHost: recordMember.clientHost,
        protocolType: value.protocolType,
        protocols: new Map([[value.protocolName ?? '', recordMember.subscription]]),
        sessionTimeoutMs: recordMember.sessionTimeoutMs,
        rebalanceTimeoutMs: recordMember.rebalanceTimeoutMs,
        joined: true,
        assignment: recordMember.assignment,
        heartbeatTimer: undefined,
      };
      group.members.set(member.memberId, member);
      group.assignments.set(member.memberId, member.assignment);
      this.refreshMemberTimer(group, member);
    }
  }

  private applyConsumerGroupRecord(
    key: KafkaConsumerGroupRecordKey,
    bytes: Uint8Array | null,
  ): void {
    if (key.type === 'group-metadata' && bytes === null) {
      const deleted = this.consumerGroups.get(key.groupId);
      if (deleted) {
        for (const member of deleted.members.values()) {
          if (member.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
        }
      }
      this.consumerGroups.delete(key.groupId);
      return;
    }

    let group = this.consumerGroups.get(key.groupId);
    if (!group) {
      group = newConsumerGroupState(key.groupId);
      this.consumerGroups.set(key.groupId, group);
    }

    if (bytes === null) {
      switch (key.type) {
        case 'member-metadata': {
          const member = group.members.get(key.memberId);
          if (member?.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
          group.members.delete(key.memberId);
          break;
        }
        case 'current-assignment': {
          const member = group.members.get(key.memberId);
          if (member) {
            member.currentAssignment = emptyConsumerGroupCurrentAssignment();
          }
          break;
        }
        case 'target-assignment':
          group.targetAssignments.delete(key.memberId);
          break;
        case 'target-assignment-metadata':
          group.assignmentEpoch = 0;
          group.assignmentTimestamp = 0n;
          break;
        case 'group-metadata':
          for (const member of group.members.values()) {
            if (member.heartbeatTimer) {
              clearTimeout(member.heartbeatTimer);
            }
          }
          this.consumerGroups.delete(key.groupId);
          break;
      }
      return;
    }

    const value = decodeConsumerGroupRecordValue(key, bytes);
    switch (key.type) {
      case 'group-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka consumer group record value type does not match its key');
        }
        group.groupEpoch = value.groupEpoch;
        group.metadataHash = value.metadataHash;
        break;
      case 'member-metadata': {
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka consumer group record value type does not match its key');
        }
        const member = group.members.get(value.memberId) ?? newConsumerGroupMemberState(value.groupId, value.memberId);
        member.metadata = value;
        group.members.set(value.memberId, member);
        break;
      }
      case 'current-assignment': {
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka consumer group record value type does not match its key');
        }
        const member = group.members.get(key.memberId) ?? newConsumerGroupMemberState(key.groupId, key.memberId);
        member.currentAssignment = value;
        group.members.set(key.memberId, member);
        break;
      }
      case 'target-assignment':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka consumer group record value type does not match its key');
        }
        group.targetAssignments.set(key.memberId, value.partitions);
        break;
      case 'target-assignment-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka consumer group record value type does not match its key');
        }
        group.assignmentEpoch = value.assignmentEpoch;
        group.assignmentTimestamp = value.assignmentTimestamp;
        break;
    }
  }

  private applyShareGroupRecord(key: KafkaShareGroupRecordKey, bytes: Uint8Array | null): void {
    if (key.type === 'share-group-metadata' && bytes === null) {
      const deleted = this.shareGroups.get(key.groupId);
      if (deleted) {
        for (const member of deleted.members.values()) {
          if (member.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
        }
      }
      this.shareGroups.delete(key.groupId);
      return;
    }
    let group = this.shareGroups.get(key.groupId);
    if (!group) {
      group = newShareGroupState(key.groupId);
      this.shareGroups.set(key.groupId, group);
    }
    if (bytes === null) {
      switch (key.type) {
        case 'share-group-member-metadata': {
          const member = group.members.get(key.memberId);
          if (member?.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
          group.members.delete(key.memberId);
          break;
        }
        case 'share-group-current-assignment': {
          const member = group.members.get(key.memberId);
          if (member) {
            member.memberEpoch = 0;
            member.previousMemberEpoch = -1;
            member.state = 0;
            member.assignedPartitions = [];
          }
          break;
        }
        case 'share-group-target-assignment':
          group.targetAssignments.delete(key.memberId);
          break;
        case 'share-group-metadata':
          group.groupEpoch = 0;
          group.metadataHash = 0n;
          break;
        case 'share-group-target-assignment-metadata':
          group.assignmentEpoch = 0;
          group.assignmentTimestamp = 0n;
          break;
        case 'share-group-state-partition-metadata':
          group.initializedTopicPartitions.clear();
          group.initializingTopicPartitions.clear();
          group.deletingTopics.clear();
          break;
      }
      return;
    }
    const value = decodeShareGroupRecordValue(key, bytes);
    switch (key.type) {
      case 'share-group-member-metadata': {
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka share group record value type does not match its key');
        }
        const member = group.members.get(key.memberId) ?? newShareGroupMemberState(key.memberId);
        member.rackId = value.rackId;
        member.clientId = value.clientId;
        member.clientHost = value.clientHost;
        member.subscribedTopicNames = [...value.subscribedTopicNames];
        group.members.set(key.memberId, member);
        break;
      }
      case 'share-group-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka share group record value type does not match its key');
        }
        group.groupEpoch = value.groupEpoch;
        group.metadataHash = value.metadataHash;
        break;
      case 'share-group-target-assignment-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka share group record value type does not match its key');
        }
        group.assignmentEpoch = value.assignmentEpoch;
        group.assignmentTimestamp = value.assignmentTimestamp;
        break;
      case 'share-group-target-assignment':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka share group record value type does not match its key');
        }
        group.targetAssignments.set(key.memberId, cloneShareTopicPartitions(value.partitions));
        break;
      case 'share-group-current-assignment': {
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka share group record value type does not match its key');
        }
        const member = group.members.get(key.memberId) ?? newShareGroupMemberState(key.memberId);
        member.memberEpoch = value.memberEpoch;
        member.previousMemberEpoch = value.previousMemberEpoch;
        member.state = value.state;
        member.assignedPartitions = cloneShareTopicPartitions(value.assignedPartitions);
        group.members.set(key.memberId, member);
        break;
      }
      case 'share-group-state-partition-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka share group record value type does not match its key');
        }
        group.initializedTopicPartitions.clear();
        for (const topic of value.initializedTopics) {
          group.initializedTopicPartitions.set(topic.topicId, {
            topicName: topic.topicName,
            partitions: new Set(topic.partitions),
          });
        }
        group.initializingTopicPartitions.clear();
        for (const topic of value.initializingTopics) {
          group.initializingTopicPartitions.set(topic.topicId, {
            topicName: topic.topicName,
            partitions: new Set(topic.partitions),
          });
        }
        group.deletingTopics.clear();
        for (const topic of value.deletingTopics) {
          group.deletingTopics.set(topic.topicId, topic.topicName);
        }
        break;
    }
  }

    private applyStreamsGroupRecord(key: KafkaStreamsGroupRecordKey, bytes: Uint8Array | null): void {
    this.streamsGroupCoordinator.applyStreamsGroupRecord(key, bytes);
  }

  private clearPendingTransactionalOffsets(producerId: bigint): void { this.offsetCoordinator.clearPendingTransactionalOffsets(producerId); }

  private async recoverOffsets(): Promise<void> {
    for (let partition = 0; partition < this.offsetsPartitions.length; partition += 1) {
      if (!this.offsetsPartitions[partition]) {
        continue;
      }
      await this.refreshOffsetLogPartition(partition);
    }
  }

  private async refreshOffsetLogPartition(partition: number): Promise<void> {
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog) {
      return;
    }
    const prior = this.offsetRecoveryTails.get(partition) ?? Promise.resolve();
    const operation = prior.then(async () => {
      await this.readPendingOffsetLogPartition(partition, offsetLog);
      await this.readCommittedOffsetLog(partition, offsetLog);
    });
    this.offsetRecoveryTails.set(partition, operation.then(() => undefined, () => undefined));
    await operation;
  }

  private offsetLogNeedsRecovery(partition: number): boolean {
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog) {
      return false;
    }
    const committedCursor = this.offsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    const pendingCursor = this.pendingOffsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    return committedCursor < offsetLog.logEndOffset || pendingCursor < offsetLog.logEndOffset;
  }

  private async readPendingOffsetLogPartition(partition: number, offsetLog: KafkaPartitionLog): Promise<void> {
    let offset = this.pendingOffsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    if (offset < offsetLog.logStartOffset) {
      offset = offsetLog.logStartOffset;
    }
    this.pendingOffsetLogCursors.set(partition, offset);
    while (offset < offsetLog.logEndOffset) {
      const fetched = await offsetLog.fetch(offset, this.logManager.maxBatchBytes, false, 0);
      if (!fetched.records) {
        if (offset >= offsetLog.logEndOffset) {
          break;
        }
        throw new KafkaProtocolError('Kafka consumer offset log ended before its log end offset');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > offsetLog.logEndOffset) {
        throw new KafkaProtocolError('Kafka consumer offset log has an invalid pending offset sequence');
      }
      for (const record of decoded.records) {
        if (record.isControlBatch) {
          this.clearPendingTransactionalOffsets(record.producerId);
          continue;
        }
        if (!record.isTransactional || !record.key) {
          continue;
        }
        const key = decodeCoordinatorRecordKey(record.key);
        if (key.kind === 'offset-commit') {
          this.addPendingTransactionalOffset(record.producerId, {
            groupId: key.groupId,
            topic: key.topic,
            partitionIndex: key.partitionIndex,
          });
        }
      }
      offset = decoded.nextOffset;
      this.pendingOffsetLogCursors.set(partition, offset);
    }
  }

  private async readCommittedOffsetLog(partition: number, offsetLog: KafkaPartitionLog): Promise<void> {
    let offset = this.offsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    if (offset < offsetLog.logStartOffset) {
      offset = offsetLog.logStartOffset;
    }
    const abortedOffsets = this.abortedOffsetTransactions.get(partition) ?? new Map<string, bigint[]>();
    this.abortedOffsetTransactions.set(partition, abortedOffsets);
    while (offset < offsetLog.logEndOffset) {
      const fetched = await offsetLog.fetch(offset, this.logManager.maxBatchBytes, true, 1);
      if (!fetched.records) {
        if (offset >= fetched.lastStableOffset) {
          break;
        }
        throw new KafkaProtocolError('Kafka consumer offset log ended before its last stable offset');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset ||
        decoded.nextOffset > fetched.lastStableOffset) {
        throw new KafkaProtocolError('Kafka consumer offset log has an invalid stable offset sequence');
      }
      for (const aborted of fetched.abortedTransactions ?? []) {
        const key = aborted.producerId.toString();
        const firstOffsets = abortedOffsets.get(key) ?? [];
        if (!firstOffsets.includes(aborted.firstOffset)) {
          firstOffsets.push(aborted.firstOffset);
          firstOffsets.sort((left, right) => left < right ? -1 : left > right ? 1 : 0);
          abortedOffsets.set(key, firstOffsets);
        }
      }
      const controlMarkers = new Map<string, number>();
      for (const batch of decoded.batches) {
        if (batch.isControlBatch && batch.controlRecordType !== undefined) {
          controlMarkers.set(`${batch.producerId}:${batch.baseOffset}`, batch.controlRecordType);
        }
      }
      for (const record of decoded.records) {
        if (record.isControlBatch) {
          this.clearPendingTransactionalOffsets(record.producerId);
          if (controlMarkers.get(`${record.producerId}:${record.offset}`) === 0) {
            const key = record.producerId.toString();
            const firstOffsets = abortedOffsets.get(key);
            const abortedIndex = firstOffsets?.findIndex((firstOffset) => firstOffset <= record.offset) ?? -1;
            if (firstOffsets && abortedIndex >= 0) {
              firstOffsets.splice(abortedIndex, 1);
              if (firstOffsets.length === 0) {
                abortedOffsets.delete(key);
              }
            }
          }
          continue;
        }
        if (record.isTransactional && (abortedOffsets.get(record.producerId.toString()) ?? [])
          .some((firstOffset) => firstOffset <= record.offset)) {
          continue;
        }
        if (!record.key) {
          throw new KafkaProtocolError('Kafka consumer offset record has a null key');
        }
        const key = decodeCoordinatorRecordKey(record.key);
        if (key.kind === 'classic-group') {
          const wasActive = this.isOffsetGroupActive(key.groupId);
          const metadata = record.value === null
            ? null
            : decodeKafkaClassicGroupMetadataValue(record.value);
          this.applyClassicGroupMetadata(key.groupId, metadata);
          this.updateOffsetGroupEmptySince(key.groupId, wasActive, record.timestamp, record.value === null);
          continue;
        }
        if (key.kind === 'consumer-group') {
          const wasActive = this.isOffsetGroupActive(key.recordKey.groupId);
          this.applyConsumerGroupRecord(key.recordKey, record.value);
          this.updateOffsetGroupEmptySince(
            key.recordKey.groupId,
            wasActive,
            record.timestamp,
            key.recordKey.type === 'member-metadata' && record.value === null,
          );
          continue;
        }
        if (key.kind === 'share-group') {
          this.applyShareGroupRecord(key.recordKey, record.value);
          continue;
        }
        if (key.kind === 'streams-group') {
          this.applyStreamsGroupRecord(key.recordKey, record.value);
          continue;
        }
        if (key.kind !== 'offset-commit') {
          continue;
        }
        if (record.value === null) {
          this.deleteOffset(key.groupId, key.topic, key.partitionIndex);
          continue;
        }
        const value = decodeOffsetCommitValue(record.value);
        this.setOffset(key.groupId, key.topic, key.partitionIndex, value);
      }
      offset = decoded.nextOffset;
      this.offsetLogCursors.set(partition, offset);
    }
  }
}



function describeGroupState(state: ConsumerGroup['state']): string {
  switch (state) {
    case 'preparing':
      return 'PreparingRebalance';
    case 'completing':
      return 'CompletingRebalance';
    case 'stable':
      return 'Stable';
  }
}

function describeConsumerGroupState(group: ConsumerGroupState): string {
  if (group.members.size === 0) {
    return 'Empty';
  }
  if (group.groupEpoch > group.assignmentEpoch) {
    return 'Assigning';
  }
  if ([...group.members.values()].some((member) =>
    member.currentAssignment.state !== 0 || member.currentAssignment.memberEpoch !== group.assignmentEpoch)) {
    return 'Reconciling';
  }
  return 'Stable';
}

















type CoordinatorRecordKey =
  | { readonly kind: 'other'; readonly recordType: number }
  | { readonly kind: 'classic-group'; readonly groupId: string }
  | {
    readonly kind: 'offset-commit';
    readonly groupId: string;
    readonly topic: string;
    readonly partitionIndex: number;
  }
  | { readonly kind: 'consumer-group'; readonly recordKey: KafkaConsumerGroupRecordKey }
  | { readonly kind: 'share-group'; readonly recordKey: KafkaShareGroupRecordKey }
  | { readonly kind: 'streams-group'; readonly recordKey: KafkaStreamsGroupRecordKey };

function decodeCoordinatorRecordKey(bytes: Uint8Array): CoordinatorRecordKey {
  const decoder = new KafkaDecoder(bytes);
  const recordType = decoder.readInt16();
  if (recordType !== 1) {
    const recordBody = decoder.readRawBytes(decoder.remaining);
    const classicGroupRecordKey = decodeKafkaClassicGroupMetadataKey(recordType, recordBody);
    if (classicGroupRecordKey !== null) {
      return { kind: 'classic-group', groupId: classicGroupRecordKey.groupId };
    }
    const consumerGroupRecordKey = decodeConsumerGroupRecordKey(recordType, recordBody);
    if (consumerGroupRecordKey !== null) {
      return { kind: 'consumer-group', recordKey: consumerGroupRecordKey };
    }
    const shareGroupRecordKey = decodeShareGroupRecordKey(recordType, recordBody);
    if (shareGroupRecordKey !== null) {
      return { kind: 'share-group', recordKey: shareGroupRecordKey };
    }
    const streamsGroupRecordKey = decodeStreamsGroupRecordKey(recordType, recordBody);
    return streamsGroupRecordKey === null
      ? { kind: 'other', recordType }
      : { kind: 'streams-group', recordKey: streamsGroupRecordKey };
  }
  const key = {
    kind: 'offset-commit' as const,
    groupId: decoder.readString(),
    topic: decoder.readString(),
    partitionIndex: decoder.readInt32(),
  };
  decoder.expectEnd('Kafka OffsetCommitKey record');
  if (key.groupId.length === 0 || key.topic.length === 0 || key.partitionIndex < 0) {
    throw new KafkaProtocolError('Kafka consumer offset log contains an invalid OffsetCommitKey');
  }
  return key;
}

function decodeOffsetCommitValue(bytes: Uint8Array): OffsetValue {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version < 0 || version > 4) {
    throw new KafkaProtocolError(`Kafka consumer offset log contains unsupported value version ${version}`);
  }
  const offset = decoder.readInt64();
  const leaderEpoch = version >= 3 ? decoder.readInt32() : -1;
  const metadata = version >= 4 ? decoder.readCompactString() : decoder.readString();
  const commitTimestamp = decoder.readInt64();
  let expiresAt = commitTimestamp + BigInt(defaultOffsetRetentionMs);
  if (version === 1) {
    const expireTimestamp = decoder.readInt64();
    expiresAt = expireTimestamp === -1n
      ? commitTimestamp + BigInt(defaultOffsetRetentionMs)
      : expireTimestamp;
  }
  let topicId: string | undefined;
  if (version >= 4) {
    const fields = decoder.readTaggedFields();
    const topicIdBytes = fields.get(0);
    if (topicIdBytes !== undefined) {
      if (topicIdBytes.byteLength !== 16) {
        throw new KafkaProtocolError('Kafka OffsetCommitValue topic ID tag must contain 16 bytes');
      }
      topicId = Buffer.from(topicIdBytes).toString('base64url');
    }
  }
  decoder.expectEnd('Kafka OffsetCommitValue record');
  return {
    offset,
    leaderEpoch,
    metadata,
    committedAt: commitTimestamp,
    retentionMs: expiresAt - commitTimestamp,
    expiresAt,
    ...(topicId === undefined ? {} : { topicId }),
  };
}
