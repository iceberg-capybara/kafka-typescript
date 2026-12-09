import { RE2JS, RE2JSCompileException, RE2JSSyntaxException } from 're2js';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import {
  decodeConsumerSubscription,
  type KafkaJoinGroupRequest,
  type KafkaLeaveGroupMember,
  type KafkaLeaveGroupResponse,
  type KafkaSyncGroupRequest,
} from '../protocol/consumer.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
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
  type KafkaConsumerGroupMemberMetadataRecord,
  type KafkaConsumerGroupRecordKey,
  type KafkaConsumerGroupRecordTopicPartitions,
  type KafkaConsumerGroupRecordValue,
} from '../protocol/consumer-group-record.js';
import type {
  KafkaConsumerGroupAssignment,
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
  type KafkaShareGroupRecordValue,
  type KafkaShareGroupStateTopic,
  type KafkaShareGroupStateTopicPartitions,
} from '../protocol/share-group-record.js';
import {
  decodeStreamsGroupRecordKey,
  decodeStreamsGroupRecordValue,
  encodeStreamsGroupRecordKey,
  encodeStreamsGroupRecordValue,
  type KafkaStreamsGroupMemberMetadataRecord,
  type KafkaStreamsGroupRecordKey,
  type KafkaStreamsGroupRecordTaskIds,
  type KafkaStreamsGroupRecordValue,
} from '../protocol/streams-group-record.js';
import type {
  KafkaStreamsGroupAssignment,
  KafkaStreamsGroupDescribeTopology,
  KafkaStreamsGroupDescribedGroup,
  KafkaStreamsGroupDescribeResponse,
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupKeyValue,
  KafkaStreamsGroupTaskIds,
  KafkaStreamsGroupTopology,
  KafkaStreamsGroupTopologyDescription,
  KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  KafkaStreamsGroupTopologyDescriptionUpdateResponse,
} from '../protocol/streams-group.js';
import type {
  KafkaDescribedShareGroup,
  KafkaDescribedShareGroupMember,
  KafkaShareGroupAssignment,
  KafkaShareGroupDescribeResponse,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
  KafkaShareTopicPartitions,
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

const offsetsTopic = '__consumer_offsets';
const defaultOffsetsTopicPartitions = 50;
const defaultOffsetRetentionMs = 7 * 24 * 60 * 60 * 1000;
const maxOffsetMetadataBytes = 4096;
const zeroKafkaTopicId = Buffer.alloc(16).toString('base64url');
const coordinatorNotAvailable = 15;
const requestTimedOut = 7;
const illegalGeneration = 22;
const inconsistentGroupProtocol = 23;
const invalidGroupId = 24;
const nonEmptyGroup = 68;
const groupSubscribedToTopic = 86;
const unknownMemberId = 25;
const memberIdRequired = 79;
const invalidSessionTimeout = 26;
const rebalanceInProgress = 27;
const offsetMetadataTooLarge = 12;
const invalidCommitOffsetSize = 28;
const unknownTopicOrPartition = 3;
const invalidTopic = 17;
const invalidRequest = 42;
const groupIdNotFound = 69;
const groupMaxSizeReached = 81;
const fencedInstanceId = 82;
const unsupportedVersion = 35;
const unknownTopicId = 100;
const fencedMemberEpoch = 110;
const unreleasedInstanceId = 111;
const unsupportedAssignor = 112;
const invalidRegularExpression = 128;
const unstableOffsetCommit = 88;
const groupDeletionFailed = 134;
const streamsTopologyDescriptionUpdateFailed = 135;
const storedDescriptionTopologyEpochNone = -1;
const storedDescriptionTopologyEpochUncertain = -2;
const topologyDescriptionInitialRetryMs = 30_000;
const topologyDescriptionMaxRetryMs = 60 * 60 * 1_000;
const maxInt64 = (1n << 63n) - 1n;
const memberExpirationRetryBaseMs = 1_000;
const memberExpirationRetryMaxMs = 30_000;

export interface KafkaCoordinatorAddress {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaGroupCoordinatorOptions {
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

export interface KafkaShareGroupStateInitialization {
  readonly topicId: string;
  readonly partition: number;
  readonly leaderEpoch: number;
  readonly stateEpoch: number;
  readonly startOffset: bigint;
}

export interface KafkaShareGroupStateInitializationResult {
  readonly topicId: string;
  readonly partition: number;
  readonly errorCode: number;
}

export interface KafkaShareGroupStateDeletion {
  readonly topicId: string;
  readonly partition: number;
}

export interface KafkaShareGroupStateDeletionResult extends KafkaShareGroupStateDeletion {
  readonly errorCode: number;
}

interface GroupMember {
  readonly memberId: string;
  groupInstanceId: string | null;
  clientId: string;
  clientHost: string;
  protocolType: string;
  protocols: Map<string, Uint8Array>;
  sessionTimeoutMs: number;
  rebalanceTimeoutMs: number;
  joined: boolean;
  assignment: Uint8Array;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
}

interface JoinGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly generationId: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly leader: string;
  readonly memberId: string;
  readonly skipAssignment: boolean;
  readonly members: readonly {
    readonly memberId: string;
    readonly groupInstanceId: string | null;
    readonly metadata: Uint8Array;
  }[];
}

interface SyncGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly assignment: Uint8Array;
}

interface JoinWaiter {
  readonly memberId: string;
  readonly resolve: (response: JoinGroupResponse) => void;
  readonly signal: AbortSignal | undefined;
  readonly onAbort: (() => void) | undefined;
}

interface SyncWaiter {
  readonly memberId: string;
  readonly resolve: (response: SyncGroupResponse) => void;
  readonly timer: ReturnType<typeof setTimeout>;
  readonly signal: AbortSignal | undefined;
  readonly onAbort: (() => void) | undefined;
}

interface ConsumerGroup {
  readonly groupId: string;
  readonly members: Map<string, GroupMember>;
  readonly joinWaiters: JoinWaiter[];
  readonly syncWaiters: SyncWaiter[];
  readonly assignments: Map<string, Uint8Array>;
  state: 'preparing' | 'completing' | 'stable';
  generationId: number;
  leaderId: string;
  protocolType: string;
  protocolName: string;
  currentStateTimestamp: bigint;
  persisted: boolean;
  rebalanceTimer: ReturnType<typeof setTimeout> | undefined;
  initialRebalanceDelay: boolean;
}

interface OffsetValue {
  readonly offset: bigint;
  readonly leaderEpoch: number;
  readonly metadata: string;
  readonly committedAt: bigint;
  readonly retentionMs: bigint;
  readonly expiresAt: bigint;
  readonly topicId?: string;
}

type ConsumerGroupCurrentAssignment = Extract<
  KafkaConsumerGroupRecordValue,
  { readonly type: 'current-assignment' }
>;

interface ConsumerGroupMemberState {
  metadata: KafkaConsumerGroupMemberMetadataRecord;
  currentAssignment: ConsumerGroupCurrentAssignment;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastHeartbeatAt: number;
}

interface ConsumerGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  readonly members: Map<string, ConsumerGroupMemberState>;
  readonly targetAssignments: Map<string, readonly KafkaConsumerGroupTopicPartitions[]>;
}

interface ShareGroupMemberState {
  readonly memberId: string;
  rackId: string | null;
  clientId: string;
  clientHost: string;
  subscribedTopicNames: string[];
  memberEpoch: number;
  previousMemberEpoch: number;
  state: number;
  assignedPartitions: KafkaShareTopicPartitions[];
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastHeartbeatAt: number;
}

interface ShareGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  readonly members: Map<string, ShareGroupMemberState>;
  readonly targetAssignments: Map<string, KafkaShareTopicPartitions[]>;
  readonly initializedTopicPartitions: Map<string, { readonly topicName: string; readonly partitions: Set<number> }>;
  readonly initializingTopicPartitions: Map<string, { readonly topicName: string; readonly partitions: Set<number> }>;
  readonly deletingTopics: Map<string, string>;
}

type StreamsGroupMemberAssignment = Extract<
  KafkaStreamsGroupRecordValue,
  { readonly type: 'streams-group-current-assignment' }
>;
type StreamsGroupTargetAssignment = Extract<
  KafkaStreamsGroupRecordValue,
  { readonly type: 'streams-group-target-assignment' }
>;

interface StreamsGroupMemberState {
  metadata: KafkaStreamsGroupMemberMetadataRecord | null;
  currentAssignment: StreamsGroupMemberAssignment | null;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastHeartbeatAt: number;
}

interface StreamsGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  validatedTopologyEpoch: number;
  lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[] | null;
  storedDescriptionTopologyEpoch: number;
  failedDescriptionTopologyEpoch: number;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  topology: KafkaStreamsGroupTopology | null;
  readonly members: Map<string, StreamsGroupMemberState>;
  readonly targetAssignments: Map<string, StreamsGroupTargetAssignment>;
}

interface ConsumerGroupRecordWrite {
  readonly key: KafkaConsumerGroupRecordKey;
  readonly value: KafkaConsumerGroupRecordValue | null;
}

interface ShareGroupRecordWrite {
  readonly key: KafkaShareGroupRecordKey;
  readonly value: KafkaShareGroupRecordValue | null;
}

interface StreamsGroupRecordWrite {
  readonly key: KafkaStreamsGroupRecordKey;
  readonly value: KafkaStreamsGroupRecordValue | null;
}

interface PendingOffsetKey {
  readonly groupId: string;
  readonly topic: string;
  readonly partitionIndex: number;
}

export interface KafkaOffsetCommitPartitionRequest {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly committedMetadata: string | null;
}

export interface KafkaOffsetCommitTopicRequest {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetCommitPartitionRequest[];
}

export interface KafkaOffsetFetchTopicRequest {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly number[];
}

interface OffsetCommitResponseTopic {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export class KafkaGroupCoordinator {
  private readonly groups = new Map<string, ConsumerGroup>();
  private readonly pendingClassicMemberIds = new Map<string, number>();
  private readonly consumerGroups = new Map<string, ConsumerGroupState>();
  private readonly shareGroups = new Map<string, ShareGroupState>();
  private readonly streamsGroups = new Map<string, StreamsGroupState>();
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
  private readonly streamsTopologyDescriptionOperationTails = new Map<string, Promise<void>>();
  private readonly streamsTopologyDescriptionBackoffs = new Map<string, {
    readonly topologyEpoch: number;
    readonly retryAtMs: number;
    readonly retryDelayMs: number;
  }>();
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
  private nextMemberId = 0;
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
    if (!Number.isInteger(this.consumerHeartbeatIntervalMs) || this.consumerHeartbeatIntervalMs < 1 ||
      !Number.isInteger(this.consumerSessionTimeoutMs) || this.consumerSessionTimeoutMs < 1 ||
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
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    if (request.groupId.length === 0) {
      return consumerHeartbeatError(invalidGroupId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const validationError = validateConsumerGroupHeartbeatRequest(apiVersion, request);
    if (validationError !== 0) {
      return consumerHeartbeatError(validationError);
    }

    let memberId = request.memberId;
    if (memberId.length === 0 && apiVersion === 0) {
      do {
        memberId = `consumer-${this.broker.nodeId}-${this.nextMemberId}`;
        this.nextMemberId += 1;
      } while (this.consumerGroups.get(request.groupId)?.members.has(memberId));
    }
    if (memberId.length === 0) {
      return consumerHeartbeatError(invalidRequest);
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return consumerHeartbeatError(coordinatorNotAvailable);
      }
      const classicGroup = this.groups.get(request.groupId);
      if (classicGroup && classicGroup.members.size > 0) {
        return consumerHeartbeatError(inconsistentGroupProtocol);
      }
      if (request.memberEpoch === -2) {
        return this.leaveStaticConsumerGroupHeartbeat(
          request.groupId,
          memberId,
          request.instanceId,
          partition,
        );
      }
      if (request.memberEpoch === -1) {
        if (request.instanceId !== null) {
          const staticMember = [...(this.consumerGroups.get(request.groupId)?.members.values() ?? [])]
            .find((member) => member.metadata.instanceId === request.instanceId);
          if (!staticMember) {
            return consumerHeartbeatError(unknownMemberId);
          }
          if (staticMember.metadata.memberId !== memberId) {
            return consumerHeartbeatError(fencedInstanceId);
          }
          return this.leaveConsumerGroupHeartbeat(request.groupId, staticMember.metadata.memberId, partition);
        }
        return this.leaveConsumerGroupHeartbeat(request.groupId, memberId, partition);
      }
      if (request.memberEpoch === 0) {
        return this.joinConsumerGroupHeartbeat(
          apiVersion,
          { ...request, memberId },
          clientId,
          clientHost,
          partition,
        );
      }
      return this.updateConsumerGroupHeartbeat(
        apiVersion,
        { ...request, memberId },
        clientId,
        clientHost,
        partition,
      );
    });
  }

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
    if (request.groupId.length === 0) {
      return streamsHeartbeatError(invalidGroupId, request.memberId, request.memberEpoch);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    const validationError = validateStreamsGroupHeartbeatRequest(apiVersion, request);
    if (validationError !== 0) {
      return streamsHeartbeatError(validationError, request.memberId, request.memberEpoch);
    }
    const partition = this.partitionFor(request.groupId);
    const response = await this.withOffsetPartitionMutation(partition, async () => {
      try {
        await this.refreshOffsetLogPartition(partition);
      } catch {
        return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
      }
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
      }
      if ((this.groups.get(request.groupId)?.members.size ?? 0) > 0 ||
        this.consumerGroups.has(request.groupId) || this.shareGroups.has(request.groupId)) {
        return streamsHeartbeatError(inconsistentGroupProtocol, request.memberId, request.memberEpoch);
      }
      if (request.memberEpoch === -1 || request.memberEpoch === -2) {
        return this.leaveStreamsGroupHeartbeat(apiVersion, request, partition);
      }
      return this.updateStreamsGroupHeartbeat(apiVersion, request, clientId, clientHost, partition);
    });
    if (apiVersion < 1 || request.memberEpoch < 0 || response.errorCode !== 0) {
      return response;
    }
    return {
      ...response,
      topologyDescriptionRequired: this.isStreamsTopologyDescriptionRequired(request.groupId),
    };
  }

  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    const errorResponse = (errorCode: number, errorMessage: string | null = null) => ({
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
    });
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return errorResponse(coordinatorNotAvailable);
    }
    const plugin = this.streamsGroupTopologyDescriptionPlugin;
    if (!plugin) {
      return errorResponse(unsupportedVersion,
        'The broker has no Streams group topology description plugin configured.');
    }
    if (!request.groupId || !request.memberId || !request.topologyDescription ||
      !Number.isSafeInteger(request.topologyEpoch) || request.topologyEpoch < 0) {
      return errorResponse(invalidRequest, 'The Streams topology description update request is invalid.');
    }

    const release = await this.acquireStreamsTopologyDescriptionOperation(request.groupId);
    try {
      const partition = this.partitionFor(request.groupId);
      const validationError = await this.withOffsetPartitionMutation(partition, async () => {
        try {
          await this.refreshOffsetLogPartition(partition);
        } catch {
          return coordinatorNotAvailable;
        }
        const group = this.streamsGroups.get(request.groupId);
        if (!group) {
          return groupIdNotFound;
        }
        const member = group.members.get(request.memberId);
        if (!member?.metadata || !member.currentAssignment) {
          return unknownMemberId;
        }
        if (group.topology?.epoch !== request.topologyEpoch) {
          return invalidRequest;
        }
        if (group.storedDescriptionTopologyEpoch !== storedDescriptionTopologyEpochUncertain) {
          const next = cloneStreamsGroupState(group);
          next.storedDescriptionTopologyEpoch = storedDescriptionTopologyEpochUncertain;
          return await this.appendStreamsGroupRecords(partition, [streamsGroupMetadataWrite(next)])
            ? 0
            : coordinatorNotAvailable;
        }
        return 0;
      });
      if (validationError !== 0) {
        return errorResponse(validationError);
      }

      let pluginFailed = false;
      let pluginFailure: unknown;
      try {
        await plugin.setTopology(request.groupId, request.topologyEpoch, request.topologyDescription);
      } catch (cause) {
        pluginFailed = true;
        pluginFailure = cause;
      }
      if (pluginFailed) {
        if (pluginFailure instanceof KafkaStreamsTopologyDescriptionPermanentFailure) {
          const persisted = await this.persistStreamsTopologyDescriptionState(
            request.groupId,
            undefined,
            request.topologyEpoch,
          );
          if (!persisted) {
            return errorResponse(coordinatorNotAvailable);
          }
          this.streamsTopologyDescriptionBackoffs.delete(request.groupId);
        } else {
          this.armStreamsTopologyDescriptionBackoff(request.groupId, request.topologyEpoch);
        }
        return errorResponse(
          streamsTopologyDescriptionUpdateFailed,
          pluginFailure instanceof Error ? pluginFailure.message : String(pluginFailure),
        );
      }

      const persisted = await this.persistStreamsTopologyDescriptionState(
        request.groupId,
        request.topologyEpoch,
        undefined,
      );
      if (!persisted) {
        try {
          await plugin.deleteTopology(request.groupId);
        } catch {
          // The durable uncertain epoch keeps the entry eligible for a later cleanup attempt.
        }
        return errorResponse(coordinatorNotAvailable);
      }
      this.streamsTopologyDescriptionBackoffs.delete(request.groupId);
      return errorResponse(0);
    } finally {
      release();
    }
  }

  private isStreamsTopologyDescriptionRequired(groupId: string): boolean {
    if (!this.streamsGroupTopologyDescriptionPlugin) {
      return false;
    }
    const group = this.streamsGroups.get(groupId);
    const topologyEpoch = group?.topology?.epoch;
    if (!group || topologyEpoch === undefined) {
      return false;
    }
    const backoff = this.streamsTopologyDescriptionBackoffs.get(groupId);
    if (backoff?.topologyEpoch === topologyEpoch && backoff.retryAtMs > Date.now()) {
      return false;
    }
    if (backoff && backoff.topologyEpoch !== topologyEpoch) {
      this.streamsTopologyDescriptionBackoffs.delete(groupId);
    }
    return group.storedDescriptionTopologyEpoch !== topologyEpoch &&
      group.failedDescriptionTopologyEpoch !== topologyEpoch;
  }

  private armStreamsTopologyDescriptionBackoff(groupId: string, topologyEpoch: number): void {
    const previous = this.streamsTopologyDescriptionBackoffs.get(groupId);
    const retryDelayMs = previous?.topologyEpoch === topologyEpoch
      ? Math.min(previous.retryDelayMs * 2, topologyDescriptionMaxRetryMs)
      : topologyDescriptionInitialRetryMs;
    this.streamsTopologyDescriptionBackoffs.set(groupId, {
      topologyEpoch,
      retryDelayMs,
      retryAtMs: Date.now() + retryDelayMs,
    });
  }

  private async persistStreamsTopologyDescriptionState(
    groupId: string,
    storedEpoch: number | undefined,
    failedEpoch: number | undefined,
  ): Promise<boolean> {
    const partition = this.partitionFor(groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      try {
        await this.refreshOffsetLogPartition(partition);
      } catch {
        return false;
      }
      const group = this.streamsGroups.get(groupId);
      if (!group) {
        return false;
      }
      const next = cloneStreamsGroupState(group);
      if (storedEpoch !== undefined) {
        next.storedDescriptionTopologyEpoch = storedEpoch;
      }
      if (failedEpoch !== undefined) {
        next.failedDescriptionTopologyEpoch = Math.max(next.failedDescriptionTopologyEpoch, failedEpoch);
      }
      return await this.appendStreamsGroupRecords(partition, [streamsGroupMetadataWrite(next)]);
    });
  }

  private async acquireStreamsTopologyDescriptionOperation(groupId: string): Promise<() => void> {
    const previous = this.streamsTopologyDescriptionOperationTails.get(groupId) ?? Promise.resolve();
    let release = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = previous.then(() => gate);
    this.streamsTopologyDescriptionOperationTails.set(groupId, tail);
    await previous;
    return () => {
      release();
      if (this.streamsTopologyDescriptionOperationTails.get(groupId) === tail) {
        void tail.then(() => {
          if (this.streamsTopologyDescriptionOperationTails.get(groupId) === tail) {
            this.streamsTopologyDescriptionOperationTails.delete(groupId);
          }
        });
      }
    };
  }

  private async updateStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    const previous = this.streamsGroups.get(request.groupId);
    const previousMember = previous?.members.get(request.memberId);
    const joining = request.memberEpoch === 0;
    if (!joining && (!previousMember || !previousMember.metadata)) {
      return streamsHeartbeatError(previous ? unknownMemberId : groupIdNotFound, request.memberId, request.memberEpoch);
    }
    if (joining && previousMember?.metadata && previousMember.metadata.instanceId !== request.instanceId) {
      return streamsHeartbeatError(fencedMemberEpoch, request.memberId, request.memberEpoch);
    }
    if (joining && request.instanceId !== null && previousMember?.metadata?.instanceId === request.instanceId &&
      previousMember.currentAssignment?.memberEpoch !== -2) {
      return streamsHeartbeatError(unreleasedInstanceId, request.memberId, request.memberEpoch);
    }
    const staticReplacement = joining && request.instanceId !== null
      ? [...(previous?.members.entries() ?? [])].find(([memberId, member]) =>
        memberId !== request.memberId && member.metadata?.instanceId === request.instanceId)
      : undefined;
    if (staticReplacement && staticReplacement[1].currentAssignment?.memberEpoch !== -2) {
      return streamsHeartbeatError(unreleasedInstanceId, request.memberId, request.memberEpoch);
    }
    if (!previousMember && !staticReplacement && (previous?.members.size ?? 0) >= this.streamsGroupMaxSize) {
      return streamsHeartbeatError(groupMaxSizeReached, request.memberId, request.memberEpoch);
    }
    if (request.instanceId !== null) {
      const staticMember = [...(previous?.members.values() ?? [])]
        .find((member) => member.metadata?.instanceId === request.instanceId);
      if (staticMember && staticMember.metadata?.memberId !== request.memberId && !joining) {
        return streamsHeartbeatError(fencedInstanceId, request.memberId, request.memberEpoch);
      }
    }
    const previousEpoch = previousMember?.currentAssignment?.memberEpoch ?? 0;
    if (!joining && request.memberEpoch > previousEpoch) {
      return streamsHeartbeatError(fencedMemberEpoch, request.memberId, request.memberEpoch);
    }
    if (!joining && request.memberEpoch < previousEpoch &&
      (request.memberEpoch !== previousMember?.currentAssignment?.previousMemberEpoch ||
        !previousMember?.currentAssignment || !streamsOwnedTasksFitAssignment(request, previousMember.currentAssignment))) {
      return streamsHeartbeatError(fencedMemberEpoch, request.memberId, request.memberEpoch);
    }

    const next = previous ? cloneStreamsGroupState(previous) : newStreamsGroupState(request.groupId);
    if (staticReplacement) {
      next.members.delete(staticReplacement[0]);
      next.targetAssignments.delete(staticReplacement[0]);
      next.members.set(request.memberId, {
        ...staticReplacement[1],
        metadata: null,
        currentAssignment: staticReplacement[1].currentAssignment
          ? resetStreamsStaticMemberAssignment(staticReplacement[1].currentAssignment)
          : null,
      });
    }
    const existingTopology = next.topology;
    if (request.topology) {
      const topologyError = validateStreamsGroupTopology(request.topology);
      if (topologyError !== 0) {
        return streamsHeartbeatError(topologyError, request.memberId, request.memberEpoch);
      }
      if (existingTopology && request.topology.epoch < existingTopology.epoch) {
        return streamsHeartbeatError(fencedMemberEpoch, request.memberId, request.memberEpoch);
      }
      if (existingTopology && request.topology.epoch === existingTopology.epoch &&
        !streamsTopologyEqual(existingTopology, request.topology)) {
        return streamsHeartbeatError(invalidRequest, request.memberId, request.memberEpoch);
      }
      next.topology = request.topology;
    } else if (joining && !existingTopology) {
      return streamsHeartbeatError(invalidRequest, request.memberId, request.memberEpoch);
    }

    const priorMetadata = previousMember?.metadata ?? staticReplacement?.[1].metadata;
    const memberMetadata: KafkaStreamsGroupMemberMetadataRecord = {
      type: 'streams-group-member-metadata',
      groupId: request.groupId,
      memberId: request.memberId,
      instanceId: request.instanceId ?? priorMetadata?.instanceId ?? null,
      rackId: request.rackId ?? priorMetadata?.rackId ?? null,
      clientId,
      clientHost,
      rebalanceTimeoutMs: request.rebalanceTimeoutMs === -1
        ? priorMetadata?.rebalanceTimeoutMs ?? -1
        : request.rebalanceTimeoutMs,
      topologyEpoch: request.topology?.epoch ?? priorMetadata?.topologyEpoch ?? existingTopology?.epoch ?? -1,
      processId: request.processId ?? priorMetadata?.processId ?? '',
      userEndpoint: request.userEndpoint
        ? { ...request.userEndpoint }
        : priorMetadata?.userEndpoint ? { ...priorMetadata.userEndpoint } : null,
      clientTags: request.clientTags ? [...request.clientTags] : [...(priorMetadata?.clientTags ?? [])],
    };
    const member = next.members.get(request.memberId) ?? newStreamsGroupMemberState();
    const memberMetadataChanged = !member.metadata || !streamsMemberMetadataEqual(member.metadata, memberMetadata);
    member.metadata = memberMetadata;
    next.members.set(request.memberId, member);

    const internalTopicsReady = next.topology
      ? await this.configureStreamsInternalTopics(next.topology)
      : false;
    const computedTarget = computeStreamsGroupTargetAssignments(next, this.logManager);
    const target = internalTopicsReady
      ? computedTarget
      : {
        ...computedTarget,
        assignments: new Map([...next.members]
          .filter(([, streamMember]) => streamMember.metadata !== null)
          .map(([memberId]) => [memberId, { activeTasks: [], standbyTasks: [], warmupTasks: [] }])),
        validatedTopologyEpoch: -1,
      };
    const assignmentsChanged = !streamsTargetAssignmentsEqual(next.targetAssignments, target.assignments);
    const topologyChanged = !streamsTopologyEqual(existingTopology, next.topology);
    const memberAdded = !previousMember?.metadata;
    const metadataChanged = memberMetadataChanged || memberAdded;
    const groupChanged = memberAdded || metadataChanged || topologyChanged || assignmentsChanged ||
      next.validatedTopologyEpoch !== target.validatedTopologyEpoch || next.metadataHash !== target.metadataHash ||
      next.groupEpoch > next.assignmentEpoch;
    const previousCurrentAssignment = previousMember?.currentAssignment ?? staticReplacement?.[1].currentAssignment;
    const targetAssignmentEpoch = groupChanged ? (previous?.groupEpoch ?? 0) + 1 : next.assignmentEpoch;
    if (groupChanged) {
      next.groupEpoch = targetAssignmentEpoch;
      next.assignmentEpoch = targetAssignmentEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
      next.metadataHash = target.metadataHash;
      next.validatedTopologyEpoch = target.validatedTopologyEpoch;
      next.lastAssignmentConfigs = [{ key: 'streams.assignor.name', value: 'round-robin' }];
      next.targetAssignments.clear();
      for (const [memberId, assignment] of target.assignments) {
        next.targetAssignments.set(memberId, {
          type: 'streams-group-target-assignment',
          ...assignment,
        });
      }
    }

    const currentOwners = collectStreamsCurrentActiveTaskOwners(next);
    const ownedTasks = streamsOwnedTasksFromHeartbeat(request);
    const updatedCurrentAssignment = reconcileStreamsCurrentAssignment(
      next.members.get(request.memberId)?.currentAssignment ?? null,
      target.assignments.get(request.memberId) ?? emptyStreamsGroupTargetAssignment(),
      targetAssignmentEpoch,
      currentOwners,
      ownedTasks,
    );
    if (!updatedCurrentAssignment) {
      return streamsHeartbeatError(fencedMemberEpoch, request.memberId, request.memberEpoch);
    }
    const currentAssignmentChanged = !streamsCurrentAssignmentsEqual(
      next.members.get(request.memberId)?.currentAssignment,
      updatedCurrentAssignment,
    );
    const writes: StreamsGroupRecordWrite[] = [];
    if (staticReplacement) {
      writes.push(
        { key: { type: 'streams-group-member-metadata', groupId: request.groupId, memberId: staticReplacement[0] }, value: null },
        { key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: staticReplacement[0] }, value: null },
        { key: { type: 'streams-group-target-assignment', groupId: request.groupId, memberId: staticReplacement[0] }, value: null },
      );
    }
    if (groupChanged) {
      writes.push({
        key: { type: 'streams-group-metadata', groupId: request.groupId },
        value: {
          type: 'streams-group-metadata',
          groupEpoch: next.groupEpoch,
          metadataHash: next.metadataHash,
          validatedTopologyEpoch: next.validatedTopologyEpoch,
          lastAssignmentConfigs: next.lastAssignmentConfigs,
          storedDescriptionTopologyEpoch: next.storedDescriptionTopologyEpoch,
          failedDescriptionTopologyEpoch: next.failedDescriptionTopologyEpoch,
        },
      });
      if (topologyChanged && next.topology) {
        writes.push({
          key: { type: 'streams-group-topology', groupId: request.groupId },
          value: { type: 'streams-group-topology', topology: next.topology },
        });
      }
    }
    if (memberMetadataChanged) {
      writes.push({
        key: { type: 'streams-group-member-metadata', groupId: request.groupId, memberId: request.memberId },
        value: memberMetadata,
      });
    }
    if (groupChanged) {
      writes.push({
        key: { type: 'streams-group-target-assignment-metadata', groupId: request.groupId },
        value: {
          type: 'streams-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      });
      for (const write of targetAssignmentRecordWrites(request.groupId, target.assignments)) {
        writes.push(write);
      }
    }
    if (currentAssignmentChanged) {
      writes.push({
        key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: request.memberId },
        value: updatedCurrentAssignment,
      });
    }
    if (writes.length === 0) {
      const existingMember = this.streamsGroups.get(request.groupId)?.members.get(request.memberId);
      if (existingMember) {
        this.touchStreamsGroupMember(request.groupId, request.memberId, existingMember);
      }
      return streamsHeartbeatSuccess(
        request.memberId,
        existingMember?.currentAssignment ?? null,
        this.streamsGroupHeartbeatIntervalMs,
        apiVersion,
        joining || request.memberEpoch < (existingMember?.currentAssignment?.memberEpoch ?? 0),
      );
    }
    if (!await this.appendStreamsGroupRecords(partition, writes)) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    const committedMember = this.streamsGroups.get(request.groupId)?.members.get(request.memberId);
    if (!committedMember) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    this.touchStreamsGroupMember(request.groupId, request.memberId, committedMember);
    return streamsHeartbeatSuccess(
      request.memberId,
      committedMember.currentAssignment,
      this.streamsGroupHeartbeatIntervalMs,
      apiVersion,
      joining || !streamsCurrentAssignmentsEqual(previousCurrentAssignment, committedMember.currentAssignment),
    );
  }

  private async leaveStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    const group = this.streamsGroups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member?.metadata || !member.currentAssignment) {
      return streamsHeartbeatError(group ? unknownMemberId : groupIdNotFound, request.memberId, request.memberEpoch);
    }
    if (request.instanceId !== null && member.metadata.instanceId !== request.instanceId) {
      return streamsHeartbeatError(fencedInstanceId, request.memberId, request.memberEpoch);
    }
    if (request.memberEpoch === -2) {
      if (request.instanceId === null) {
        return streamsHeartbeatError(invalidRequest, request.memberId, request.memberEpoch);
      }
      const current = member.currentAssignment;
      const leaving: StreamsGroupMemberAssignment = {
        ...current,
        memberEpoch: -2,
        previousMemberEpoch: current.memberEpoch,
        activeTasks: resetStreamsAssignmentEpochs(current.activeTasks),
        standbyTasks: resetStreamsAssignmentEpochs(current.standbyTasks),
        warmupTasks: resetStreamsAssignmentEpochs(current.warmupTasks),
        activeTasksPendingRevocation: resetStreamsAssignmentEpochs(current.activeTasksPendingRevocation),
        standbyTasksPendingRevocation: resetStreamsAssignmentEpochs(current.standbyTasksPendingRevocation),
        warmupTasksPendingRevocation: resetStreamsAssignmentEpochs(current.warmupTasksPendingRevocation),
      };
      const written = await this.appendStreamsGroupRecords(partition, [{
        key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: request.memberId },
        value: leaving,
      }]);
      if (!written) {
        return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
      }
      this.touchStreamsGroupMember(request.groupId, request.memberId, member);
      return streamsHeartbeatSuccess(request.memberId, member.currentAssignment, 0, apiVersion, false, -2);
    }

    const next = cloneStreamsGroupState(group);
    const removed = next.members.get(request.memberId);
    if (!removed) {
      return streamsHeartbeatError(unknownMemberId, request.memberId, request.memberEpoch);
    }
    if (removed.heartbeatTimer) {
      clearTimeout(removed.heartbeatTimer);
    }
    next.members.delete(request.memberId);
    next.targetAssignments.delete(request.memberId);
    const target = computeStreamsGroupTargetAssignments(next, this.logManager);
    next.groupEpoch += 1;
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = BigInt(Date.now());
    next.metadataHash = target.metadataHash;
    next.validatedTopologyEpoch = target.validatedTopologyEpoch;
    next.targetAssignments.clear();
    for (const [memberId, assignment] of target.assignments) {
      next.targetAssignments.set(memberId, { type: 'streams-group-target-assignment', ...assignment });
    }
    const writes: StreamsGroupRecordWrite[] = [
      { key: { type: 'streams-group-member-metadata', groupId: request.groupId, memberId: request.memberId }, value: null },
      { key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: request.memberId }, value: null },
      { key: { type: 'streams-group-target-assignment', groupId: request.groupId, memberId: request.memberId }, value: null },
      {
        key: { type: 'streams-group-metadata', groupId: request.groupId },
        value: {
          type: 'streams-group-metadata',
          groupEpoch: next.groupEpoch,
          metadataHash: next.metadataHash,
          validatedTopologyEpoch: next.validatedTopologyEpoch,
          lastAssignmentConfigs: next.lastAssignmentConfigs,
          storedDescriptionTopologyEpoch: next.storedDescriptionTopologyEpoch,
          failedDescriptionTopologyEpoch: next.failedDescriptionTopologyEpoch,
        },
      },
      {
        key: { type: 'streams-group-target-assignment-metadata', groupId: request.groupId },
        value: {
          type: 'streams-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      },
    ];
    for (const write of targetAssignmentRecordWrites(request.groupId, target.assignments)) {
      writes.push(write);
    }
    if (!await this.appendStreamsGroupRecords(partition, writes)) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    return streamsHeartbeatSuccess(request.memberId, null, 0, apiVersion, false, -1);
  }

  private async appendStreamsGroupRecords(
    partition: number,
    writes: readonly StreamsGroupRecordWrite[],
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
        key: encodeStreamsGroupRecordKey(key),
        value: value === null ? null : encodeStreamsGroupRecordValue(value),
        timestamp,
      })), this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
      return true;
    } catch {
      return false;
    }
  }

  private async configureStreamsInternalTopics(topology: KafkaStreamsGroupTopology): Promise<boolean> {
    const topicNames = this.logManager.listTopics().map(({ name }) => name);
    const topicSpecs = new Map<string, {
      partitions: number;
      replicationFactor: number;
      configs: Map<string, string>;
    }>();
    const describedRepartitionSinks = new Set(topology.subtopologies.flatMap(({ repartitionSinkTopics }) =>
      repartitionSinkTopics));
    const describedRepartitionSources = new Set(topology.subtopologies.flatMap(({ repartitionSourceTopics }) =>
      repartitionSourceTopics.map(({ name }) => name)));
    if ([...describedRepartitionSinks].some((name) => !describedRepartitionSources.has(name))) {
      return false;
    }

    for (const subtopology of topology.subtopologies) {
      const sourceNames = new Set(subtopology.sourceTopics);
      for (const pattern of subtopology.sourceTopicRegex) {
        const regex = compileConsumerGroupRegex(pattern);
        if (!regex) {
          return false;
        }
        for (const topicName of topicNames) {
          if (regex.matches(topicName)) {
            sourceNames.add(topicName);
          }
        }
      }
      let inferredPartitions = 0;
      for (const topicName of sourceNames) {
        inferredPartitions = Math.max(inferredPartitions, this.logManager.getTopicPartitionMetadata(topicName).length);
      }
      for (const topic of subtopology.repartitionSourceTopics) {
        inferredPartitions = Math.max(
          inferredPartitions,
          topic.partitions,
          this.logManager.getTopicPartitionMetadata(topic.name).length,
        );
      }
      for (const topic of [...subtopology.repartitionSourceTopics, ...subtopology.stateChangelogTopics]) {
        const partitionCount = topic.partitions > 0 ? topic.partitions : inferredPartitions;
        if (partitionCount < 1) {
          return false;
        }
        const existing = topicSpecs.get(topic.name);
        const configs = new Map(existing?.configs ?? []);
        for (const config of topic.topicConfigs) {
          configs.set(config.key, config.value);
        }
        topicSpecs.set(topic.name, {
          partitions: Math.max(existing?.partitions ?? 0, partitionCount),
          replicationFactor: topic.replicationFactor > 0
            ? topic.replicationFactor
            : existing?.replicationFactor ?? this.streamsGroupDefaultReplicationFactor,
          configs,
        });
      }
    }

    const results = await Promise.all([...topicSpecs].map(async ([name, spec]) => {
      try {
        const currentPartitions = this.logManager.getTopicPartitionMetadata(name).length;
        if (currentPartitions >= spec.partitions) {
          return true;
        }
        if (currentPartitions > 0) {
          const expansion = await this.logManager.createPartitions(
            name,
            spec.partitions,
            this.streamsGroupInternalTopicCreationTimeoutMs,
            null,
            false,
          );
          return expansion.status === 'expanded' ||
            (expansion.status === 'invalid-count' && expansion.currentCount >= spec.partitions);
        }
        const result = await this.logManager.createTopicIfAbsent(
          name,
          spec.partitions,
          this.streamsGroupInternalTopicCreationTimeoutMs,
          spec.replicationFactor,
          undefined,
          spec.configs,
        );
        return result.committed;
      } catch {
        return false;
      }
    }));
    return results.every(Boolean);
  }

  private touchStreamsGroupMember(groupId: string, memberId: string, member: StreamsGroupMemberState): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.lastHeartbeatAt = Date.now();
    const heartbeatAt = member.lastHeartbeatAt;
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      this.runMemberExpiration(
        member,
        heartbeatAt,
        () => this.streamsGroups.get(groupId)?.members.get(memberId) === member,
        () => this.expireStreamsGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.streamsGroupSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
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
    for (const [groupId, group] of this.streamsGroups) {
      for (const [memberId, member] of group.members) {
        if (member.metadata) {
          this.touchStreamsGroupMember(groupId, memberId, member);
        }
      }
    }
  }

  private async expireStreamsGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    if (this.closed) {
      return;
    }
    const partition = this.partitionFor(groupId);
    await this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      const member = this.streamsGroups.get(groupId)?.members.get(memberId);
      if (!member || member.lastHeartbeatAt !== heartbeatAt ||
        Date.now() - heartbeatAt < this.streamsGroupSessionTimeoutMs) {
        return;
      }
      await this.removeExpiredStreamsGroupMember(groupId, memberId, partition);
    });
  }

  private async removeExpiredStreamsGroupMember(groupId: string, memberId: string, partition: number): Promise<void> {
    await this.leaveStreamsGroupHeartbeat(1, {
      groupId,
      memberId,
      memberEpoch: -1,
      endpointInformationEpoch: 0,
      instanceId: null,
      rackId: null,
      rebalanceTimeoutMs: -1,
      topology: null,
      activeTasks: null,
      standbyTasks: null,
      warmupTasks: null,
      processId: null,
      userEndpoint: null,
      clientTags: null,
      taskOffsets: null,
      taskEndOffsets: null,
      shutdownApplication: false,
    }, partition);
  }

  describeShareGroups(
    groupIds: readonly string[],
    includeAuthorizedOperations = false,
  ): KafkaShareGroupDescribeResponse {
    return {
      throttleTimeMs: 0,
      groups: groupIds.map((groupId): KafkaDescribedShareGroup => {
        const group = this.shareGroups.get(groupId);
        if (!group) {
          return {
            errorCode: groupIdNotFound,
            errorMessage: null,
            groupId,
            groupState: '',
            groupEpoch: 0,
            assignmentEpoch: 0,
            assignorName: 'simple',
            members: [],
            authorizedOperations: -0x8000_0000,
          };
        }
        return {
          errorCode: 0,
          errorMessage: null,
          groupId,
          groupState: group.members.size === 0 ? 'Empty' : 'Stable',
          groupEpoch: group.groupEpoch,
          assignmentEpoch: group.assignmentEpoch,
          assignorName: 'simple',
          members: [...group.members.values()]
            .sort((left, right) => compareKafkaStrings(left.memberId, right.memberId))
            .map((member): KafkaDescribedShareGroupMember => ({
              memberId: member.memberId,
              rackId: member.rackId,
              memberEpoch: member.memberEpoch,
              clientId: member.clientId,
              clientHost: member.clientHost,
              subscribedTopicNames: [...member.subscribedTopicNames],
              assignment: describeShareGroupAssignment(member.assignedPartitions, this.logManager),
            })),
          authorizedOperations: includeAuthorizedOperations ? 0 : -0x8000_0000,
        };
      }),
    };
  }

  describeStreamsGroups(
    groupIds: readonly string[],
    includeTopologyDescription = false,
  ): Promise<KafkaStreamsGroupDescribeResponse> {
    const topicNames = this.logManager.listTopics().map(({ name }) => name);
    const response: KafkaStreamsGroupDescribeResponse = {
      throttleTimeMs: 0,
      groups: groupIds.map((groupId): KafkaStreamsGroupDescribedGroup => {
        const group = this.streamsGroups.get(groupId);
        if (!group) {
          return {
            errorCode: groupId.length === 0 ? invalidGroupId : groupIdNotFound,
            errorMessage: groupId.length === 0 ? 'GroupId cannot be empty.' : 'Streams group ' + groupId + ' not found.',
            groupId,
            groupState: '',
            groupEpoch: 0,
            assignmentEpoch: 0,
            topology: null,
            members: [],
            authorizedOperations: -0x8000_0000,
            topologyDescription: null,
            topologyDescriptionStatus: 0,
            assignorName: null,
          };
        }

        const describeTasks = (tasks: {
          readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
          readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
          readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
        } | null | undefined): KafkaStreamsGroupAssignment => {
          const copyTasks = (items: readonly KafkaStreamsGroupTaskIds[]) => items
            .map(({ subtopologyId, partitions }) => ({
              subtopologyId,
              partitions: [...partitions].sort((left, right) => left - right),
            }))
            .sort((left, right) => compareKafkaStrings(left.subtopologyId, right.subtopologyId));
          return {
            activeTasks: copyTasks(tasks?.activeTasks ?? []),
            standbyTasks: copyTasks(tasks?.standbyTasks ?? []),
            warmupTasks: copyTasks(tasks?.warmupTasks ?? []),
          };
        };

        const describedTopology: KafkaStreamsGroupDescribeTopology | null = group.topology === null
          ? null
          : {
            epoch: group.topology.epoch,
            subtopologies: group.topology.subtopologies.map((subtopology) => {
              const sourceTopics = new Set(subtopology.sourceTopics);
              for (const pattern of subtopology.sourceTopicRegex) {
                const regex = compileConsumerGroupRegex(pattern);
                if (!regex) {
                  throw new KafkaProtocolError('Kafka streams group topology contains an invalid source topic regex');
                }
                for (const topicName of topicNames) {
                  if (regex.matches(topicName)) {
                    sourceTopics.add(topicName);
                  }
                }
              }
              return {
                subtopologyId: subtopology.subtopologyId,
                sourceTopics: [...sourceTopics].sort(compareKafkaStrings),
                repartitionSinkTopics: [...subtopology.repartitionSinkTopics].sort(compareKafkaStrings),
                stateChangelogTopics: subtopology.stateChangelogTopics.map((topic) => ({
                  ...topic,
                  topicConfigs: [...topic.topicConfigs],
                })),
                repartitionSourceTopics: subtopology.repartitionSourceTopics.map((topic) => ({
                  ...topic,
                  topicConfigs: [...topic.topicConfigs],
                })),
              };
            }),
          };
        const members = [...group.members.values()]
          .filter((member): member is StreamsGroupMemberState & { metadata: KafkaStreamsGroupMemberMetadataRecord } =>
            member.metadata !== null)
          .sort((left, right) => compareKafkaStrings(left.metadata.memberId, right.metadata.memberId));
        const groupState = members.length === 0
          ? 'Empty'
          : group.topology === null || group.topology.epoch !== group.validatedTopologyEpoch
            ? 'NotReady'
            : group.groupEpoch > group.assignmentEpoch
              ? 'Assigning'
              : members.some((member) => member.currentAssignment?.state !== 1 ||
                member.currentAssignment.memberEpoch !== group.assignmentEpoch)
                ? 'Reconciling'
                : 'Stable';
        const assignorName = group.lastAssignmentConfigs?.find(({ key }) => key === 'streams.assignor.name')?.value ??
          'round-robin';
        return {
          errorCode: 0,
          errorMessage: null,
          groupId,
          groupState,
          groupEpoch: group.groupEpoch,
          assignmentEpoch: group.assignmentEpoch,
          topology: describedTopology,
          members: members.map(({ metadata, currentAssignment }) => ({
            memberId: metadata.memberId,
            memberEpoch: currentAssignment?.memberEpoch ?? 0,
            instanceId: metadata.instanceId,
            rackId: metadata.rackId,
            clientId: metadata.clientId,
            clientHost: metadata.clientHost,
            topologyEpoch: metadata.topologyEpoch,
            processId: metadata.processId,
            userEndpoint: metadata.userEndpoint,
            clientTags: [...metadata.clientTags]
              .sort((left, right) => compareKafkaStrings(left.key, right.key)),
            taskOffsets: [],
            taskEndOffsets: [],
            assignment: describeTasks(currentAssignment),
            targetAssignment: describeTasks(group.targetAssignments.get(metadata.memberId)),
            isClassic: false,
          })),
          authorizedOperations: -0x8000_0000,
          topologyDescription: null,
          topologyDescriptionStatus: includeTopologyDescription ? 1 : 0,
          assignorName,
        };
      }),
    };
    const plugin = this.streamsGroupTopologyDescriptionPlugin;
    if (!includeTopologyDescription || !plugin) {
      return Promise.resolve(response);
    }
    return Promise.all(response.groups.map(async (describedGroup): Promise<KafkaStreamsGroupDescribedGroup> => {
      if (describedGroup.errorCode !== 0) {
        return describedGroup;
      }
      const group = this.streamsGroups.get(describedGroup.groupId);
      const topologyEpoch = group?.topology?.epoch;
      if (!group || topologyEpoch === undefined || group.storedDescriptionTopologyEpoch !== topologyEpoch) {
        return { ...describedGroup, topologyDescription: null, topologyDescriptionStatus: 1 };
      }
      try {
        const topologyDescription = await plugin.getTopology(describedGroup.groupId, topologyEpoch);
        return topologyDescription === null
          ? { ...describedGroup, topologyDescription: null, topologyDescriptionStatus: 1 }
          : { ...describedGroup, topologyDescription, topologyDescriptionStatus: 3 };
      } catch {
        return { ...describedGroup, topologyDescription: null, topologyDescriptionStatus: 2 };
      }
    })).then((groups) => ({ ...response, groups }));
  }

  shareGroupInitializedPartitions(groupId: string): readonly KafkaShareGroupStateTopicPartitions[] {
    const group = this.shareGroups.get(groupId);
    if (!group) {
      return [];
    }
    return [...group.initializedTopicPartitions]
      .sort(([left], [right]) => compareKafkaStrings(left, right))
      .map(([topicId, topic]) => ({
        topicId,
        topicName: topic.topicName,
        partitions: [...topic.partitions].sort((left, right) => left - right),
      }));
  }

  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    if (request.groupId.length === 0) {
      return { throttleTimeMs: 0, errorCode: invalidGroupId, errorMessage: null, responses: [] };
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      try {
        await this.refreshOffsetLogPartition(partition);
      } catch {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      if (!this.shareGroups.has(request.groupId) &&
        (this.groups.has(request.groupId) || this.consumerGroups.has(request.groupId))) {
        return { throttleTimeMs: 0, errorCode: groupIdNotFound, errorMessage: null, responses: [] };
      }
      const previous = this.shareGroups.get(request.groupId);
      if (previous && previous.members.size > 0) {
        return { throttleTimeMs: 0, errorCode: nonEmptyGroup, errorMessage: null, responses: [] };
      }
      const group = previous ?? newShareGroupState(request.groupId);
      const responseTopics: KafkaAlterShareGroupOffsetsResponse['responses'][number][] = [];
      const resetTargets: KafkaShareGroupStateInitialization[] = [];
      const topicNames = new Map<string, string>();
      for (const topic of request.topics) {
        const topicId = this.logManager.getTopicId(topic.topicName) ?? zeroKafkaTopicId;
        const metadata = topicId === zeroKafkaTopicId
          ? []
          : this.logManager.getTopicPartitionMetadata(topic.topicName);
        const partitions = topic.partitions.map((requested) => {
          const partitionMetadata = metadata[requested.partitionIndex];
          if (topicId === zeroKafkaTopicId || requested.partitionIndex < 0 || !partitionMetadata) {
            return {
              partitionIndex: requested.partitionIndex,
              errorCode: unknownTopicOrPartition,
              errorMessage: null,
            };
          }
          resetTargets.push({
            topicId,
            partition: requested.partitionIndex,
            leaderEpoch: partitionMetadata.leaderEpoch,
            stateEpoch: group.groupEpoch,
            startOffset: requested.startOffset,
          });
          topicNames.set(topicId, topic.topicName);
          return { partitionIndex: requested.partitionIndex, errorCode: 0, errorMessage: null };
        });
        responseTopics.push({ topicName: topic.topicName, topicId, partitions });
      }

      if (resetTargets.length === 0) {
        return { throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: responseTopics };
      }

      const initializing = cloneShareGroupState(group, request.groupId);
      for (const target of resetTargets) {
        const topicName = topicNames.get(target.topicId) ?? this.logManager.getTopicName(target.topicId) ?? '';
        const entry = initializing.initializingTopicPartitions.get(target.topicId) ?? {
          topicName,
          partitions: new Set<number>(),
        };
        entry.partitions.add(target.partition);
        initializing.initializingTopicPartitions.set(target.topicId, entry);
        initializing.deletingTopics.delete(target.topicId);
      }
      if (!await this.persistShareGroupStateMetadata(partition, request.groupId, initializing)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }

      let initializationResults: readonly KafkaShareGroupStateInitializationResult[];
      try {
        initializationResults = this.options.alterShareGroupOffsetsState
          ? await this.options.alterShareGroupOffsetsState(request.groupId, resetTargets)
          : resetTargets.map(({ topicId, partition: partitionIndex }) => ({ topicId, partition: partitionIndex, errorCode: 0 }));
      } catch (cause) {
        const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        const targetKeys = new Set(resetTargets.map((target) =>
          shareStateIdentityKey(target.topicId, target.partition)));
        const errorMessage = cause instanceof Error ? cause.message : null;
        return {
          throttleTimeMs: 0,
          errorCode,
          errorMessage,
          responses: responseTopics.map((topic) => ({
            ...topic,
            partitions: topic.partitions.map((partitionResult) =>
              targetKeys.has(shareStateIdentityKey(topic.topicId, partitionResult.partitionIndex))
                ? { ...partitionResult, errorCode, errorMessage }
                : partitionResult),
          })),
        };
      }
      const errors = new Map<string, number>();
      for (const result of initializationResults) {
        errors.set(shareStateIdentityKey(result.topicId, result.partition), result.errorCode);
      }
      for (const target of resetTargets) {
        const key = shareStateIdentityKey(target.topicId, target.partition);
        if (!errors.has(key)) {
          errors.set(key, coordinatorNotAvailable);
        }
      }

      const completed = cloneShareGroupState(
        this.shareGroups.get(request.groupId) ?? initializing,
        request.groupId,
      );
      for (const target of resetTargets) {
        const topicName = topicNames.get(target.topicId) ?? '';
        const key = shareStateIdentityKey(target.topicId, target.partition);
        const errorCode = errors.get(key) ?? coordinatorNotAvailable;
        if (errorCode === 0) {
          const initializingTopic = completed.initializingTopicPartitions.get(target.topicId);
          initializingTopic?.partitions.delete(target.partition);
          if (initializingTopic?.partitions.size === 0) {
            completed.initializingTopicPartitions.delete(target.topicId);
          }
          const initializedTopic = completed.initializedTopicPartitions.get(target.topicId) ?? {
            topicName,
            partitions: new Set<number>(),
          };
          initializedTopic.partitions.add(target.partition);
          completed.initializedTopicPartitions.set(target.topicId, initializedTopic);
        } else {
          const initializingTopic = completed.initializingTopicPartitions.get(target.topicId) ?? {
            topicName,
            partitions: new Set<number>(),
          };
          initializingTopic.partitions.add(target.partition);
          completed.initializingTopicPartitions.set(target.topicId, initializingTopic);
        }
      }
      if (!await this.persistShareGroupStateMetadata(partition, request.groupId, completed)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      const responses = responseTopics.map((topic) => ({
        ...topic,
        partitions: topic.partitions.map((partitionResult) => ({
          ...partitionResult,
          errorCode: errors.get(shareStateIdentityKey(topic.topicId, partitionResult.partitionIndex)) ??
            partitionResult.errorCode,
        })),
      }));
      return { throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses };
    });
  }

  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    if (request.groupId.length === 0) {
      return { throttleTimeMs: 0, errorCode: invalidGroupId, errorMessage: null, responses: [] };
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      try {
        await this.refreshOffsetLogPartition(partition);
      } catch {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      const group = this.shareGroups.get(request.groupId);
      if (!group || this.groups.has(request.groupId) || this.consumerGroups.has(request.groupId)) {
        return { throttleTimeMs: 0, errorCode: groupIdNotFound, errorMessage: null, responses: [] };
      }
      if (group.members.size > 0) {
        return { throttleTimeMs: 0, errorCode: nonEmptyGroup, errorMessage: null, responses: [] };
      }

      const responseTopics: KafkaDeleteShareGroupOffsetsResponse['responses'][number][] = [];
      const deleteTargets: KafkaShareGroupStateDeletion[] = [];
      const topicTargets = new Map<string, { readonly topicName: string; readonly partitions: Set<number> }>();
      for (const topic of request.topics) {
        const topicId = this.logManager.getTopicId(topic.topicName) ?? zeroKafkaTopicId;
        const metadata = topicId === zeroKafkaTopicId
          ? []
          : this.logManager.getTopicPartitionMetadata(topic.topicName);
        const initialized = group.initializedTopicPartitions.get(topicId);
        const isDeleting = group.deletingTopics.has(topicId);
        if (topicId === zeroKafkaTopicId || metadata.length === 0) {
          responseTopics.push({
            topicName: topic.topicName,
            topicId,
            errorCode: unknownTopicOrPartition,
            errorMessage: null,
          });
        } else if (!initialized && !isDeleting) {
          responseTopics.push({
            topicName: topic.topicName,
            topicId,
            errorCode: unknownTopicOrPartition,
            errorMessage: 'There is no offset information to delete.',
          });
        } else {
          const partitions = isDeleting
            ? new Set(metadata.map((_, index) => index))
            : new Set(initialized?.partitions ?? []);
          topicTargets.set(topicId, { topicName: topic.topicName, partitions });
          for (const partitionIndex of partitions) {
            deleteTargets.push({ topicId, partition: partitionIndex });
          }
          responseTopics.push({ topicName: topic.topicName, topicId, errorCode: 0, errorMessage: null });
        }
      }

      if (deleteTargets.length === 0) {
        return { throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: responseTopics };
      }

      const deleting = cloneShareGroupState(group, request.groupId);
      for (const [topicId, target] of topicTargets) {
        deleting.initializedTopicPartitions.delete(topicId);
        deleting.deletingTopics.set(topicId, target.topicName);
      }
      if (!await this.persistShareGroupStateMetadata(partition, request.groupId, deleting)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }

      let deletionResults: readonly KafkaShareGroupStateDeletionResult[];
      try {
        deletionResults = this.options.deleteShareGroupOffsetsState
          ? await this.options.deleteShareGroupOffsetsState(request.groupId, deleteTargets)
          : deleteTargets.map(({ topicId, partition: partitionIndex }) => ({ topicId, partition: partitionIndex, errorCode: 0 }));
      } catch (cause) {
        const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        const errorMessage = cause instanceof Error ? cause.message : null;
        return {
          throttleTimeMs: 0,
          errorCode,
          errorMessage,
          responses: responseTopics.map((topic) => topicTargets.has(topic.topicId)
            ? { ...topic, errorCode, errorMessage }
            : topic),
        };
      }
      const errors = new Map<string, number>();
      for (const result of deletionResults) {
        errors.set(shareStateIdentityKey(result.topicId, result.partition), result.errorCode);
      }
      for (const target of deleteTargets) {
        const key = shareStateIdentityKey(target.topicId, target.partition);
        if (!errors.has(key)) {
          errors.set(key, coordinatorNotAvailable);
        }
      }
      const finished = cloneShareGroupState(
        this.shareGroups.get(request.groupId) ?? deleting,
        request.groupId,
      );
      const responses = responseTopics.map((topic) => {
        const target = topicTargets.get(topic.topicId);
        if (!target) {
          return topic;
        }
        const errorCode = [...target.partitions].map((partitionIndex) =>
          errors.get(shareStateIdentityKey(topic.topicId, partitionIndex)) ?? coordinatorNotAvailable)
          .find((code) => code !== 0) ?? 0;
        if (errorCode === 0) {
          finished.deletingTopics.delete(topic.topicId);
        }
        return { ...topic, errorCode };
      });
      if (!await this.persistShareGroupStateMetadata(partition, request.groupId, finished)) {
        return { throttleTimeMs: 0, errorCode: coordinatorNotAvailable, errorMessage: null, responses: [] };
      }
      return { throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses };
    });
  }

  private async updateShareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    const previous = this.shareGroups.get(request.groupId);
    const previousMember = previous?.members.get(request.memberId);
    if (request.memberEpoch !== 0 && !previous) {
      return shareHeartbeatError(groupIdNotFound);
    }
    if (request.memberEpoch !== 0 && !previousMember) {
      return shareHeartbeatError(unknownMemberId);
    }
    if (previousMember && request.memberEpoch !== 0 && request.memberEpoch !== previousMember.memberEpoch) {
      return shareHeartbeatError(fencedMemberEpoch);
    }
    if (!previousMember && (previous?.members.size ?? 0) >= this.shareGroupMaxSize) {
      return shareHeartbeatError(groupMaxSizeReached);
    }

    const next = cloneShareGroupState(previous, request.groupId);
    const oldMember = next.members.get(request.memberId);
    const member = oldMember ?? newShareGroupMemberState(request.memberId);
    const previousSubscription = oldMember?.subscribedTopicNames ?? [];
    if (request.rackId !== null) {
      member.rackId = request.rackId;
    }
    if (request.subscribedTopicNames !== null) {
      member.subscribedTopicNames = [...new Set(request.subscribedTopicNames)].sort(compareKafkaStrings);
    }
    member.clientId = clientId;
    member.clientHost = clientHost;
    next.members.set(request.memberId, member);

    const subscriptionChanged = !oldMember || !sameStrings(previousSubscription, member.subscribedTopicNames);
    const memberMetadataChanged = !oldMember || !shareGroupMemberMetadataEqual(oldMember, member);
    const candidateAssignments = computeShareGroupTargetAssignments(next, this.logManager);
    const groupChanged = subscriptionChanged || !shareGroupTargetAssignmentsEqual(
      next.targetAssignments,
      candidateAssignments,
    );
    if (groupChanged) {
      next.groupEpoch += 1;
      next.metadataHash = hashShareGroupSubscriptions(next);
      next.assignmentEpoch = next.groupEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
      replaceShareGroupTargetAssignments(next, candidateAssignments);
    }

    const previousAssignment = oldMember?.assignedPartitions ?? [];
    const targetAssignment = next.targetAssignments.get(request.memberId) ?? [];
    const assignmentChanged = groupChanged || !shareTopicPartitionsEqual(previousAssignment, targetAssignment);
    if (assignmentChanged) {
      member.previousMemberEpoch = member.memberEpoch;
      member.memberEpoch = next.assignmentEpoch;
      member.assignedPartitions = cloneShareTopicPartitions(targetAssignment);
      member.state = 0;
    }

    const writes: ShareGroupRecordWrite[] = [];
    if (memberMetadataChanged) {
      writes.push({
        key: { type: 'share-group-member-metadata', groupId: request.groupId, memberId: request.memberId },
        value: {
          type: 'share-group-member-metadata',
          rackId: member.rackId,
          clientId: member.clientId,
          clientHost: member.clientHost,
          subscribedTopicNames: [...member.subscribedTopicNames],
        },
      });
    }
    if (groupChanged) {
      writes.push({
        key: { type: 'share-group-metadata', groupId: request.groupId },
        value: {
          type: 'share-group-metadata',
          groupEpoch: next.groupEpoch,
          metadataHash: next.metadataHash,
        },
      });
      writes.push({
        key: { type: 'share-group-target-assignment-metadata', groupId: request.groupId },
        value: {
          type: 'share-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      });
      for (const [memberId, partitions] of next.targetAssignments) {
        writes.push({
          key: { type: 'share-group-target-assignment', groupId: request.groupId, memberId },
          value: { type: 'share-group-target-assignment', partitions },
        });
      }
    }
    if (assignmentChanged) {
      writes.push({
        key: { type: 'share-group-current-assignment', groupId: request.groupId, memberId: request.memberId },
        value: {
          type: 'share-group-current-assignment',
          memberEpoch: member.memberEpoch,
          previousMemberEpoch: member.previousMemberEpoch,
          state: member.state,
          assignedPartitions: member.assignedPartitions,
        },
      });
    }
    if (!await this.appendShareGroupRecords(partition, writes)) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    const committedMember = this.shareGroups.get(request.groupId)?.members.get(request.memberId);
    if (!committedMember) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    const stateInitializationError = await this.initializeShareGroupStatePartitions(request.groupId, partition);
    if (stateInitializationError !== 0) {
      return shareHeartbeatError(stateInitializationError);
    }
    const initializedMember = this.shareGroups.get(request.groupId)?.members.get(request.memberId);
    if (!initializedMember) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    this.touchShareGroupMember(request.groupId, request.memberId, initializedMember);
    const sendAssignment = request.memberEpoch === 0 || request.subscribedTopicNames !== null || assignmentChanged;
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      memberId: initializedMember.memberId,
      memberEpoch: initializedMember.memberEpoch,
      heartbeatIntervalMs: this.shareGroupHeartbeatIntervalMs,
      assignment: sendAssignment
        ? cloneShareTopicPartitions(initializedMember.assignedPartitions)
        : null,
    };
  }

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
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    const previous = this.shareGroups.get(groupId);
    const member = previous?.members.get(memberId);
    if (!previous || !member) {
      return shareHeartbeatError(previous ? unknownMemberId : groupIdNotFound);
    }
    const next = cloneShareGroupState(previous, groupId);
    next.members.delete(memberId);
    next.targetAssignments.delete(memberId);
    next.groupEpoch += 1;
    next.metadataHash = hashShareGroupSubscriptions(next);
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = BigInt(Date.now());
    replaceShareGroupTargetAssignments(next, computeShareGroupTargetAssignments(next, this.logManager));
    const writes: ShareGroupRecordWrite[] = [
      { key: { type: 'share-group-member-metadata', groupId, memberId }, value: null },
      { key: { type: 'share-group-current-assignment', groupId, memberId }, value: null },
      { key: { type: 'share-group-target-assignment', groupId, memberId }, value: null },
      {
        key: { type: 'share-group-metadata', groupId },
        value: { type: 'share-group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
      },
      {
        key: { type: 'share-group-target-assignment-metadata', groupId },
        value: {
          type: 'share-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      },
      ...[...next.targetAssignments].map(([assignmentMemberId, partitions]): ShareGroupRecordWrite => ({
        key: { type: 'share-group-target-assignment', groupId, memberId: assignmentMemberId },
        value: { type: 'share-group-target-assignment', partitions },
      })),
    ];
    if (!await this.appendShareGroupRecords(partition, writes)) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      memberId,
      memberEpoch: -1,
      heartbeatIntervalMs: 0,
      assignment: null,
    };
  }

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
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const previous = this.consumerGroups.get(request.groupId);
    const next = cloneConsumerGroupState(previous, request.groupId);
    const instanceId = request.instanceId;
    const previousStaticMember = instanceId === null
      ? undefined
      : [...next.members.values()].find((member) => member.metadata.instanceId === instanceId);
    const previousStaticTarget = previousStaticMember
      ? next.targetAssignments.get(previousStaticMember.metadata.memberId)
      : undefined;
    if (previousStaticMember && previousStaticMember.currentAssignment.memberEpoch !== -2) {
      return consumerHeartbeatError(unreleasedInstanceId);
    }
    if (previousStaticMember && previousStaticMember.metadata.memberId !== request.memberId &&
      next.members.has(request.memberId)) {
      return consumerHeartbeatError(fencedInstanceId);
    }
    const previousMember = next.members.get(request.memberId);
    if (!previousMember && !previousStaticMember && next.members.size >= this.consumerMaxGroupSize) {
      return consumerHeartbeatError(groupMaxSizeReached);
    }
    if (previousStaticMember) {
      next.members.delete(previousStaticMember.metadata.memberId);
      next.targetAssignments.delete(previousStaticMember.metadata.memberId);
      if (previousStaticTarget) {
        next.targetAssignments.set(request.memberId, previousStaticTarget.map((topic) => ({
          topicId: topic.topicId,
          partitions: [...topic.partitions],
        })));
      }
    }
    const assignor = selectConsumerGroupAssignor(
      next,
      request.serverAssignor ?? previousStaticMember?.metadata.serverAssignor ?? previousMember?.metadata.serverAssignor ?? null,
      this.consumerAssignors,
    );
    if (assignor === null) {
      return consumerHeartbeatError(unsupportedAssignor);
    }
    const member = previousStaticMember
      ? cloneConsumerGroupMemberState(previousStaticMember, request.groupId, request.memberId)
      : previousMember ?? newConsumerGroupMemberState(request.groupId, request.memberId);
    const previousMetadata = previousStaticMember?.metadata ?? previousMember?.metadata;
    const previousCurrentAssignment = previousStaticMember?.currentAssignment ?? previousMember?.currentAssignment;
    member.metadata = {
      ...updateConsumerGroupMemberMetadata(previousMetadata ?? member.metadata, request, apiVersion, clientId, clientHost),
      groupId: request.groupId,
      memberId: request.memberId,
      classicMemberMetadata: null,
    };
    if (previousStaticMember) {
      member.currentAssignment = {
        ...previousStaticMember.currentAssignment,
        memberEpoch: 0,
        previousMemberEpoch: 0,
        assignedPartitions: resetConsumerGroupAssignmentEpochsToZero(
          previousStaticMember.currentAssignment.assignedPartitions,
        ),
        partitionsPendingRevocation: [],
      };
    } else if (!previousMember) {
      member.currentAssignment = {
        ...emptyConsumerGroupCurrentAssignment(),
        previousMemberEpoch: -1,
      };
    }
    member.lastHeartbeatAt = Date.now();
    next.members.set(request.memberId, member);
    const memberSubscriptionChanged = previousMetadata !== undefined && (
      !sameStrings(previousMetadata.subscribedTopicNames, member.metadata.subscribedTopicNames) ||
      previousMetadata.subscribedTopicRegex !== member.metadata.subscribedTopicRegex ||
      previousMetadata.serverAssignor !== member.metadata.serverAssignor ||
      previousMetadata.rackId !== member.metadata.rackId
    );
    const preserveStaticTarget = previousStaticMember !== undefined && previousStaticTarget !== undefined &&
      !memberSubscriptionChanged;
    const computedAssignments = preserveStaticTarget
      ? new Map(next.targetAssignments)
      : computeConsumerGroupTargetAssignments(next, this.logManager, assignor);
    if (!computedAssignments) {
      return consumerHeartbeatError(invalidRegularExpression);
    }
    const groupChanged = memberSubscriptionChanged ||
      !consumerGroupTargetAssignmentsEqual(next.targetAssignments, computedAssignments);
    const memberMetadataChanged = previousMetadata === undefined ||
      !consumerGroupMemberMetadataEqual(previousMetadata, member.metadata);
    if (groupChanged) {
      next.groupEpoch = Math.max(0, next.groupEpoch) + 1;
      next.assignmentEpoch = next.groupEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
    }
    const assigned = computedAssignments;
    replaceConsumerGroupTargetAssignments(next, assigned);
    const responseAssignment = reconcileConsumerGroupMember(next, request.memberId, true);
    const writes: ConsumerGroupRecordWrite[] = [
      ...(groupChanged ? [{
        key: { type: 'group-metadata' as const, groupId: request.groupId },
        value: { type: 'group-metadata' as const, groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
      }] : []),
      ...(memberMetadataChanged ? [{
        key: { type: 'member-metadata' as const, groupId: request.groupId, memberId: request.memberId },
        value: member.metadata,
      }] : []),
      ...consumerGroupTargetAssignmentWrites(previous, next),
      ...(groupChanged ? [{
        key: { type: 'target-assignment-metadata' as const, groupId: request.groupId },
        value: {
          type: 'target-assignment-metadata' as const,
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      }] : []),
      ...(!previousCurrentAssignment || !consumerGroupCurrentAssignmentEqual(
        previousCurrentAssignment,
        member.currentAssignment,
      ) ? [{
        key: { type: 'current-assignment' as const, groupId: request.groupId, memberId: request.memberId },
        value: member.currentAssignment,
      }] : []),
    ];
    if (previousStaticMember && previousStaticMember.metadata.memberId !== request.memberId) {
      writes.push(
        { key: { type: 'member-metadata', groupId: request.groupId, memberId: previousStaticMember.metadata.memberId }, value: null },
        { key: { type: 'current-assignment', groupId: request.groupId, memberId: previousStaticMember.metadata.memberId }, value: null },
      );
    }
    if (!await this.appendConsumerGroupRecords(partition, writes)) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const committed = this.consumerGroups.get(request.groupId)?.members.get(request.memberId);
    if (!committed) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    this.touchConsumerGroupMember(request.groupId, request.memberId, committed);
    return consumerHeartbeatSuccess(committed, responseAssignment, this.consumerHeartbeatIntervalMs);
  }

  private async updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const previous = this.consumerGroups.get(request.groupId);
    if (!previous) {
      return consumerHeartbeatError(groupIdNotFound);
    }
    const previousMember = previous.members.get(request.memberId);
    if (!previousMember) {
      return consumerHeartbeatError(unknownMemberId);
    }
    const currentEpoch = previousMember.currentAssignment.memberEpoch;
    if (request.memberEpoch > currentEpoch) {
      return consumerHeartbeatError(fencedMemberEpoch);
    }
    const reportedPartitions = request.topicPartitions === null
      ? null
      : validateConsumerGroupOwnedPartitions(request.topicPartitions, previousMember, previous, this.logManager);
    if (typeof reportedPartitions === 'number') {
      return consumerHeartbeatError(reportedPartitions);
    }
    const retryingPreviousEpoch = request.memberEpoch < currentEpoch;
    if (retryingPreviousEpoch && (request.memberEpoch !== previousMember.currentAssignment.previousMemberEpoch ||
      reportedPartitions === null || !isConsumerGroupPartitionSubset(
        reportedPartitions,
        previousMember.currentAssignment.assignedPartitions,
      ))) {
      return consumerHeartbeatError(fencedMemberEpoch);
    }
    const next = cloneConsumerGroupState(previous, request.groupId);
    const member = next.members.get(request.memberId);
    if (!member) {
      return consumerHeartbeatError(unknownMemberId);
    }
    const assignor = selectConsumerGroupAssignor(next, request.serverAssignor, this.consumerAssignors);
    if (assignor === null) {
      return consumerHeartbeatError(unsupportedAssignor);
    }
    const updatedMetadata = updateConsumerGroupMemberMetadata(
      member.metadata,
      request,
      apiVersion,
      clientId,
      clientHost,
    );
    const metadataChanged = !consumerGroupMemberMetadataEqual(member.metadata, updatedMetadata);
    member.metadata = updatedMetadata;
    let currentAssignmentChanged = false;
    if (reportedPartitions !== null) {
      const pendingKeys = new Set(flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation)
        .map((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition)));
      const reportedKeys = new Set(flattenConsumerGroupPartitions(reportedPartitions)
        .map((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition)));
      const retainedPending = member.currentAssignment.partitionsPendingRevocation
        .map((topic) => ({
          ...topic,
          partitions: topic.partitions.filter((partition, index) => {
            const key = consumerGroupPartitionKey(topic.topicId, partition);
            return pendingKeys.has(key) && reportedKeys.has(key) &&
              (topic.assignmentEpochs === undefined || topic.assignmentEpochs === null ||
                topic.assignmentEpochs[index] !== undefined);
          }),
          ...(topic.assignmentEpochs === undefined || topic.assignmentEpochs === null ? {} : {
            assignmentEpochs: topic.assignmentEpochs.filter((_, index) => {
              const partition = topic.partitions[index];
              return partition !== undefined && reportedKeys.has(consumerGroupPartitionKey(topic.topicId, partition));
            }),
          }),
        }))
        .filter((topic) => topic.partitions.length > 0);
      const reportedAssignment = preserveConsumerGroupAssignmentEpochs(
        reportedPartitions,
        member.currentAssignment.assignedPartitions,
        currentEpoch,
      );
      if (!consumerGroupRecordTopicPartitionsEqual(member.currentAssignment.assignedPartitions, reportedAssignment) ||
        !consumerGroupRecordTopicPartitionsEqual(member.currentAssignment.partitionsPendingRevocation, retainedPending)) {
        member.currentAssignment = {
          ...member.currentAssignment,
          assignedPartitions: reportedAssignment,
          partitionsPendingRevocation: retainedPending,
        };
        currentAssignmentChanged = true;
      }
    }

    const candidateAssignments = computeConsumerGroupTargetAssignments(next, this.logManager, assignor);
    if (!candidateAssignments) {
      return consumerHeartbeatError(invalidRegularExpression);
    }
    const targetChanged = !consumerGroupTargetAssignmentsEqual(next.targetAssignments, candidateAssignments);
    const groupChanged = metadataChanged || targetChanged;
    if (groupChanged) {
      next.groupEpoch += 1;
      next.assignmentEpoch = next.groupEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
      replaceConsumerGroupTargetAssignments(next, candidateAssignments);
    }
    const responseAssignment = reconcileConsumerGroupMember(next, request.memberId, false, retryingPreviousEpoch);
    const writes: ConsumerGroupRecordWrite[] = [];
    if (metadataChanged) {
      writes.push({
        key: { type: 'member-metadata', groupId: request.groupId, memberId: request.memberId },
        value: member.metadata,
      });
    }
    if (groupChanged) {
      writes.push({
        key: { type: 'group-metadata', groupId: request.groupId },
        value: { type: 'group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
      });
      for (const write of consumerGroupTargetAssignmentWrites(previous, next)) {
        writes.push(write);
      }
      writes.push({
        key: { type: 'target-assignment-metadata', groupId: request.groupId },
        value: {
          type: 'target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      });
    }
    if (currentAssignmentChanged || !consumerGroupCurrentAssignmentEqual(
      previousMember.currentAssignment,
      member.currentAssignment,
    )) {
      writes.push({
        key: { type: 'current-assignment', groupId: request.groupId, memberId: request.memberId },
        value: member.currentAssignment,
      });
    }
    if (!await this.appendConsumerGroupRecords(partition, writes)) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const committed = this.consumerGroups.get(request.groupId)?.members.get(request.memberId);
    if (!committed) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    this.touchConsumerGroupMember(request.groupId, request.memberId, committed);
    return consumerHeartbeatSuccess(committed, responseAssignment, this.consumerHeartbeatIntervalMs);
  }

  private async leaveConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const previous = this.consumerGroups.get(groupId);
    if (!previous) {
      return consumerHeartbeatError(groupIdNotFound);
    }
    const member = previous.members.get(memberId);
    if (!member) {
      return consumerHeartbeatError(unknownMemberId);
    }
    const next = cloneConsumerGroupState(previous, groupId);
    next.members.delete(memberId);
    next.targetAssignments.delete(memberId);
    const writes: ConsumerGroupRecordWrite[] = [
      { key: { type: 'member-metadata', groupId, memberId }, value: null },
      { key: { type: 'current-assignment', groupId, memberId }, value: null },
      { key: { type: 'target-assignment', groupId, memberId }, value: null },
    ];
    if (next.members.size === 0) {
      next.groupEpoch += 1;
      next.assignmentEpoch = next.groupEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
      writes.push(
        { key: { type: 'group-metadata', groupId }, value: {
          type: 'group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash,
        } },
        { key: { type: 'target-assignment-metadata', groupId }, value: {
          type: 'target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        } },
      );
    } else {
      next.groupEpoch += 1;
      next.assignmentEpoch = next.groupEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
      const assignor = selectConsumerGroupAssignor(next, null, this.consumerAssignors);
      const assignments = assignor === null ? null : computeConsumerGroupTargetAssignments(next, this.logManager, assignor);
      if (!assignments) {
        return consumerHeartbeatError(unsupportedAssignor);
      }
      replaceConsumerGroupTargetAssignments(next, assignments);
      writes.push(
        { key: { type: 'group-metadata', groupId }, value: {
          type: 'group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash,
        } },
        ...consumerGroupTargetAssignmentWrites(previous, next),
        { key: { type: 'target-assignment-metadata', groupId }, value: {
          type: 'target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        } },
      );
    }
    if (!await this.appendConsumerGroupRecords(partition, writes)) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    return consumerHeartbeatSuccess(member, null, 0, -1);
  }

  private async leaveStaticConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    instanceId: string | null,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    if (instanceId === null) {
      return consumerHeartbeatError(invalidRequest);
    }
    const previous = this.consumerGroups.get(groupId);
    if (!previous) {
      return consumerHeartbeatError(groupIdNotFound);
    }
    const member = [...(previous?.members.values() ?? [])]
      .find((candidate) => candidate.metadata.instanceId === instanceId);
    if (!member) {
      return consumerHeartbeatError(unknownMemberId);
    }
    if (member.metadata.memberId !== memberId) {
      return consumerHeartbeatError(fencedInstanceId);
    }
    const next = cloneConsumerGroupState(previous, groupId);
    const updatedMember = next.members.get(memberId);
    if (!updatedMember) {
      return consumerHeartbeatError(unknownMemberId);
    }
    updatedMember.currentAssignment = {
      ...updatedMember.currentAssignment,
      memberEpoch: -2,
      assignedPartitions: resetConsumerGroupAssignmentEpochsToZero(
        updatedMember.currentAssignment.assignedPartitions,
      ),
      partitionsPendingRevocation: [],
    };
    if (!await this.appendConsumerGroupRecords(partition, [{
      key: { type: 'current-assignment', groupId, memberId },
      value: updatedMember.currentAssignment,
    }])) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const committed = this.consumerGroups.get(groupId)?.members.get(memberId);
    if (!committed) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    return consumerHeartbeatSuccess(committed, null, 0, -2);
  }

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
  ): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.lastHeartbeatAt = Date.now();
    const heartbeatAt = member.lastHeartbeatAt;
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      this.runMemberExpiration(
        member,
        heartbeatAt,
        () => this.consumerGroups.get(groupId)?.members.get(memberId) === member,
        () => this.expireConsumerGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.consumerSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
  }

  private activateRecoveredConsumerGroupMembers(): void {
    for (const [groupId, group] of this.consumerGroups) {
      for (const [memberId, member] of group.members) {
        this.touchConsumerGroupMember(groupId, memberId, member);
      }
    }
  }

  private touchShareGroupMember(
    groupId: string,
    memberId: string,
    member: ShareGroupMemberState,
  ): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.lastHeartbeatAt = Date.now();
    const heartbeatAt = member.lastHeartbeatAt;
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      this.runMemberExpiration(
        member,
        heartbeatAt,
        () => this.shareGroups.get(groupId)?.members.get(memberId) === member,
        () => this.expireShareGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.shareGroupSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
  }

  private activateRecoveredShareGroupMembers(): void {
    for (const [groupId, group] of this.shareGroups) {
      for (const [memberId, member] of group.members) {
        this.touchShareGroupMember(groupId, memberId, member);
      }
    }
  }

  private async expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    if (this.closed) {
      return;
    }
    const partition = this.partitionFor(groupId);
    await this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      const member = this.shareGroups.get(groupId)?.members.get(memberId);
      if (!member || member.lastHeartbeatAt !== heartbeatAt ||
        Date.now() - heartbeatAt < this.shareGroupSessionTimeoutMs) {
        return;
      }
      await this.leaveShareGroupHeartbeat(groupId, memberId, partition);
    });
  }

  private async expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    if (this.closed) {
      return;
    }
    const partition = this.partitionFor(groupId);
    await this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      const member = this.consumerGroups.get(groupId)?.members.get(memberId);
      if (!member || member.lastHeartbeatAt !== heartbeatAt ||
        Date.now() - heartbeatAt < this.consumerSessionTimeoutMs) {
        return;
      }
      await this.leaveConsumerGroupHeartbeat(groupId, memberId, partition);
    });
  }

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
        topologyDescriptionReleases.push(await this.acquireStreamsTopologyDescriptionOperation(groupId));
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
  ): Promise<JoinGroupResponse> {
    const pendingClassicGroupTombstone = this.pendingClassicGroupTombstones.get(request.groupId);
    if (pendingClassicGroupTombstone) {
      return pendingClassicGroupTombstone.then(() => this.joinGroup(request, signal));
    }
    const pendingDeletion = this.pendingGroupDeletions.get(request.groupId);
    if (pendingDeletion) {
      return pendingDeletion.then(() => this.joinGroup(request, signal));
    }
    if (this.closed) {
      return Promise.resolve(this.joinError(coordinatorNotAvailable, request.memberId));
    }
    if (request.groupId.length === 0) {
      return Promise.resolve(this.joinError(invalidGroupId, request.memberId));
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return Promise.resolve(this.joinError(coordinatorNotAvailable, request.memberId));
    }
    const offsetsPartition = this.partitionFor(request.groupId);
    if (this.offsetLogNeedsRecovery(offsetsPartition)) {
      try {
        await this.refreshOffsetLogPartition(offsetsPartition);
      } catch {
        return this.joinError(coordinatorNotAvailable, request.memberId);
      }
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.joinError(coordinatorNotAvailable, request.memberId);
    }
    if (signal?.aborted) {
      return Promise.resolve(this.joinError(coordinatorNotAvailable, request.memberId));
    }
    const rebalanceTimeoutMs = request.rebalanceTimeoutMs ?? request.sessionTimeoutMs;
    if (request.sessionTimeoutMs <= 0 || rebalanceTimeoutMs <= 0) {
      return Promise.resolve(this.joinError(invalidSessionTimeout, request.memberId));
    }
    if (request.protocolType.length === 0 || request.protocols.length === 0 ||
      request.protocols.some(({ name }) => name.length === 0)) {
      return Promise.resolve(this.joinError(invalidRequest, request.memberId));
    }
    if (this.consumerGroups.has(request.groupId)) {
      return Promise.resolve(this.joinError(inconsistentGroupProtocol, request.memberId));
    }

    const apiVersion = request.apiVersion ?? 1;
    this.prunePendingClassicMemberIds();
    if (apiVersion >= 4 && request.memberId.length === 0) {
      const memberId = this.createMemberId();
      this.pendingClassicMemberIds.set(this.classicMemberReservationKey(request.groupId, memberId),
        Date.now() + request.sessionTimeoutMs);
      return Promise.resolve(this.joinError(memberIdRequired, memberId));
    }

    let group = this.groups.get(request.groupId);
    const reservationKey = this.classicMemberReservationKey(request.groupId, request.memberId);
    const hasReservation = this.pendingClassicMemberIds.has(reservationKey);
    const staticMember = group && request.groupInstanceId != null
      ? [...group.members.values()].find((member) => member.groupInstanceId === request.groupInstanceId)
      : undefined;
    if (!group && request.memberId.length > 0 && !hasReservation) {
      return Promise.resolve(this.joinError(unknownMemberId, request.memberId));
    }
    if (group && group.protocolType !== request.protocolType) {
      return Promise.resolve(this.joinError(inconsistentGroupProtocol, request.memberId));
    }

    const memberId = request.memberId.length === 0 ? this.createMemberId() : request.memberId;
    const requestedMember = group?.members.get(memberId);
    const existingMember = requestedMember ?? (staticMember?.memberId === memberId ? staticMember : undefined);
    if (requestedMember && request.groupInstanceId != null &&
      requestedMember.groupInstanceId !== request.groupInstanceId) {
      return Promise.resolve(this.joinError(fencedInstanceId, memberId));
    }
    if (group && request.memberId.length > 0 && !requestedMember && !hasReservation && !staticMember) {
      return Promise.resolve(this.joinError(unknownMemberId, memberId));
    }

    const protocols = new Map(request.protocols.map(({ name, metadata }) => [name, metadata]));
    if (group && !this.selectProtocol(group, protocols, requestedMember?.memberId ?? staticMember?.memberId)) {
      return Promise.resolve(this.joinError(inconsistentGroupProtocol, memberId));
    }

    if (hasReservation) {
      this.pendingClassicMemberIds.delete(reservationKey);
    }
    this.offsetGroupEmptySince.delete(request.groupId);
    if (group && staticMember && staticMember.memberId !== memberId) {
      this.removeMember(group, staticMember.memberId);
    }

    if (!group) {
      const member: GroupMember = {
        memberId,
        groupInstanceId: request.groupInstanceId ?? null,
        clientId: request.clientId ?? '',
        clientHost: request.clientHost ?? '',
        protocolType: request.protocolType,
        protocols,
        sessionTimeoutMs: request.sessionTimeoutMs,
        rebalanceTimeoutMs,
        joined: true,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      group = {
        groupId: request.groupId,
        members: new Map([[memberId, member]]),
        joinWaiters: [],
        syncWaiters: [],
        assignments: new Map(),
        state: 'preparing',
        generationId: 0,
        leaderId: memberId,
        protocolType: request.protocolType,
        protocolName: '',
        currentStateTimestamp: -1n,
        persisted: false,
        rebalanceTimer: undefined,
        initialRebalanceDelay: true,
      };
      this.groups.set(request.groupId, group);
      this.scheduleRebalance(group, rebalanceTimeoutMs);
    } else {
      const member = existingMember ?? {
        memberId,
        groupInstanceId: request.groupInstanceId ?? null,
        clientId: request.clientId ?? '',
        clientHost: request.clientHost ?? '',
        protocolType: request.protocolType,
        protocols,
        sessionTimeoutMs: request.sessionTimeoutMs,
        rebalanceTimeoutMs,
        joined: false,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      if (group.state !== 'preparing') {
        this.beginRebalance(group);
      }
      member.protocolType = request.protocolType;
      member.clientId = request.clientId ?? '';
      member.clientHost = request.clientHost ?? '';
      member.groupInstanceId = request.groupInstanceId ?? member.groupInstanceId;
      member.protocols = protocols;
      member.sessionTimeoutMs = request.sessionTimeoutMs;
      member.rebalanceTimeoutMs = rebalanceTimeoutMs;
      member.joined = true;
      group.members.set(memberId, member);
      if (!group.members.has(group.leaderId)) {
        group.leaderId = memberId;
      }
      this.scheduleRebalance(group, rebalanceTimeoutMs);
    }

    const currentGroup = group;
    return new Promise((resolve) => {
      const waiter: JoinWaiter = {
        memberId,
        resolve,
        signal,
        onAbort: signal
          ? (): void => {
            this.removeJoinWaiter(currentGroup, waiter);
            this.removeMemberAndRebalance(currentGroup, memberId);
            resolve(this.joinError(coordinatorNotAvailable, memberId));
          }
          : undefined,
      };
      if (signal?.aborted) {
        this.removeMemberAndRebalance(currentGroup, memberId);
        resolve(this.joinError(coordinatorNotAvailable, memberId));
        return;
      }
      signal?.addEventListener('abort', waiter.onAbort as () => void, { once: true });
      currentGroup.joinWaiters.push(waiter);
      this.maybeCompleteRebalance(currentGroup);
    });
  }

  heartbeat(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
  }): number {
    if (request.groupId.length === 0) {
      return invalidGroupId;
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return coordinatorNotAvailable;
    }
    const group = this.groups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member) {
      return unknownMemberId;
    }
    if (request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId) {
      return fencedInstanceId;
    }
    if (group.generationId !== request.generationId) {
      return illegalGeneration;
    }
    if (group.state === 'preparing') {
      return rebalanceInProgress;
    }
    this.refreshMemberTimer(group, member);
    return 0;
  }

  async leaveGroup(request: {
    readonly groupId: string;
    readonly members: readonly KafkaLeaveGroupMember[];
  }): Promise<KafkaLeaveGroupResponse> {
    if (request.groupId.length === 0) {
      return { errorCode: invalidGroupId, throttleTimeMs: 0, members: [] };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] };
    }
    const group = this.groups.get(request.groupId);
    if (!group) {
      return {
        errorCode: 0,
        throttleTimeMs: 0,
        members: request.members.map((member) => ({
          memberId: member.memberId,
          groupInstanceId: member.groupInstanceId ?? null,
          errorCode: unknownMemberId,
        })),
      };
    }
    const members = request.members.map((identity) => {
      const member = identity.groupInstanceId === undefined || identity.groupInstanceId === null
        ? group.members.get(identity.memberId)
        : [...group.members.values()].find((candidate) =>
          candidate.groupInstanceId === identity.groupInstanceId && candidate.memberId === identity.memberId);
      if (!member) {
        return {
          memberId: identity.memberId,
          groupInstanceId: identity.groupInstanceId ?? null,
          errorCode: unknownMemberId,
        };
      }
      this.removeMember(group, member.memberId);
      return {
        memberId: identity.memberId,
        groupInstanceId: identity.groupInstanceId ?? null,
        errorCode: 0,
      };
    });
    const removedMembers = members.some((member) => member.errorCode === 0);
    if (removedMembers && group.members.size === 0) {
      this.removeGroup(group);
    } else if (removedMembers) {
      if (!group.members.has(group.leaderId)) {
        group.leaderId = group.members.keys().next().value as string;
      }
      this.beginRebalance(group);
      this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
    }
    if (removedMembers) {
      const tombstone = this.pendingClassicGroupTombstones.get(request.groupId);
      if (tombstone && !await tombstone) {
        return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members };
      }
    }
    return { errorCode: 0, throttleTimeMs: 0, members };
  }

  async syncGroup(
    request: KafkaSyncGroupRequest,
    signal?: AbortSignal,
  ): Promise<SyncGroupResponse> {
    if (request.groupId.length === 0) {
      return Promise.resolve(this.syncError(invalidGroupId));
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return Promise.resolve(this.syncError(coordinatorNotAvailable));
    }
    const offsetsPartition = this.partitionFor(request.groupId);
    if (this.offsetLogNeedsRecovery(offsetsPartition)) {
      try {
        await this.refreshOffsetLogPartition(offsetsPartition);
      } catch {
        return this.syncError(coordinatorNotAvailable);
      }
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.syncError(coordinatorNotAvailable);
    }
    const group = this.groups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member) {
      return Promise.resolve(this.syncError(unknownMemberId));
    }
    if (request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId) {
      return Promise.resolve(this.syncError(fencedInstanceId));
    }
    if (request.protocolType !== undefined && (request.protocolType === null || request.protocolName === null ||
      request.protocolType !== group.protocolType || request.protocolName !== group.protocolName)) {
      return Promise.resolve(this.syncError(inconsistentGroupProtocol));
    }
    if (group.generationId !== request.generationId) {
      return Promise.resolve(this.syncError(illegalGeneration));
    }
    if (group.state === 'preparing') {
      return Promise.resolve(this.syncError(rebalanceInProgress));
    }
    if (group.state === 'stable') {
      return this.syncSuccess(group, member.assignment);
    }
    if (request.memberId === group.leaderId) {
      const assignmentByMember = new Map(request.assignments.map(({ memberId, assignment }) => [memberId, assignment]));
      const assignments = new Map<string, Uint8Array>();
      for (const memberId of group.members.keys()) {
        const assignment = assignmentByMember.get(memberId) ?? new Uint8Array();
        assignments.set(memberId, assignment);
      }
      let persisted: boolean;
      try {
        persisted = await this.withOffsetPartitionMutation(
          this.partitionFor(group.groupId),
          () => this.appendClassicGroupMetadata(group, assignments),
        );
      } catch {
        persisted = false;
      }
      if (!persisted) {
        return this.syncError(coordinatorNotAvailable);
      }
      const stableGroup = this.groups.get(group.groupId);
      if (!stableGroup || stableGroup.generationId !== group.generationId || stableGroup.state !== 'stable') {
        return this.syncError(coordinatorNotAvailable);
      }
      for (const waiter of stableGroup.syncWaiters.splice(0)) {
        this.clearSyncWaiter(waiter);
        waiter.resolve(this.syncSuccess(
          stableGroup,
          stableGroup.assignments.get(waiter.memberId) ?? new Uint8Array(),
        ));
      }
      return this.syncSuccess(
        stableGroup,
        stableGroup.assignments.get(request.memberId) ?? new Uint8Array(),
      );
    }

    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.removeSyncWaiter(group, waiter);
        resolve(this.syncError(coordinatorNotAvailable));
      }, member.rebalanceTimeoutMs);
      timer.unref();
      const waiter: SyncWaiter = {
        memberId: request.memberId,
        resolve,
        timer,
        signal,
        onAbort: signal
          ? (): void => {
            this.removeSyncWaiter(group, waiter);
            resolve(this.syncError(coordinatorNotAvailable));
          }
          : undefined,
      };
      if (signal?.aborted) {
        clearTimeout(timer);
        resolve(this.syncError(coordinatorNotAvailable));
        return;
      }
      signal?.addEventListener('abort', waiter.onAbort as () => void, { once: true });
      group.syncWaiters.push(waiter);
    });
  }

  async commitOffsets(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, () => this.commitOffsetsWithPartitionLock(request));
  }

  private async commitOffsetsWithPartitionLock(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> {
    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        errorCode: 0,
      })),
    }));
    if (request.groupId.length === 0) {
      return withTopicPartitionErrors(responseTopics, invalidGroupId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return withTopicPartitionErrors(responseTopics, coordinatorNotAvailable);
    }
    const memberError = this.validateOffsetCommitMember(request);
    if (memberError !== 0) {
      return withTopicPartitionErrors(responseTopics, memberError);
    }

    const now = BigInt(Date.now());
    const requestedRetentionTimeMs = request.retentionTimeMs ?? -1n;
    if (requestedRetentionTimeMs < -1n ||
      (requestedRetentionTimeMs >= 0n && requestedRetentionTimeMs > maxInt64 - now)) {
      return withTopicPartitionErrors(responseTopics, invalidRequest);
    }
    const retentionMs = request.apiVersion >= 5 || requestedRetentionTimeMs === -1n
      ? BigInt(defaultOffsetRetentionMs)
      : requestedRetentionTimeMs;
    const validRecords: Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly expiresAt: bigint;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }> = [];

    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      if (topic.name === offsetsTopic) {
        for (let partitionIndex = 0; partitionIndex < responseTopic.partitions.length; partitionIndex += 1) {
          const partition = responseTopic.partitions[partitionIndex];
          if (partition) {
            responseTopic.partitions[partitionIndex] = { ...partition, errorCode: invalidTopic };
          }
        }
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requested = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (!requested || !responsePartition) {
          continue;
        }
        if (!metadata[requested.partitionIndex]) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: unknownTopicOrPartition };
          continue;
        }
        if (requested.committedOffset < 0n) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: invalidCommitOffsetSize };
          continue;
        }
        const memberPartitionError = this.validateModernOffsetCommitPartition(
          request,
          topic.name,
          requested.partitionIndex,
        );
        if (memberPartitionError !== 0) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: memberPartitionError };
          continue;
        }
        const leaderEpoch = request.apiVersion >= 6 ? requested.committedLeaderEpoch ?? -1 : -1;
        if (leaderEpoch < -1) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: invalidRequest };
          continue;
        }
        const committedMetadata = requested.committedMetadata ?? '';
        if (Buffer.byteLength(committedMetadata, 'utf8') > maxOffsetMetadataBytes) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: offsetMetadataTooLarge };
          continue;
        }
        validRecords.push({
          topicName: topic.name,
          partitionIndex: requested.partitionIndex,
          offset: requested.committedOffset,
          leaderEpoch,
          metadata: committedMetadata,
          expiresAt: now + retentionMs,
          ...(request.apiVersion >= 10 && topic.topicId !== undefined ? { topicId: topic.topicId } : {}),
          offsetLogPartition: this.partitionFor(request.groupId),
        });
      }
    }

    if (validRecords.length === 0) {
      return responseTopics;
    }
    const offsetLog = this.offsetsPartitions[validRecords[0]?.offsetLogPartition ?? -1];
    if (!offsetLog || validRecords.some((record) => record.offsetLogPartition !== validRecords[0]?.offsetLogPartition)) {
      return withPartitionErrors(responseTopics, validRecords, coordinatorNotAvailable);
    }
    const timestamp = Date.now();
    let batch: Uint8Array;
    try {
      batch = encodeRecordBatch(validRecords.map((record) => ({
        key: encodeOffsetCommitKey(request.groupId, record.topicName, record.partitionIndex),
        value: request.apiVersion <= 4 && requestedRetentionTimeMs !== -1n
          ? encodeOffsetCommitValueV1(record.offset, record.metadata, BigInt(timestamp), record.expiresAt)
          : request.apiVersion >= 10 && record.topicId !== undefined
            ? encodeOffsetCommitValueV4(
              record.offset,
              record.leaderEpoch,
              record.metadata,
              BigInt(timestamp),
              record.topicId,
            )
            : encodeOffsetCommitValueV3(record.offset, record.leaderEpoch, record.metadata, BigInt(timestamp)),
        timestamp,
      })), this.logManager.maxBatchBytes);
    } catch {
      return withPartitionErrors(responseTopics, validRecords, invalidRequest);
    }
    try {
      await this.appendOffsetLogBatch(validRecords[0]?.offsetLogPartition ?? -1, offsetLog, batch);
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return withPartitionErrors(responseTopics, validRecords, errorCode);
    }
    await this.refreshOffsetLogPartition(validRecords[0]?.offsetLogPartition ?? -1);
    return responseTopics;
  }

  async commitTransactionalOffsets(
    request: KafkaTxnOffsetCommitRequestV0 & { readonly apiVersion: number },
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.commitTransactionalOffsetsWithPartitionLock(request, transactionManager),
    );
  }

  private async commitTransactionalOffsetsWithPartitionLock(
    request: KafkaTxnOffsetCommitRequestV0 & { readonly apiVersion: number },
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
    }));
    if (!request.groupId) {
      return responseTopics.map((topic) => ({
        ...topic,
        partitions: topic.partitions.map((partition) => ({ ...partition, errorCode: invalidGroupId })),
      }));
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return responseTopics.map((topic) => ({
        ...topic,
        partitions: topic.partitions.map((partition) => ({ ...partition, errorCode: coordinatorNotAvailable })),
      }));
    }
    const memberError = this.validateOffsetCommitMember({
      groupId: request.groupId,
      generationId: request.generationIdOrMemberEpoch ?? -1,
      memberId: request.memberId ?? '',
      groupInstanceId: request.groupInstanceId ?? null,
      apiVersion: request.apiVersion,
      isTransactional: true,
    });
    if (memberError !== 0) {
      return withTopicPartitionErrors(responseTopics, memberError);
    }
    const validRecords: Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly offsetLogPartition: number;
    }> = [];
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      if (topic.name === offsetsTopic) {
        for (let partitionIndex = 0; partitionIndex < responseTopic.partitions.length; partitionIndex += 1) {
          const partition = responseTopic.partitions[partitionIndex];
          if (partition) {
            responseTopic.partitions[partitionIndex] = { ...partition, errorCode: invalidTopic };
          }
        }
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requested = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (!requested || !responsePartition) {
          continue;
        }
        if (!metadata[requested.partitionIndex]) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: unknownTopicOrPartition };
          continue;
        }
        const partitionMemberError = this.validateModernOffsetCommitPartition({
          groupId: request.groupId,
          generationId: request.generationIdOrMemberEpoch ?? -1,
          memberId: request.memberId ?? '',
          apiVersion: request.apiVersion,
          isTransactional: true,
        }, topic.name, requested.partitionIndex);
        if (partitionMemberError !== 0) {
          responseTopic.partitions[partitionIndex] = {
            ...responsePartition,
            errorCode: partitionMemberError,
          };
          continue;
        }
        if (requested.committedOffset < 0n) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: invalidCommitOffsetSize };
          continue;
        }
        const committedMetadata = requested.committedMetadata ?? '';
        if (Buffer.byteLength(committedMetadata, 'utf8') > maxOffsetMetadataBytes) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: offsetMetadataTooLarge };
          continue;
        }
        validRecords.push({
          topicName: topic.name,
          partitionIndex: requested.partitionIndex,
          offset: requested.committedOffset,
          leaderEpoch: requested.committedLeaderEpoch ?? -1,
          metadata: committedMetadata,
          offsetLogPartition: this.partitionFor(request.groupId),
        });
      }
    }
    if (validRecords.length === 0) {
      return responseTopics;
    }
    const offsetLog = this.offsetsPartitions[validRecords[0]?.offsetLogPartition ?? -1];
    if (!offsetLog || validRecords.some((record) => record.offsetLogPartition !== validRecords[0]?.offsetLogPartition)) {
      return withPartitionErrors(responseTopics, validRecords, coordinatorNotAvailable);
    }

    const timestamp = Date.now();
    const records = validRecords.map((record) => ({
      key: encodeOffsetCommitKey(request.groupId, record.topicName, record.partitionIndex),
      value: encodeOffsetCommitValueV3(record.offset, record.leaderEpoch, record.metadata, BigInt(timestamp)),
      timestamp,
    }));
    try {
      await transactionManager.appendCoordinatorGeneratedTransactionalBatch(
        request.transactionalId,
        request.producerId,
        request.producerEpoch,
        offsetsTopic,
        validRecords[0]?.offsetLogPartition ?? -1,
        records,
      );
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return withPartitionErrors(responseTopics, validRecords, errorCode);
    }

    for (const record of validRecords) {
      this.addPendingTransactionalOffset(request.producerId, {
        groupId: request.groupId,
        topic: record.topicName,
        partitionIndex: record.partitionIndex,
      });
    }

    return responseTopics;
  }

  async deleteOffsets(request: KafkaOffsetDeleteRequestOptions): Promise<KafkaOffsetDeleteResponse> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.deleteOffsetsWithPartitionLock(request, partition),
    );
  }

  private async deleteOffsetsWithPartitionLock(
    request: KafkaOffsetDeleteRequestOptions,
    offsetLogPartition: number,
  ): Promise<KafkaOffsetDeleteResponse> {
    if (request.groupId.length === 0) {
      return { errorCode: invalidGroupId, throttleTimeMs: 0, topics: [] };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    try {
      await this.refreshOffsetLogPartition(offsetLogPartition);
    } catch {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    const group = this.groups.get(request.groupId);
    if (group && group.members.size > 0 && group.protocolType !== 'consumer') {
      return { errorCode: nonEmptyGroup, throttleTimeMs: 0, topics: [] };
    }
    if (!group && !this.hasCommittedOffsets(request.groupId) &&
      !this.hasPendingTransactionalOffsets(request.groupId)) {
      return { errorCode: groupIdNotFound, throttleTimeMs: 0, topics: [] };
    }
    const subscribedTopics = group ? subscribedTopicsForGroup(group) : new Set<string>();

    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
    }));
    const tombstones = new Map<string, Uint8Array>();
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requestedPartition = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (requestedPartition === undefined || !responsePartition) {
          continue;
        }
        if (!metadata.some((partition) => partition.partition === requestedPartition)) {
          responseTopic.partitions[partitionIndex] = {
            ...responsePartition,
            errorCode: unknownTopicOrPartition,
          };
          continue;
        }
        if (group?.members.size && group.protocolType === 'consumer' &&
          (subscribedTopics === null || subscribedTopics.has(topic.name))) {
          responseTopic.partitions[partitionIndex] = {
            ...responsePartition,
            errorCode: groupSubscribedToTopic,
          };
          continue;
        }
        const hasCommittedOffset = this.getOffset(request.groupId, topic.name, requestedPartition) !== undefined;
        const hasPendingOffset = this.hasPendingTransactionalOffset(
          request.groupId,
          topic.name,
          requestedPartition,
        );
        if (hasCommittedOffset || hasPendingOffset) {
          tombstones.set(
            offsetKeyIdentity(request.groupId, topic.name, requestedPartition),
            encodeOffsetCommitKey(request.groupId, topic.name, requestedPartition),
          );
        }
      }
    }
    if (tombstones.size === 0) {
      return { errorCode: 0, throttleTimeMs: 0, topics: responseTopics };
    }
    const offsetLog = this.offsetsPartitions[offsetLogPartition];
    if (!offsetLog) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    const timestamp = Date.now();
    let batch: Uint8Array;
    try {
      batch = encodeRecordBatch([...tombstones.values()].map((key) => ({
        key,
        value: null,
        timestamp,
      })), this.logManager.maxBatchBytes);
    } catch {
      return { errorCode: invalidRequest, throttleTimeMs: 0, topics: [] };
    }
    try {
      await this.appendOffsetLogBatch(offsetLogPartition, offsetLog, batch);
      await this.refreshOffsetLogPartition(offsetLogPartition);
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return { errorCode, throttleTimeMs: 0, topics: [] };
    }
    return { errorCode: 0, throttleTimeMs: 0, topics: responseTopics };
  }

  async fetchOffsets(groupId: string, topics: readonly KafkaOffsetFetchTopicRequest[]): Promise<readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly committedOffset: bigint;
      readonly committedLeaderEpoch: number;
      readonly metadata: string | null;
      readonly errorCode: number;
    }[];
  }[]> {
    return (await this.fetchOffsetsResult(groupId, topics)).topics;
  }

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
  }> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      const baseErrorCode = groupId.length === 0
        ? invalidGroupId
        : this.isCoordinatorAvailable(groupId) ? 0 : coordinatorNotAvailable;
      if (baseErrorCode === 0) {
        await this.refreshOffsetLogPartition(partition);
      }
      const memberErrorCode = baseErrorCode === 0 && (options.apiVersion ?? 0) >= 9
        ? this.validateOffsetFetchMember({
          groupId,
          memberId: options.memberId ?? null,
          memberEpoch: options.memberEpoch ?? -1,
        })
        : 0;
      const errorCode = baseErrorCode || memberErrorCode;
      const groupOffsets = this.offsets.get(groupId);
      const requestedTopics: readonly KafkaOffsetFetchTopicRequest[] = topics ?? [...(groupOffsets?.entries() ?? [])]
        .map(([name, partitions]) => ({
          name,
          partitions: [...partitions.keys()].filter((partitionIndex) =>
            this.getOffset(groupId, name, partitionIndex) !== undefined),
        }))
        .filter((topic) => topic.partitions.length > 0);
      const responseTopics = requestedTopics.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.map((partitionIndex) => {
          const partitionErrorCode = errorCode || (
            options.requireStable && this.hasPendingTransactionalOffset(groupId, topic.name, partitionIndex)
              ? unstableOffsetCommit
              : 0
          );
          const storedValue = partitionErrorCode === 0 ? this.getOffset(groupId, topic.name, partitionIndex) : undefined;
          const mismatchedTopicId = topic.topicId !== undefined && topic.topicId !== zeroKafkaTopicId &&
            storedValue?.topicId !== undefined && storedValue.topicId !== zeroKafkaTopicId &&
            storedValue.topicId !== topic.topicId;
          const value = mismatchedTopicId ? undefined : storedValue;
          return {
            partitionIndex,
            committedOffset: value?.offset ?? -1n,
            committedLeaderEpoch: value?.leaderEpoch ?? -1,
            metadata: value?.metadata ?? '',
            errorCode: partitionErrorCode,
          };
        }),
      }));
      return { errorCode, topics: responseTopics };
    });
  }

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
    for (const group of this.streamsGroups.values()) {
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
    }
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
      this.streamsTopologyDescriptionBackoffs.delete(groupId);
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
  }): number {
    if (request.isTransactional && request.generationId < 0 && request.memberId.length === 0 &&
      (request.groupInstanceId === undefined || request.groupInstanceId === null)) {
      return 0;
    }
    const consumerGroup = this.consumerGroups.get(request.groupId);
    if (consumerGroup) {
      if (request.generationId < 0 && consumerGroup.members.size === 0) {
        return 0;
      }
      const member = consumerGroup.members.get(request.memberId);
      if (!member) {
        return unknownMemberId;
      }
      if (request.groupInstanceId !== undefined && request.groupInstanceId !== null &&
        member.metadata.instanceId !== request.groupInstanceId) {
        return fencedInstanceId;
      }
      if (!request.isTransactional && member.metadata.classicMemberMetadata === null && (request.apiVersion ?? 0) < 9) {
        return unsupportedVersion;
      }
      const memberEpoch = member.currentAssignment.memberEpoch;
      if (request.generationId > memberEpoch) {
        return member.metadata.classicMemberMetadata === null ? fencedMemberEpoch : illegalGeneration;
      }
      return 0;
    }
    if (request.generationId === -1 && request.memberId.length === 0) return 0;
    const group = this.groups.get(request.groupId);
    if (!group) {
      return unknownMemberId;
    }
    if (group.state === 'completing') {
      return rebalanceInProgress;
    }
    if (request.generationId !== group.generationId) {
      return illegalGeneration;
    }
    const member = group.members.get(request.memberId);
    if (!member) {
      return unknownMemberId;
    }
    return request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId
      ? fencedInstanceId
      : 0;
  }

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
  ): number {
    if (request.apiVersion < 9 && !request.isTransactional) {
      return 0;
    }
    const group = this.consumerGroups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member || request.generationId >= member.currentAssignment.memberEpoch) {
      return 0;
    }
    const topicId = this.logManager.getTopicId(topicName);
    if (topicId === undefined) {
      return 0;
    }
    const key = consumerGroupPartitionKey(topicId, partitionIndex);
    const assignedEpoch = flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions)
      .find((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition) === key)?.assignmentEpoch;
    const pendingRevocationEpoch = assignedEpoch === undefined
      ? flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation)
        .find((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition) === key)?.assignmentEpoch
      : undefined;
    const assignmentEpoch = assignedEpoch ?? pendingRevocationEpoch;
    if (assignmentEpoch === undefined || request.generationId < assignmentEpoch) {
      return member.metadata.classicMemberMetadata === null ? fencedMemberEpoch : illegalGeneration;
    }
    return 0;
  }

  private validateOffsetFetchMember(request: {
    readonly groupId: string;
    readonly memberId: string | null;
    readonly memberEpoch: number;
  }): number {
    if (request.memberId === null && request.memberEpoch < 0) {
      return 0;
    }
    const consumerGroup = this.consumerGroups.get(request.groupId);
    if (consumerGroup) {
      const member = request.memberId === null ? undefined : consumerGroup.members.get(request.memberId);
      if (!member) {
        return unknownMemberId;
      }
      return request.memberEpoch === member.currentAssignment.memberEpoch
        ? 0
        : member.metadata.classicMemberMetadata === null ? fencedMemberEpoch : illegalGeneration;
    }
    const group = this.groups.get(request.groupId);
    if (!group || request.memberId === null || !group.members.has(request.memberId)) {
      return unknownMemberId;
    }
    return request.memberEpoch === group.generationId ? 0 : illegalGeneration;
  }

  private scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void {
    if (group.rebalanceTimer) {
      return;
    }
    const delayMs = group.initialRebalanceDelay
      ? Math.min(timeoutMs, 3000)
      : Math.max(1, this.maxRebalanceTimeout(group));
    group.rebalanceTimer = setTimeout(() => {
      group.rebalanceTimer = undefined;
      group.initialRebalanceDelay = false;
      for (const member of [...group.members.values()]) {
        if (!member.joined) {
          this.removeMember(group, member.memberId);
        }
      }
      if (group.members.size === 0) {
        this.removeGroup(group);
        return;
      }
      this.completeRebalance(group);
    }, delayMs);
    group.rebalanceTimer.unref();
  }

  private maybeCompleteRebalance(group: ConsumerGroup): void {
    if (group.state !== 'preparing' || group.initialRebalanceDelay) {
      return;
    }
    if ([...group.members.values()].every((member) => member.joined)) {
      if (group.rebalanceTimer) {
        clearTimeout(group.rebalanceTimer);
        group.rebalanceTimer = undefined;
      }
      this.completeRebalance(group);
    }
  }

  private beginRebalance(group: ConsumerGroup): void {
    group.state = 'preparing';
    group.assignments.clear();
    for (const member of group.members.values()) {
      member.joined = false;
    }
  }

  private completeRebalance(group: ConsumerGroup): void {
    const protocolName = this.selectProtocol(group);
    if (!protocolName) {
      for (const waiter of group.joinWaiters.splice(0)) {
        this.removeJoinAbortListener(waiter);
        waiter.resolve(this.joinError(inconsistentGroupProtocol, waiter.memberId));
      }
      this.removeGroup(group);
      return;
    }
    group.protocolName = protocolName;
    if (!group.members.has(group.leaderId)) {
      group.leaderId = group.members.keys().next().value as string;
    }
    group.generationId += 1;
    group.state = 'completing';
    for (const waiter of group.joinWaiters.splice(0)) {
      this.removeJoinAbortListener(waiter);
      const isLeader = waiter.memberId === group.leaderId;
      waiter.resolve({
        throttleTimeMs: 0,
        errorCode: 0,
        generationId: group.generationId,
        protocolType: group.protocolType,
        protocolName,
        leader: group.leaderId,
        skipAssignment: false,
        memberId: waiter.memberId,
        members: isLeader
          ? [...group.members.values()].map((member) => ({
            memberId: member.memberId,
            groupInstanceId: member.groupInstanceId,
            metadata: member.protocols.get(protocolName) ?? new Uint8Array(),
          }))
          : [],
      });
    }
  }

  private selectProtocol(
    group: ConsumerGroup,
    candidate?: ReadonlyMap<string, Uint8Array>,
    replacingMemberId?: string,
  ): string | undefined {
    const members = [...group.members.values()].filter((member) => member.memberId !== replacingMemberId);
    if (candidate) {
      const candidateMember: GroupMember = {
        memberId: '',
        groupInstanceId: null,
        clientId: '',
        clientHost: '',
        protocolType: group.protocolType,
        protocols: new Map(candidate),
        sessionTimeoutMs: 1,
        rebalanceTimeoutMs: 1,
        joined: true,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      members.push(candidateMember);
    }
    const first = members[0];
    if (!first) {
      return undefined;
    }
    return [...first.protocols.keys()].find((name) => members.every((member) => member.protocols.has(name)));
  }

  private maxRebalanceTimeout(group: ConsumerGroup): number {
    let timeoutMs = 1;
    for (const member of group.members.values()) {
      timeoutMs = Math.max(timeoutMs, member.rebalanceTimeoutMs);
    }
    return timeoutMs;
  }

  private refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      if (this.groups.get(group.groupId) !== group || group.members.get(member.memberId) !== member) {
        return;
      }
      this.removeMember(group, member.memberId);
      if (group.members.size === 0) {
        this.removeGroup(group);
        return;
      }
      if (!group.members.has(group.leaderId)) {
        group.leaderId = group.members.keys().next().value as string;
      }
      this.beginRebalance(group);
      this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
    }, member.sessionTimeoutMs);
    member.heartbeatTimer.unref();
  }

  private removeMember(group: ConsumerGroup, memberId: string): void {
    const member = group.members.get(memberId);
    if (!member) {
      return;
    }
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
      member.heartbeatTimer = undefined;
    }
    group.members.delete(memberId);
    group.assignments.delete(memberId);
  }

  private removeMemberAndRebalance(group: ConsumerGroup, memberId: string): void {
    if (this.groups.get(group.groupId) !== group) {
      return;
    }
    this.removeMember(group, memberId);
    if (group.members.size === 0) {
      this.removeGroup(group);
      return;
    }
    if (!group.members.has(group.leaderId)) {
      group.leaderId = group.members.keys().next().value as string;
    }
    this.beginRebalance(group);
    this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
  }

  private removeGroup(group: ConsumerGroup, persistTombstone = true): void {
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
      waiter.resolve(this.joinError(unknownMemberId, waiter.memberId));
    }
    for (const waiter of group.syncWaiters.splice(0)) {
      this.clearSyncWaiter(waiter);
      waiter.resolve(this.syncError(unknownMemberId));
    }
    if (group.members.size === 0) {
      this.offsetGroupEmptySince.set(group.groupId, BigInt(Date.now()));
    }
    this.groups.delete(group.groupId);
    if (persistTombstone && group.persisted) {
      this.queueClassicGroupMetadataTombstone(group.groupId);
    }
  }

  private removeJoinWaiter(group: ConsumerGroup, waiter: JoinWaiter): void {
    const index = group.joinWaiters.indexOf(waiter);
    if (index >= 0) {
      group.joinWaiters.splice(index, 1);
    }
    this.removeJoinAbortListener(waiter);
  }

  private removeJoinAbortListener(waiter: JoinWaiter): void {
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
  }

  private removeSyncWaiter(group: ConsumerGroup, waiter: SyncWaiter): void {
    const index = group.syncWaiters.indexOf(waiter);
    if (index >= 0) {
      group.syncWaiters.splice(index, 1);
    }
    this.clearSyncWaiter(waiter);
  }

  private clearSyncWaiter(waiter: SyncWaiter): void {
    clearTimeout(waiter.timer);
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
  }

  private joinError(errorCode: number, memberId: string): JoinGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      generationId: -1,
      protocolType: null,
      protocolName: null,
      leader: '',
      skipAssignment: false,
      memberId,
      members: [],
    };
  }

  private syncError(errorCode: number): SyncGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      protocolType: null,
      protocolName: null,
      assignment: new Uint8Array(),
    };
  }

  private syncSuccess(group: ConsumerGroup, assignment: Uint8Array): SyncGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      protocolType: group.protocolType,
      protocolName: group.protocolName,
      assignment,
    };
  }

  private classicMemberReservationKey(groupId: string, memberId: string): string {
    return JSON.stringify([groupId, memberId]);
  }

  private prunePendingClassicMemberIds(): void {
    const now = Date.now();
    for (const [key, expiresAt] of this.pendingClassicMemberIds) {
      if (expiresAt <= now) {
        this.pendingClassicMemberIds.delete(key);
      }
    }
  }

  private createMemberId(): string {
    this.nextMemberId += 1;
    return `${this.broker.nodeId}-${this.nextMemberId.toString(16).padStart(8, '0')}`;
  }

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

  private setOffset(groupId: string, topic: string, partition: number, value: OffsetValue): void {
    let groupOffsets = this.offsets.get(groupId);
    if (!groupOffsets) {
      groupOffsets = new Map();
      this.offsets.set(groupId, groupOffsets);
    }
    let topicOffsets = groupOffsets.get(topic);
    if (!topicOffsets) {
      topicOffsets = new Map();
      groupOffsets.set(topic, topicOffsets);
    }
    topicOffsets.set(partition, value);
  }

  private deleteOffset(groupId: string, topic: string, partition: number): void {
    const groupOffsets = this.offsets.get(groupId);
    const topicOffsets = groupOffsets?.get(topic);
    topicOffsets?.delete(partition);
    if (topicOffsets?.size === 0) {
      groupOffsets?.delete(topic);
    }
    if (groupOffsets?.size === 0) {
      this.offsets.delete(groupId);
      this.offsetGroupEmptySince.delete(groupId);
    }
  }

  private getOffset(groupId: string, topic: string, partition: number): OffsetValue | undefined {
    const value = this.offsets.get(groupId)?.get(topic)?.get(partition);
    if (!value) {
      return undefined;
    }
    const groupActive = this.isOffsetGroupActive(groupId);
    if (groupActive && this.shouldRetainActiveGroupOffset(groupId, topic)) {
      return value;
    }
    const emptySince = groupActive ? undefined : this.offsetGroupEmptySince.get(groupId);
    const expirationTime = emptySince === undefined
      ? value.expiresAt
      : (value.committedAt > emptySince ? value.committedAt : emptySince) + value.retentionMs;
    if (expirationTime >= 0n && expirationTime <= BigInt(Date.now())) {
      this.deleteOffset(groupId, topic, partition);
      return undefined;
    }
    return value;
  }

  private isOffsetGroupActive(groupId: string): boolean {
    return (this.groups.get(groupId)?.members.size ?? 0) > 0 ||
      [...(this.consumerGroups.get(groupId)?.members.values() ?? [])]
        .some((member) => member.currentAssignment.memberEpoch !== -2);
  }

  private shouldRetainActiveGroupOffset(groupId: string, topic: string): boolean {
    const classicGroup = this.groups.get(groupId);
    if (classicGroup && classicGroup.members.size > 0) {
      if (classicGroup.protocolType !== 'consumer' || classicGroup.state !== 'stable') {
        return true;
      }
      const subscribedTopics = subscribedTopicsForGroup(classicGroup);
      return subscribedTopics === null || subscribedTopics.has(topic);
    }

    const consumerGroup = this.consumerGroups.get(groupId);
    for (const member of consumerGroup?.members.values() ?? []) {
      if (member.currentAssignment.memberEpoch === -2) {
        continue;
      }
      if (member.metadata.subscribedTopicNames.includes(topic)) {
        return true;
      }
      if (member.metadata.subscribedTopicRegex !== null) {
        const expression = compileConsumerGroupRegex(member.metadata.subscribedTopicRegex);
        if (expression === null || expression.matches(topic)) {
          return true;
        }
      }
    }
    return false;
  }

  private updateOffsetGroupEmptySince(
    groupId: string,
    wasActive: boolean,
    timestamp: bigint,
    memberRemoved: boolean,
  ): void {
    if (this.isOffsetGroupActive(groupId)) {
      this.offsetGroupEmptySince.delete(groupId);
    } else if (wasActive || memberRemoved) {
      this.offsetGroupEmptySince.set(groupId, timestamp);
    }
  }

  private hasCommittedOffsets(groupId: string): boolean {
    const topics = this.offsets.get(groupId);
    if (!topics) {
      return false;
    }
    for (const [topic, partitions] of topics) {
      for (const partition of partitions.keys()) {
        if (this.getOffset(groupId, topic, partition) !== undefined) {
          return true;
        }
      }
    }
    return false;
  }

  private hasPendingTransactionalOffsets(groupId: string): boolean {
    return this.pendingOffsetKeysForGroup(groupId).length > 0;
  }

  private hasPendingTransactionalOffset(groupId: string, topic: string, partitionIndex: number): boolean {
    const identity = offsetKeyIdentity(groupId, topic, partitionIndex);
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      if (pendingOffsets.has(identity)) {
        return true;
      }
    }
    return false;
  }

  private pendingOffsetKeysForGroup(groupId: string): PendingOffsetKey[] {
    const pending: PendingOffsetKey[] = [];
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      for (const offset of pendingOffsets.values()) {
        if (offset.groupId === groupId) {
          pending.push(offset);
        }
      }
    }
    return pending;
  }

  private pendingOffsetGroupIds(): Set<string> {
    const groupIds = new Set<string>();
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      for (const offset of pendingOffsets.values()) {
        groupIds.add(offset.groupId);
      }
    }
    return groupIds;
  }

  private addPendingTransactionalOffset(producerId: bigint, offset: PendingOffsetKey): void {
    const producerKey = producerId.toString();
    let pendingOffsets = this.pendingTransactionalOffsets.get(producerKey);
    if (!pendingOffsets) {
      pendingOffsets = new Map();
      this.pendingTransactionalOffsets.set(producerKey, pendingOffsets);
    }
    pendingOffsets.set(
      offsetKeyIdentity(offset.groupId, offset.topic, offset.partitionIndex),
      offset,
    );
  }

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
    if (key.type === 'streams-group-metadata' && bytes === null) {
      const removed = this.streamsGroups.get(key.groupId);
      for (const member of removed?.members.values() ?? []) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
        }
      }
      this.streamsGroups.delete(key.groupId);
      return;
    }
    let group = this.streamsGroups.get(key.groupId);
    if (!group) {
      group = newStreamsGroupState(key.groupId);
      this.streamsGroups.set(key.groupId, group);
    }
    if (bytes === null) {
      switch (key.type) {
        case 'streams-group-member-metadata': {
          const member = group.members.get(key.memberId);
          if (member?.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
          group.members.delete(key.memberId);
          break;
        }
        case 'streams-group-current-assignment': {
          const member = group.members.get(key.memberId);
          if (member) {
            member.currentAssignment = null;
          }
          break;
        }
        case 'streams-group-target-assignment':
          group.targetAssignments.delete(key.memberId);
          break;
        case 'streams-group-target-assignment-metadata':
          group.assignmentEpoch = 0;
          group.assignmentTimestamp = 0n;
          break;
        case 'streams-group-topology':
          group.topology = null;
          break;
        case 'streams-group-metadata':
          group.groupEpoch = 0;
          group.metadataHash = 0n;
          group.validatedTopologyEpoch = -1;
          group.lastAssignmentConfigs = null;
          group.storedDescriptionTopologyEpoch = -1;
          group.failedDescriptionTopologyEpoch = -1;
          break;
      }
      return;
    }
    const value = decodeStreamsGroupRecordValue(key, bytes);
    switch (key.type) {
      case 'streams-group-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
        }
        group.groupEpoch = value.groupEpoch;
        group.metadataHash = value.metadataHash;
        group.validatedTopologyEpoch = value.validatedTopologyEpoch;
        group.lastAssignmentConfigs = value.lastAssignmentConfigs;
        group.storedDescriptionTopologyEpoch = value.storedDescriptionTopologyEpoch;
        group.failedDescriptionTopologyEpoch = value.failedDescriptionTopologyEpoch;
        break;
      case 'streams-group-member-metadata': {
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
        }
        const member = group.members.get(key.memberId) ?? newStreamsGroupMemberState();
        member.metadata = value;
        group.members.set(key.memberId, member);
        break;
      }
      case 'streams-group-current-assignment': {
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
        }
        const member = group.members.get(key.memberId) ?? newStreamsGroupMemberState();
        member.currentAssignment = value;
        group.members.set(key.memberId, member);
        break;
      }
      case 'streams-group-target-assignment':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
        }
        group.targetAssignments.set(key.memberId, value);
        break;
      case 'streams-group-target-assignment-metadata':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
        }
        group.assignmentEpoch = value.assignmentEpoch;
        group.assignmentTimestamp = value.assignmentTimestamp;
        break;
      case 'streams-group-topology':
        if (value.type !== key.type) {
          throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
        }
        group.topology = value.topology;
        break;
    }
  }

  private clearPendingTransactionalOffsets(producerId: bigint): void {
    this.pendingTransactionalOffsets.delete(producerId.toString());
  }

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

function withTopicPartitionErrors<T extends {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}>(topics: readonly T[], errorCode: number): T[] {
  return topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => ({ ...partition, errorCode })),
  }));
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

function subscribedTopicsForGroup(group: ConsumerGroup): Set<string> | null {
  if (group.members.size === 0 || group.protocolType !== 'consumer') {
    return new Set();
  }
  if (group.protocolName.length === 0) {
    return null;
  }
  const topics = new Set<string>();
  try {
    for (const member of group.members.values()) {
      const metadata = member.protocols.get(group.protocolName);
      if (!metadata) {
        return null;
      }
      for (const topic of decodeConsumerSubscription(metadata).topics) {
        topics.add(topic);
      }
    }
  } catch {
    return null;
  }
  return topics;
}

function withPartitionErrors<T extends {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}>(
  topics: readonly T[],
  records: readonly { readonly topicName: string; readonly partitionIndex: number }[],
  errorCode: number,
): T[] {
  const failed = new Set(records.map((record) => `${record.topicName}\u0000${record.partitionIndex}`));
  return topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => failed.has(`${topic.name}\u0000${partition.partitionIndex}`)
      ? { ...partition, errorCode }
      : partition),
  }));
}

function encodeOffsetCommitKey(groupId: string, topic: string, partition: number): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeString(groupId)
    .writeString(topic)
    .writeInt32(partition)
    .toUint8Array();
}

function newShareGroupState(groupId: string): ShareGroupState {
  return {
    groupId,
    groupEpoch: 0,
    metadataHash: 0n,
    assignmentEpoch: 0,
    assignmentTimestamp: 0n,
    members: new Map(),
    targetAssignments: new Map(),
    initializedTopicPartitions: new Map(),
    initializingTopicPartitions: new Map(),
    deletingTopics: new Map(),
  };
}

function newShareGroupMemberState(memberId: string): ShareGroupMemberState {
  return {
    memberId,
    rackId: null,
    clientId: '',
    clientHost: '',
    subscribedTopicNames: [],
    memberEpoch: 0,
    previousMemberEpoch: -1,
    state: 0,
    assignedPartitions: [],
    heartbeatTimer: undefined,
    lastHeartbeatAt: 0,
  };
}

function cloneShareGroupState(group: ShareGroupState | undefined, groupId: string): ShareGroupState {
  const clone = newShareGroupState(groupId);
  if (!group) {
    return clone;
  }
  clone.groupEpoch = group.groupEpoch;
  clone.metadataHash = group.metadataHash;
  clone.assignmentEpoch = group.assignmentEpoch;
  clone.assignmentTimestamp = group.assignmentTimestamp;
  for (const [memberId, member] of group.members) {
    clone.members.set(memberId, {
      ...member,
      subscribedTopicNames: [...member.subscribedTopicNames],
      assignedPartitions: cloneShareTopicPartitions(member.assignedPartitions),
      heartbeatTimer: undefined,
    });
  }
  for (const [memberId, assignment] of group.targetAssignments) {
    clone.targetAssignments.set(memberId, cloneShareTopicPartitions(assignment));
  }
  for (const [topicId, topic] of group.initializedTopicPartitions) {
    clone.initializedTopicPartitions.set(topicId, {
      topicName: topic.topicName,
      partitions: new Set(topic.partitions),
    });
  }
  for (const [topicId, topic] of group.initializingTopicPartitions) {
    clone.initializingTopicPartitions.set(topicId, {
      topicName: topic.topicName,
      partitions: new Set(topic.partitions),
    });
  }
  for (const [topicId, topicName] of group.deletingTopics) {
    clone.deletingTopics.set(topicId, topicName);
  }
  return clone;
}

function cloneShareTopicPartitions(
  topics: readonly KafkaShareTopicPartitions[],
): KafkaShareTopicPartitions[] {
  return topics.map((topic) => ({ topicId: topic.topicId, partitions: [...topic.partitions] }));
}

function replaceShareGroupTargetAssignments(
  group: ShareGroupState,
  assignments: ReadonlyMap<string, readonly KafkaShareTopicPartitions[]>,
): void {
  group.targetAssignments.clear();
  for (const memberId of group.members.keys()) {
    group.targetAssignments.set(memberId, cloneShareTopicPartitions(assignments.get(memberId) ?? []));
  }
}

function computeShareGroupTargetAssignments(
  group: ShareGroupState,
  logManager: KafkaLogManager,
): Map<string, KafkaShareTopicPartitions[]> {
  const assignments = new Map<string, Map<string, Set<number>>>();
  for (const memberId of group.members.keys()) {
    assignments.set(memberId, new Map());
  }
  const topicNames = new Set([...group.members.values()].flatMap((member) => member.subscribedTopicNames));
  for (const topicName of [...topicNames].sort(compareKafkaStrings)) {
    const topicId = logManager.getTopicId(topicName);
    const partitions = logManager.getTopicPartitionMetadata(topicName).map(({ partition }) => partition);
    if (!topicId || partitions.length === 0) {
      continue;
    }
    const subscribers = [...group.members.values()]
      .filter((member) => member.subscribedTopicNames.includes(topicName))
      .map((member) => member.memberId)
      .sort(compareKafkaStrings);
    if (subscribers.length === 0) {
      continue;
    }
    const desiredSharing = Math.min(subscribers.length, Math.ceil(subscribers.length / partitions.length));
    for (let partitionIndex = 0; partitionIndex < partitions.length; partitionIndex += 1) {
      const partition = partitions[partitionIndex];
      if (partition === undefined) {
        continue;
      }
      const firstSubscriberIndex = partitionIndex * desiredSharing;
      for (let shareIndex = 0; shareIndex < desiredSharing; shareIndex += 1) {
        const memberId = subscribers[(firstSubscriberIndex + shareIndex) % subscribers.length];
        if (!memberId) {
          continue;
        }
        const memberAssignment = assignments.get(memberId);
        if (!memberAssignment) {
          continue;
        }
        const memberPartitions = memberAssignment.get(topicId) ?? new Set<number>();
        memberPartitions.add(partition);
        memberAssignment.set(topicId, memberPartitions);
      }
    }
  }
  return new Map([...assignments].map(([memberId, topics]) => [
    memberId,
    [...topics]
      .sort(([leftId], [rightId]) => compareKafkaUuids(leftId, rightId))
      .map(([topicId, partitions]) => ({
        topicId,
        partitions: [...partitions].sort((left, right) => left - right),
      })),
  ]));
}

function describeShareGroupAssignment(
  assignment: readonly KafkaShareTopicPartitions[],
  logManager: KafkaLogManager,
): KafkaShareGroupAssignment {
  return {
    topicPartitions: assignment.flatMap((topic) => {
      const topicName = logManager.getTopicName(topic.topicId);
      return topicName === undefined
        ? []
        : [{ topicId: topic.topicId, topicName, partitions: [...topic.partitions] }];
    }),
  };
}

function shareGroupMemberMetadataEqual(
  left: ShareGroupMemberState,
  right: ShareGroupMemberState,
): boolean {
  return left.rackId === right.rackId && left.clientId === right.clientId &&
    left.clientHost === right.clientHost && sameStrings(left.subscribedTopicNames, right.subscribedTopicNames);
}

function shareTopicPartitionsEqual(
  left: readonly KafkaShareTopicPartitions[],
  right: readonly KafkaShareTopicPartitions[],
): boolean {
  const normalize = (topics: readonly KafkaShareTopicPartitions[]): string[] => topics
    .flatMap((topic) => topic.partitions.map((partition) => `${topic.topicId}:${partition}`))
    .sort(compareKafkaStrings);
  const leftKeys = normalize(left);
  const rightKeys = normalize(right);
  return leftKeys.length === rightKeys.length && leftKeys.every((key, index) => key === rightKeys[index]);
}

function shareGroupTargetAssignmentsEqual(
  left: ReadonlyMap<string, readonly KafkaShareTopicPartitions[]>,
  right: ReadonlyMap<string, readonly KafkaShareTopicPartitions[]>,
): boolean {
  return left.size === right.size && [...left].every(([memberId, assignment]) => {
    const nextAssignment = right.get(memberId);
    return nextAssignment !== undefined && shareTopicPartitionsEqual(assignment, nextAssignment);
  });
}

function hashShareGroupSubscriptions(group: ShareGroupState): bigint {
  const counts = new Map<string, number>();
  for (const member of group.members.values()) {
    for (const topicName of member.subscribedTopicNames) {
      if (group.members.size > 0) {
        counts.set(topicName, (counts.get(topicName) ?? 0) + 1);
      }
    }
  }
  let hash = 0xcbf29ce484222325n;
  for (const [topicName, count] of [...counts].sort(([left], [right]) => compareKafkaStrings(left, right))) {
    const bytes = Buffer.from(`${topicName}\u0000${count}\u0000`, 'utf8');
    for (const byte of bytes) {
      hash ^= BigInt(byte);
      hash = BigInt.asUintN(64, hash * 0x100000001b3n);
    }
  }
  return BigInt.asIntN(64, hash);
}

function shareHeartbeatError(errorCode: number, errorMessage: string | null = null): KafkaShareGroupHeartbeatResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    errorMessage,
    memberId: null,
    memberEpoch: 0,
    heartbeatIntervalMs: 0,
    assignment: null,
  };
}

function validateShareGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaShareGroupHeartbeatRequest,
): number {
  if (!Number.isInteger(apiVersion) || apiVersion !== 1) {
    return unsupportedVersion;
  }
  if (request.groupId.length === 0) {
    return invalidGroupId;
  }
  if (request.memberId.length === 0 || request.rackId === '' || request.memberEpoch < -1 ||
    request.subscribedTopicNames?.some((topicName) => topicName.length === 0)) {
    return invalidRequest;
  }
  if (request.memberEpoch === 0 &&
    (request.subscribedTopicNames === null || request.subscribedTopicNames.length === 0)) {
    return invalidRequest;
  }
  return 0;
}

function newConsumerGroupState(groupId: string): ConsumerGroupState {
  return {
    groupId,
    groupEpoch: 0,
    metadataHash: 0n,
    assignmentEpoch: 0,
    assignmentTimestamp: 0n,
    members: new Map(),
    targetAssignments: new Map(),
  };
}

function newStreamsGroupState(groupId: string): StreamsGroupState {
  return {
    groupId,
    groupEpoch: 0,
    metadataHash: 0n,
    validatedTopologyEpoch: -1,
    lastAssignmentConfigs: null,
    storedDescriptionTopologyEpoch: -1,
    failedDescriptionTopologyEpoch: -1,
    assignmentEpoch: 0,
    assignmentTimestamp: 0n,
    topology: null,
    members: new Map(),
    targetAssignments: new Map(),
  };
}

function newStreamsGroupMemberState(): StreamsGroupMemberState {
  return { metadata: null, currentAssignment: null, heartbeatTimer: undefined, lastHeartbeatAt: 0 };
}

function cloneStreamsGroupState(group: StreamsGroupState): StreamsGroupState {
  return {
    ...group,
    members: new Map([...group.members].map(([memberId, member]) => [memberId, { ...member }])),
    targetAssignments: new Map([...group.targetAssignments].map(([memberId, assignment]) => [
      memberId,
      {
        ...assignment,
        activeTasks: assignment.activeTasks.map(cloneStreamsTaskIds),
        standbyTasks: assignment.standbyTasks.map(cloneStreamsTaskIds),
        warmupTasks: assignment.warmupTasks.map(cloneStreamsTaskIds),
      },
    ])),
    topology: group.topology ? cloneStreamsTopology(group.topology) : null,
  };
}

function cloneStreamsTopology(topology: KafkaStreamsGroupTopology): KafkaStreamsGroupTopology {
  return {
    epoch: topology.epoch,
    subtopologies: topology.subtopologies.map((subtopology) => ({
      ...subtopology,
      sourceTopics: [...subtopology.sourceTopics],
      sourceTopicRegex: [...subtopology.sourceTopicRegex],
      repartitionSinkTopics: [...subtopology.repartitionSinkTopics],
      stateChangelogTopics: subtopology.stateChangelogTopics.map((topic) => ({
        ...topic,
        topicConfigs: [...topic.topicConfigs],
      })),
      repartitionSourceTopics: subtopology.repartitionSourceTopics.map((topic) => ({
        ...topic,
        topicConfigs: [...topic.topicConfigs],
      })),
      copartitionGroups: subtopology.copartitionGroups.map((group) => ({
        sourceTopics: [...group.sourceTopics],
        sourceTopicRegex: [...group.sourceTopicRegex],
        repartitionSourceTopics: [...group.repartitionSourceTopics],
      })),
    })),
  };
}

function cloneStreamsTaskIds(tasks: KafkaStreamsGroupTaskIds): KafkaStreamsGroupTaskIds {
  return { subtopologyId: tasks.subtopologyId, partitions: [...tasks.partitions] };
}

function streamsMemberMetadataEqual(
  left: KafkaStreamsGroupMemberMetadataRecord,
  right: KafkaStreamsGroupMemberMetadataRecord,
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

function streamsTopologyEqual(
  left: KafkaStreamsGroupTopology | null | undefined,
  right: KafkaStreamsGroupTopology | null | undefined,
): boolean {
  return left === right || (left !== null && left !== undefined && right !== null && right !== undefined &&
    JSON.stringify(left) === JSON.stringify(right));
}

function streamsTargetAssignmentsEqual(
  current: ReadonlyMap<string, StreamsGroupTargetAssignment>,
  next: ReadonlyMap<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>,
): boolean {
  if (current.size !== next.size) {
    return false;
  }
  for (const [memberId, assignment] of next) {
    const existing = current.get(memberId);
    if (!existing || JSON.stringify({
      activeTasks: existing.activeTasks,
      standbyTasks: existing.standbyTasks,
      warmupTasks: existing.warmupTasks,
    }) !== JSON.stringify(assignment)) {
      return false;
    }
  }
  return true;
}

function streamsCurrentAssignmentsEqual(
  left: StreamsGroupMemberAssignment | null | undefined,
  right: StreamsGroupMemberAssignment | null | undefined,
): boolean {
  if (!left || !right) {
    return left === right;
  }
  return JSON.stringify(left) === JSON.stringify(right);
}

type StreamsTaskPosition = { readonly subtopologyId: string; readonly partition: number };
type StreamsTaskEpochPosition = StreamsTaskPosition & { readonly assignmentEpoch: number };
type StreamsGroupTargetAssignmentData = {
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
};

function streamsTaskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId.length}:${subtopologyId}:${partition}`;
}

function flattenStreamsTasks(
  tasks: readonly KafkaStreamsGroupRecordTaskIds[],
  fallbackEpoch: number,
): Map<string, StreamsTaskEpochPosition> {
  const result = new Map<string, StreamsTaskEpochPosition>();
  for (const task of tasks) {
    for (const [index, partition] of task.partitions.entries()) {
      const assignmentEpoch = task.assignmentEpochs?.[index] ?? fallbackEpoch;
      result.set(streamsTaskKey(task.subtopologyId, partition), {
        subtopologyId: task.subtopologyId,
        partition,
        assignmentEpoch,
      });
    }
  }
  return result;
}

function flattenStreamsTargetTasks(tasks: readonly KafkaStreamsGroupTaskIds[]): Map<string, StreamsTaskPosition> {
  const result = new Map<string, StreamsTaskPosition>();
  for (const task of tasks) {
    for (const partition of task.partitions) {
      result.set(streamsTaskKey(task.subtopologyId, partition), {
        subtopologyId: task.subtopologyId,
        partition,
      });
    }
  }
  return result;
}

function groupStreamsTaskEpochs(tasks: ReadonlyMap<string, StreamsTaskEpochPosition>): KafkaStreamsGroupRecordTaskIds[] {
  const grouped = new Map<string, { partitions: number[]; epochs: number[] }>();
  for (const task of tasks.values()) {
    const group = grouped.get(task.subtopologyId) ?? { partitions: [], epochs: [] };
    group.partitions.push(task.partition);
    group.epochs.push(task.assignmentEpoch);
    grouped.set(task.subtopologyId, group);
  }
  return [...grouped]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([subtopologyId, group]) => {
      const ordered = group.partitions.map((partition, index) => ({ partition, epoch: group.epochs[index] ?? 0 }))
        .sort((left, right) => left.partition - right.partition);
      return {
        subtopologyId,
        partitions: ordered.map(({ partition }) => partition),
        assignmentEpochs: ordered.map(({ epoch }) => epoch),
      };
    });
}

function groupStreamsTasks(tasks: ReadonlyMap<string, StreamsTaskPosition>): KafkaStreamsGroupTaskIds[] {
  const grouped = new Map<string, number[]>();
  for (const task of tasks.values()) {
    const partitions = grouped.get(task.subtopologyId) ?? [];
    partitions.push(task.partition);
    grouped.set(task.subtopologyId, partitions);
  }
  return [...grouped]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([subtopologyId, partitions]) => ({
      subtopologyId,
      partitions: partitions.sort((left, right) => left - right),
    }));
}

function emptyStreamsGroupTargetAssignment(): StreamsGroupTargetAssignmentData {
  return { activeTasks: [], standbyTasks: [], warmupTasks: [] };
}

function streamsOwnedTasksFromHeartbeat(
  request: KafkaStreamsGroupHeartbeatRequest,
): ReadonlySet<string> | null {
  if (request.activeTasks === null || request.standbyTasks === null || request.warmupTasks === null) {
    return null;
  }
  const result = new Set<string>();
  const add = (role: string, tasks: readonly KafkaStreamsGroupTaskIds[]) => {
    for (const task of tasks) {
      for (const partition of task.partitions) {
        result.add(`${role}:${streamsTaskKey(task.subtopologyId, partition)}`);
      }
    }
  };
  add('active', request.activeTasks);
  add('standby', request.standbyTasks);
  add('warmup', request.warmupTasks);
  return result;
}

function collectStreamsCurrentActiveTaskOwners(group: StreamsGroupState): ReadonlySet<string> {
  const owners = new Set<string>();
  for (const member of group.members.values()) {
    const assignment = member.currentAssignment;
    if (!assignment) {
      continue;
    }
    for (const tasks of [assignment.activeTasks, assignment.activeTasksPendingRevocation]) {
      for (const task of tasks) {
        for (const partition of task.partitions) {
          owners.add(streamsTaskKey(task.subtopologyId, partition));
        }
      }
    }
  }
  return owners;
}

function reconcileStreamsCurrentAssignment(
  current: StreamsGroupMemberAssignment | null,
  target: StreamsGroupTargetAssignmentData,
  targetEpoch: number,
  activeTaskOwners: ReadonlySet<string>,
  ownedTasks: ReadonlySet<string> | null,
): StreamsGroupMemberAssignment | null {
  const currentEpoch = current?.memberEpoch ?? 0;
  const state = current?.state ?? 1;
  if (state === 127) {
    return null;
  }
  let epochForReconcile = currentEpoch;
  if (state === 2) {
    if (!current || ownedTasks === null || streamsRevocationHasOwnedTasks(current, ownedTasks)) {
      return current;
    }
    epochForReconcile += 1;
  } else if (state !== 1 && state !== 3) {
    return null;
  } else if (state === 1 && currentEpoch === targetEpoch) {
    return current;
  }

  const currentActive = flattenStreamsTasks(current?.activeTasks ?? [], currentEpoch);
  const targetActive = flattenStreamsTargetTasks(target.activeTasks);
  const assignedActive = new Map<string, StreamsTaskEpochPosition>();
  const pendingActiveRevocation = new Map<string, StreamsTaskEpochPosition>();
  const pendingActiveAssignment = new Map<string, StreamsTaskEpochPosition>();
  let hasUnreleasedTasks = false;
  for (const [key, task] of currentActive) {
    if (targetActive.has(key)) {
      assignedActive.set(key, task);
    } else {
      pendingActiveRevocation.set(key, task);
    }
  }
  for (const [key, task] of targetActive) {
    if (assignedActive.has(key)) {
      continue;
    }
    if (activeTaskOwners.has(key)) {
      hasUnreleasedTasks = true;
      continue;
    }
    pendingActiveAssignment.set(key, { ...task, assignmentEpoch: targetEpoch });
  }

  const currentStandby = flattenStreamsTargetTasks(current?.standbyTasks ?? []);
  const targetStandby = flattenStreamsTargetTasks(target.standbyTasks);
  const assignedStandby = new Map<string, StreamsTaskPosition>();
  const pendingStandbyRevocation = new Map<string, StreamsTaskPosition>();
  for (const [key, task] of currentStandby) {
    if (targetStandby.has(key)) {
      assignedStandby.set(key, task);
    } else {
      pendingStandbyRevocation.set(key, task);
    }
  }
  for (const [key, task] of targetStandby) {
    if (!assignedStandby.has(key)) {
      assignedStandby.set(key, task);
    }
  }

  const currentWarmup = flattenStreamsTargetTasks(current?.warmupTasks ?? []);
  const targetWarmup = flattenStreamsTargetTasks(target.warmupTasks);
  const assignedWarmup = new Map<string, StreamsTaskPosition>();
  const pendingWarmupRevocation = new Map<string, StreamsTaskPosition>();
  for (const [key, task] of currentWarmup) {
    if (targetWarmup.has(key)) {
      assignedWarmup.set(key, task);
    } else {
      pendingWarmupRevocation.set(key, task);
    }
  }
  for (const [key, task] of targetWarmup) {
    if (!assignedWarmup.has(key)) {
      assignedWarmup.set(key, task);
    }
  }

  const revocationPending = pendingActiveRevocation.size > 0 || pendingStandbyRevocation.size > 0 ||
    pendingWarmupRevocation.size > 0;
  const revocationUnacknowledged = revocationPending && (ownedTasks === null ||
    [...pendingActiveRevocation.keys()].some((key) => ownedTasks.has(`active:${key}`)) ||
    [...pendingStandbyRevocation.keys()].some((key) => ownedTasks.has(`standby:${key}`)) ||
    [...pendingWarmupRevocation.keys()].some((key) => ownedTasks.has(`warmup:${key}`)));

  const nextState = revocationUnacknowledged ? 2 : hasUnreleasedTasks ? 3 : 1;
  const memberEpoch = revocationUnacknowledged ? epochForReconcile : targetEpoch;
  return {
    type: 'streams-group-current-assignment',
    memberEpoch,
    previousMemberEpoch: current?.memberEpoch ?? 0,
    state: nextState,
    activeTasks: groupStreamsTaskEpochs(new Map([...assignedActive, ...pendingActiveAssignment])),
    standbyTasks: groupStreamsTasks(assignedStandby),
    warmupTasks: groupStreamsTasks(assignedWarmup),
    activeTasksPendingRevocation: groupStreamsTaskEpochs(pendingActiveRevocation),
    standbyTasksPendingRevocation: groupStreamsTasks(pendingStandbyRevocation),
    warmupTasksPendingRevocation: groupStreamsTasks(pendingWarmupRevocation),
  };
}

function streamsRevocationHasOwnedTasks(
  current: StreamsGroupMemberAssignment,
  ownedTasks: ReadonlySet<string>,
): boolean {
  const check = (role: string, tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.some((task) =>
    task.partitions.some((partition) => ownedTasks.has(`${role}:${streamsTaskKey(task.subtopologyId, partition)}`)));
  return check('active', current.activeTasksPendingRevocation) ||
    check('standby', current.standbyTasksPendingRevocation) ||
    check('warmup', current.warmupTasksPendingRevocation);
}

function streamsOwnedTasksFitAssignment(
  request: KafkaStreamsGroupHeartbeatRequest,
  current: StreamsGroupMemberAssignment,
): boolean {
  if (request.activeTasks === null || request.standbyTasks === null || request.warmupTasks === null) {
    return false;
  }
  const contains = (
    owned: readonly KafkaStreamsGroupTaskIds[],
    assigned: readonly KafkaStreamsGroupRecordTaskIds[],
  ) => {
    const assignedTasks = flattenStreamsTasks(assigned, current.memberEpoch);
    return owned.every((task) => task.partitions.every((partition) =>
      assignedTasks.has(streamsTaskKey(task.subtopologyId, partition))));
  };
  return contains(request.activeTasks, current.activeTasks) &&
    contains(request.standbyTasks, current.standbyTasks) &&
    contains(request.warmupTasks, current.warmupTasks);
}

function cloneStreamsCurrentAssignment(
  assignment: StreamsGroupMemberAssignment,
): StreamsGroupMemberAssignment {
  const clone = (tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.map((task) => ({
    subtopologyId: task.subtopologyId,
    partitions: [...task.partitions],
    ...(task.assignmentEpochs === undefined ? {} : {
      assignmentEpochs: task.assignmentEpochs === null ? null : [...task.assignmentEpochs],
    }),
  }));
  return {
    ...assignment,
    activeTasks: clone(assignment.activeTasks),
    standbyTasks: clone(assignment.standbyTasks),
    warmupTasks: clone(assignment.warmupTasks),
    activeTasksPendingRevocation: clone(assignment.activeTasksPendingRevocation),
    standbyTasksPendingRevocation: clone(assignment.standbyTasksPendingRevocation),
    warmupTasksPendingRevocation: clone(assignment.warmupTasksPendingRevocation),
  };
}

function resetStreamsStaticMemberAssignment(
  assignment: StreamsGroupMemberAssignment,
): StreamsGroupMemberAssignment {
  return {
    ...cloneStreamsCurrentAssignment(assignment),
    memberEpoch: 0,
    previousMemberEpoch: 0,
    state: 1,
    activeTasks: resetStreamsAssignmentEpochs(assignment.activeTasks),
    activeTasksPendingRevocation: [],
    standbyTasksPendingRevocation: [],
    warmupTasksPendingRevocation: [],
  };
}

function* targetAssignmentRecordWrites(
  groupId: string,
  assignments: ReadonlyMap<string, StreamsGroupTargetAssignmentData>,
): IterableIterator<StreamsGroupRecordWrite> {
  for (const [memberId, assignment] of assignments) {
    yield {
      key: { type: 'streams-group-target-assignment', groupId, memberId },
      value: { type: 'streams-group-target-assignment', ...assignment },
    };
  }
}

function streamsGroupMetadataWrite(group: StreamsGroupState): StreamsGroupRecordWrite {
  return {
    key: { type: 'streams-group-metadata', groupId: group.groupId },
    value: {
      type: 'streams-group-metadata',
      groupEpoch: group.groupEpoch,
      metadataHash: group.metadataHash,
      validatedTopologyEpoch: group.validatedTopologyEpoch,
      lastAssignmentConfigs: group.lastAssignmentConfigs,
      storedDescriptionTopologyEpoch: group.storedDescriptionTopologyEpoch,
      failedDescriptionTopologyEpoch: group.failedDescriptionTopologyEpoch,
    },
  };
}

function resetStreamsAssignmentEpochs(
  tasks: readonly KafkaStreamsGroupRecordTaskIds[],
): KafkaStreamsGroupRecordTaskIds[] {
  return tasks.map((task) => ({
    subtopologyId: task.subtopologyId,
    partitions: [...task.partitions],
    assignmentEpochs: task.partitions.map(() => 0),
  }));
}

function streamsHeartbeatError(
  errorCode: number,
  memberId = '',
  memberEpoch = 0,
): KafkaStreamsGroupHeartbeatResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    errorMessage: null,
    memberId,
    memberEpoch,
    heartbeatIntervalMs: 0,
    acceptableRecoveryLagLegacy: 10,
    taskOffsetIntervalMs: 0,
    acceptableRecoveryLag: 10n,
    status: [],
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    topologyDescriptionRequired: false,
    endpointInformationEpoch: 0,
    partitionsByUserEndpoint: null,
  };
}

function streamsHeartbeatSuccess(
  memberId: string,
  assignment: StreamsGroupMemberAssignment | null,
  heartbeatIntervalMs: number,
  apiVersion: number,
  includeAssignment: boolean,
  memberEpochOverride?: number,
): KafkaStreamsGroupHeartbeatResponse {
  const toTasks = (tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.map(({ subtopologyId, partitions }) => ({
    subtopologyId,
    partitions: [...partitions],
  }));
  return {
    throttleTimeMs: 0,
    errorCode: 0,
    errorMessage: null,
    memberId,
    memberEpoch: memberEpochOverride ?? assignment?.memberEpoch ?? -1,
    heartbeatIntervalMs,
    ...(apiVersion === 0 ? { acceptableRecoveryLagLegacy: 10 } : { acceptableRecoveryLag: 10n }),
    taskOffsetIntervalMs: heartbeatIntervalMs > 0 ? 1_000 : 0,
    status: [],
    activeTasks: includeAssignment && assignment ? toTasks(assignment.activeTasks) : null,
    standbyTasks: includeAssignment && assignment ? toTasks(assignment.standbyTasks) : null,
    warmupTasks: includeAssignment && assignment ? toTasks(assignment.warmupTasks) : null,
    ...(apiVersion >= 1 ? { topologyDescriptionRequired: false } : {}),
    endpointInformationEpoch: 0,
    partitionsByUserEndpoint: null,
  };
}

function validateStreamsGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaStreamsGroupHeartbeatRequest,
): number {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1) {
    return unsupportedVersion;
  }
  if (!request.groupId || !request.memberId) {
    return invalidGroupId;
  }
  if (request.memberEpoch < -2 || request.endpointInformationEpoch < -1 ||
    request.instanceId === '' || request.rackId === '' || request.rebalanceTimeoutMs < -1) {
    return invalidRequest;
  }
  if (request.memberEpoch === -2 && request.instanceId === null) {
    return invalidRequest;
  }
  if (request.memberEpoch === 0 && (!request.topology || request.rebalanceTimeoutMs <= 0 ||
    (request.activeTasks?.length ?? 0) > 0 || (request.standbyTasks?.length ?? 0) > 0 ||
    (request.warmupTasks?.length ?? 0) > 0)) {
    return invalidRequest;
  }
  const ownedTasks = [request.activeTasks, request.standbyTasks, request.warmupTasks];
  if (ownedTasks.some((tasks) => tasks !== null) && ownedTasks.some((tasks) => tasks === null)) {
    return invalidRequest;
  }
  if (request.taskOffsets?.some(({ subtopologyId, partition }) => !subtopologyId || partition < 0) ||
    request.taskEndOffsets?.some(({ subtopologyId, partition }) => !subtopologyId || partition < 0)) {
    return invalidRequest;
  }
  return 0;
}

function validateStreamsGroupTopology(topology: KafkaStreamsGroupTopology): number {
  if (!Number.isInteger(topology.epoch) || topology.epoch < 0 ||
    topology.subtopologies.length === 0 ||
    new Set(topology.subtopologies.map(({ subtopologyId }) => subtopologyId)).size !== topology.subtopologies.length ||
    topology.subtopologies.some((subtopology) => !subtopology.subtopologyId ||
      subtopology.sourceTopics.some((topic) => !topic) || subtopology.sourceTopicRegex.some((pattern) =>
        !pattern || !compileConsumerGroupRegex(pattern)) ||
      subtopology.repartitionSinkTopics.some((topic) => !topic) ||
      [...subtopology.stateChangelogTopics, ...subtopology.repartitionSourceTopics].some((topic) =>
        !topic.name || !Number.isInteger(topic.partitions) || topic.partitions < 0 ||
        topic.replicationFactor < 0 || topic.topicConfigs.some(({ key }) => !key)))) {
    return invalidRequest;
  }
  return 0;
}

function computeStreamsGroupTargetAssignments(
  group: StreamsGroupState,
  logManager: KafkaLogManager,
): {
  readonly assignments: Map<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>;
  readonly validatedTopologyEpoch: number;
  readonly metadataHash: bigint;
} {
  const members = [...group.members.values()]
    .filter((member) => member.metadata !== null)
    .map((member) => member.metadata?.memberId ?? '')
    .filter(Boolean)
    .sort(compareKafkaStrings);
  const tasksByMember = new Map(members.map((memberId) => [memberId, new Map<string, number[]>()]));
  const topology = group.topology;
  let ready = topology !== null;
  let hash = 0xcbf29ce484222325n;
  const hashInput = JSON.stringify(topology);
  for (let index = 0; index < (hashInput?.length ?? 0); index += 1) {
    hash ^= BigInt(hashInput?.charCodeAt(index) ?? 0);
    hash = BigInt.asUintN(64, hash * 0x100000001b3n);
  }
  if (topology) {
    const topicNames = logManager.listTopics().map(({ name }) => name);
    const internalTopics = topology.subtopologies.flatMap((subtopology) => [
      ...subtopology.stateChangelogTopics,
      ...subtopology.repartitionSourceTopics,
    ]);
    for (const topic of internalTopics) {
      const count = logManager.getTopicPartitionMetadata(topic.name).length;
      if (count === 0) {
        ready = false;
      }
      hash ^= BigInt(count);
      hash = BigInt.asUintN(64, hash * 0x100000001b3n);
    }
    if (ready && members.length > 0) {
      for (const subtopology of topology.subtopologies) {
        const sourceNames = new Set(subtopology.sourceTopics);
        for (const pattern of subtopology.sourceTopicRegex) {
          const regex = compileConsumerGroupRegex(pattern);
          if (!regex) {
            ready = false;
            break;
          }
          for (const topicName of topicNames) {
            if (regex.matches(topicName)) {
              sourceNames.add(topicName);
            }
          }
        }
        for (const topic of subtopology.repartitionSourceTopics) {
          sourceNames.add(topic.name);
        }
        let taskCount = 0;
        for (const topicName of sourceNames) {
          const count = logManager.getTopicPartitionMetadata(topicName).length;
          if (count === 0) {
            ready = false;
          }
          taskCount = Math.max(taskCount, count);
          hash ^= BigInt(count);
          hash = BigInt.asUintN(64, hash * 0x100000001b3n);
        }
        if (!ready) {
          break;
        }
        for (let partition = 0; partition < taskCount; partition += 1) {
          const memberId = members[partition % members.length];
          if (!memberId) {
            continue;
          }
          const tasks = tasksByMember.get(memberId);
          if (!tasks) {
            continue;
          }
          const partitions = tasks.get(subtopology.subtopologyId) ?? [];
          partitions.push(partition);
          tasks.set(subtopology.subtopologyId, partitions);
        }
      }
    }
  }
  if (!ready) {
    for (const tasks of tasksByMember.values()) {
      tasks.clear();
    }
  }
  const assignments = new Map<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>();
  for (const [memberId, tasks] of tasksByMember) {
    assignments.set(memberId, {
      activeTasks: [...tasks].sort(([left], [right]) => compareKafkaStrings(left, right))
        .map(([subtopologyId, partitions]) => ({ subtopologyId, partitions })),
      standbyTasks: [],
      warmupTasks: [],
    });
  }
  return {
    assignments,
    validatedTopologyEpoch: ready && topology ? topology.epoch : -1,
    metadataHash: BigInt.asIntN(64, hash),
  };
}

function newConsumerGroupMemberState(groupId: string, memberId: string): ConsumerGroupMemberState {
  return {
    metadata: {
      type: 'member-metadata',
      groupId,
      memberId,
      instanceId: null,
      rackId: null,
      clientId: '',
      clientHost: '',
      subscribedTopicNames: [],
      subscribedTopicRegex: null,
      rebalanceTimeoutMs: -1,
      serverAssignor: null,
      classicMemberMetadata: null,
    },
    currentAssignment: emptyConsumerGroupCurrentAssignment(),
    heartbeatTimer: undefined,
    lastHeartbeatAt: 0,
  };
}

function emptyConsumerGroupCurrentAssignment(): ConsumerGroupCurrentAssignment {
  return {
    type: 'current-assignment',
    memberEpoch: 0,
    previousMemberEpoch: -1,
    state: 0,
    assignedPartitions: [],
    partitionsPendingRevocation: [],
  };
}

function consumerHeartbeatError(
  errorCode: number,
  errorMessage: string | null = null,
): KafkaConsumerGroupHeartbeatResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    errorMessage,
    memberId: null,
    memberEpoch: 0,
    heartbeatIntervalMs: 0,
    assignment: null,
  };
}

function consumerHeartbeatSuccess(
  member: ConsumerGroupMemberState | undefined,
  assignment: KafkaConsumerGroupAssignment | null,
  heartbeatIntervalMs: number,
  memberEpoch?: number,
): KafkaConsumerGroupHeartbeatResponse {
  return {
    throttleTimeMs: 0,
    errorCode: 0,
    errorMessage: null,
    memberId: member?.metadata.memberId ?? null,
    memberEpoch: memberEpoch ?? member?.currentAssignment.memberEpoch ?? 0,
    heartbeatIntervalMs,
    assignment,
  };
}

function validateConsumerGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaConsumerGroupHeartbeatRequest,
): number {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1 ||
    request.groupId.length === 0 || request.memberId.length === 0 && apiVersion >= 1 ||
    request.memberEpoch < -2 || request.instanceId === '' || request.rackId === '' ||
    request.rebalanceTimeoutMs < -1 || request.subscribedTopicNames?.some((topic) => topic.length === 0) ||
    apiVersion === 0 && request.subscribedTopicRegex !== null) {
    return invalidRequest;
  }
  if (request.memberEpoch === 0) {
    if (request.rebalanceTimeoutMs < 0 ||
      request.subscribedTopicNames === null && request.subscribedTopicRegex === null ||
      request.topicPartitions !== null && request.topicPartitions.length > 0) {
      return invalidRequest;
    }
    if (request.subscribedTopicRegex !== null &&
      compileConsumerGroupRegex(request.subscribedTopicRegex) === null) {
      return invalidRegularExpression;
    }
  }
  if (request.memberEpoch === -2 && request.instanceId === null) {
    return invalidRequest;
  }
  if (request.subscribedTopicRegex !== null &&
    compileConsumerGroupRegex(request.subscribedTopicRegex) === null) {
    return invalidRegularExpression;
  }
  return 0;
}

function compileConsumerGroupRegex(pattern: string): RE2JS | null {
  try {
    return RE2JS.compile(pattern);
  } catch (error) {
    if (error instanceof RE2JSSyntaxException || error instanceof RE2JSCompileException) {
      return null;
    }
    throw error;
  }
}

function cloneConsumerGroupState(group: ConsumerGroupState | undefined, groupId: string): ConsumerGroupState {
  const clone = group ? newConsumerGroupState(groupId) : newConsumerGroupState(groupId);
  if (!group) {
    return clone;
  }
  clone.groupEpoch = group.groupEpoch;
  clone.metadataHash = group.metadataHash;
  clone.assignmentEpoch = group.assignmentEpoch;
  clone.assignmentTimestamp = group.assignmentTimestamp;
  for (const [memberId, member] of group.members) {
    clone.members.set(memberId, {
      metadata: {
        ...member.metadata,
        subscribedTopicNames: [...member.metadata.subscribedTopicNames],
        classicMemberMetadata: member.metadata.classicMemberMetadata?.slice() ?? null,
      },
      currentAssignment: {
        ...member.currentAssignment,
        assignedPartitions: cloneConsumerGroupRecordTopicPartitions(member.currentAssignment.assignedPartitions),
        partitionsPendingRevocation: cloneConsumerGroupRecordTopicPartitions(
          member.currentAssignment.partitionsPendingRevocation,
        ),
      },
      heartbeatTimer: undefined,
      lastHeartbeatAt: member.lastHeartbeatAt,
    });
  }
  for (const [memberId, assignment] of group.targetAssignments) {
    clone.targetAssignments.set(memberId, assignment.map((topic) => ({
      topicId: topic.topicId,
      partitions: [...topic.partitions],
    })));
  }
  return clone;
}

function cloneConsumerGroupMemberState(
  member: ConsumerGroupMemberState,
  groupId: string,
  memberId: string,
): ConsumerGroupMemberState {
  return {
    metadata: {
      ...member.metadata,
      groupId,
      memberId,
      subscribedTopicNames: [...member.metadata.subscribedTopicNames],
      classicMemberMetadata: member.metadata.classicMemberMetadata?.slice() ?? null,
    },
    currentAssignment: {
      ...member.currentAssignment,
      assignedPartitions: cloneConsumerGroupRecordTopicPartitions(member.currentAssignment.assignedPartitions),
      partitionsPendingRevocation: cloneConsumerGroupRecordTopicPartitions(
        member.currentAssignment.partitionsPendingRevocation,
      ),
    },
    heartbeatTimer: undefined,
    lastHeartbeatAt: member.lastHeartbeatAt,
  };
}

function cloneConsumerGroupRecordTopicPartitions(
  topics: readonly KafkaConsumerGroupRecordTopicPartitions[],
): KafkaConsumerGroupRecordTopicPartitions[] {
  return topics.map((topic) => ({
    topicId: topic.topicId,
    partitions: [...topic.partitions],
    ...(topic.assignmentEpochs === undefined ? {} : {
      assignmentEpochs: topic.assignmentEpochs === null ? null : [...topic.assignmentEpochs],
    }),
  }));
}

function selectConsumerGroupAssignor(
  group: ConsumerGroupState,
  requested: string | null,
  supported: readonly ('uniform' | 'range')[],
): 'uniform' | 'range' | null {
  const current = [...group.members.values()]
    .map((member) => member.metadata.serverAssignor)
    .find((assignor): assignor is string => assignor !== null);
  const selected = requested ?? current ?? supported[0];
  if (selected !== 'uniform' && selected !== 'range' || !supported.includes(selected)) {
    return null;
  }
  if ([...group.members.values()].some((member) =>
    member.metadata.serverAssignor !== null && member.metadata.serverAssignor !== selected)) {
    return null;
  }
  return selected;
}

function updateConsumerGroupMemberMetadata(
  previous: KafkaConsumerGroupMemberMetadataRecord,
  request: KafkaConsumerGroupHeartbeatRequest,
  apiVersion: number,
  clientId: string,
  clientHost: string,
): KafkaConsumerGroupMemberMetadataRecord {
  return {
    ...previous,
    instanceId: request.instanceId ?? previous.instanceId,
    rackId: request.rackId ?? previous.rackId,
    clientId,
    clientHost,
    subscribedTopicNames: request.subscribedTopicNames ?? previous.subscribedTopicNames,
    subscribedTopicRegex: apiVersion >= 1 && request.subscribedTopicRegex !== null
      ? request.subscribedTopicRegex.length === 0 ? null : request.subscribedTopicRegex
      : previous.subscribedTopicRegex,
    rebalanceTimeoutMs: request.rebalanceTimeoutMs >= 0
      ? request.rebalanceTimeoutMs
      : previous.rebalanceTimeoutMs,
    serverAssignor: request.serverAssignor ?? previous.serverAssignor,
  };
}

function consumerGroupMemberMetadataEqual(
  left: KafkaConsumerGroupMemberMetadataRecord,
  right: KafkaConsumerGroupMemberMetadataRecord,
): boolean {
  return left.groupId === right.groupId && left.memberId === right.memberId &&
    left.instanceId === right.instanceId && left.rackId === right.rackId &&
    left.clientId === right.clientId && left.clientHost === right.clientHost &&
    sameStrings(left.subscribedTopicNames, right.subscribedTopicNames) &&
    left.subscribedTopicRegex === right.subscribedTopicRegex &&
    left.rebalanceTimeoutMs === right.rebalanceTimeoutMs && left.serverAssignor === right.serverAssignor &&
    sameBytes(left.classicMemberMetadata, right.classicMemberMetadata);
}

function sameStrings(left: readonly string[], right: readonly string[]): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const sortedLeft = [...left].sort();
  const sortedRight = [...right].sort();
  return sortedLeft.every((value, index) => value === sortedRight[index]);
}

function sameBytes(left: Uint8Array | null, right: Uint8Array | null): boolean {
  if (left === null || right === null) {
    return left === right;
  }
  return left.length === right.length && left.every((byte, index) => byte === right[index]);
}

interface ConsumerGroupAssignorTopic {
  readonly topicId: string;
  readonly name: string;
  readonly partitionCount: number;
  readonly subscribers: number[];
}

type ConsumerGroupMutableAssignment = Map<string, Map<string, Set<number>>>;

interface UnassignedConsumerGroupPartition {
  readonly topicId: string;
  readonly partition: number;
}

function computeConsumerGroupTargetAssignments(
  group: ConsumerGroupState,
  logManager: KafkaLogManager,
  assignor: 'uniform' | 'range',
): Map<string, readonly KafkaConsumerGroupTopicPartitions[]> | null {
  const members = [...group.members.values()].sort((left, right) =>
    compareKafkaStrings(left.metadata.memberId, right.metadata.memberId));
  const memberTopicIds = new Map<string, Set<string>>();
  const topicsById = new Map<string, ConsumerGroupAssignorTopic>();
  const availableTopics = logManager.listTopics();
  for (let memberIndex = 0; memberIndex < members.length; memberIndex += 1) {
    const member = members[memberIndex];
    if (!member) {
      continue;
    }
    const topicNames = new Set(member.metadata.subscribedTopicNames);
    if (member.metadata.subscribedTopicRegex !== null) {
      const expression = compileConsumerGroupRegex(member.metadata.subscribedTopicRegex);
      if (expression === null) {
        return null;
      }
      for (const { name } of availableTopics) {
        if (expression.matches(name)) {
          topicNames.add(name);
        }
      }
    }

    const subscribedIds = new Set<string>();
    for (const name of topicNames) {
      const topicId = logManager.getTopicId(name);
      if (!topicId || subscribedIds.has(topicId)) {
        continue;
      }
      subscribedIds.add(topicId);
      let topic = topicsById.get(topicId);
      if (!topic) {
        topic = {
          topicId,
          name,
          partitionCount: logManager.getTopicPartitionMetadata(name).length,
          subscribers: [],
        };
        topicsById.set(topicId, topic);
      }
      topic.subscribers.push(memberIndex);
    }
    memberTopicIds.set(member.metadata.memberId, subscribedIds);
  }

  const topics = [...topicsById.values()]
    .sort((left, right) => compareKafkaUuids(left.topicId, right.topicId));
  const assignments = createEmptyConsumerGroupAssignments(members);
  if (members.length === 0) {
    return formatConsumerGroupAssignments(assignments);
  }

  if (assignor === 'range') {
    for (const topic of topics) {
      const eligible = topic.subscribers
        .map((memberIndex) => members[memberIndex])
        .filter((member): member is ConsumerGroupMemberState => member !== undefined)
        .sort(compareConsumerGroupRangeMembers);
      if (eligible.length === 0) {
        continue;
      }
      const baseCount = Math.floor(topic.partitionCount / eligible.length);
      let extra = topic.partitionCount % eligible.length;
      let start = 0;
      for (const member of eligible) {
        const count = baseCount + (extra > 0 ? 1 : 0);
        if (extra > 0) {
          extra -= 1;
        }
        for (let partition = start; partition < start + count; partition += 1) {
          addConsumerGroupAssignmentPartition(assignments, member.metadata.memberId, topic.topicId, partition);
        }
        start += count;
      }
    }
    return formatConsumerGroupAssignments(assignments);
  }

  const partitionOwners = new Map<string, Int32Array>();
  for (const topic of topics) {
    const owners = new Int32Array(topic.partitionCount);
    owners.fill(-1);
    partitionOwners.set(topic.topicId, owners);
  }
  for (let memberIndex = 0; memberIndex < members.length; memberIndex += 1) {
    const member = members[memberIndex];
    if (!member) {
      continue;
    }
    const subscriptions = memberTopicIds.get(member.metadata.memberId);
    for (const previousTopic of group.targetAssignments.get(member.metadata.memberId) ?? []) {
      const topic = topicsById.get(previousTopic.topicId);
      const owners = partitionOwners.get(previousTopic.topicId);
      if (!topic || !owners || !subscriptions?.has(previousTopic.topicId)) {
        continue;
      }
      for (const partition of previousTopic.partitions) {
        if (!Number.isInteger(partition) || partition < 0 || partition >= topic.partitionCount ||
          owners[partition] !== -1) {
          continue;
        }
        owners[partition] = memberIndex;
        addConsumerGroupAssignmentPartition(
          assignments,
          member.metadata.memberId,
          previousTopic.topicId,
          partition,
        );
      }
    }
  }

  if (hasHomogeneousConsumerGroupSubscriptions(members, memberTopicIds)) {
    assignHomogeneousConsumerGroupTargets(members, topics, assignments, partitionOwners);
  } else {
    assignHeterogeneousConsumerGroupTargets(members, topics, assignments, partitionOwners);
  }
  return formatConsumerGroupAssignments(assignments);
}

function createEmptyConsumerGroupAssignments(
  members: readonly ConsumerGroupMemberState[],
): ConsumerGroupMutableAssignment {
  return new Map(members.map((member) => [member.metadata.memberId, new Map<string, Set<number>>()]));
}

function addConsumerGroupAssignmentPartition(
  assignments: ConsumerGroupMutableAssignment,
  memberId: string,
  topicId: string,
  partition: number,
): void {
  const assignment = assignments.get(memberId);
  if (!assignment) {
    return;
  }
  const partitions = assignment.get(topicId) ?? new Set<number>();
  partitions.add(partition);
  assignment.set(topicId, partitions);
}

function removeConsumerGroupAssignmentPartition(
  assignments: ConsumerGroupMutableAssignment,
  memberId: string,
  topicId: string,
  partition: number,
): void {
  const assignment = assignments.get(memberId);
  const partitions = assignment?.get(topicId);
  if (!assignment || !partitions) {
    return;
  }
  partitions.delete(partition);
  if (partitions.size === 0) {
    assignment.delete(topicId);
  }
}

function formatConsumerGroupAssignments(
  assignments: ConsumerGroupMutableAssignment,
): Map<string, readonly KafkaConsumerGroupTopicPartitions[]> {
  return new Map([...assignments].map(([memberId, memberTopics]) => [
    memberId,
    [...memberTopics]
      .filter(([, partitions]) => partitions.size > 0)
      .sort(([leftId], [rightId]) => compareKafkaUuids(leftId, rightId))
      .map(([topicId, partitions]) => ({
        topicId,
        partitions: [...partitions].sort((left, right) => left - right),
      })),
  ]));
}

function hasHomogeneousConsumerGroupSubscriptions(
  members: readonly ConsumerGroupMemberState[],
  memberTopicIds: ReadonlyMap<string, ReadonlySet<string>>,
): boolean {
  const firstMember = members[0];
  if (!firstMember) {
    return true;
  }
  const expected = memberTopicIds.get(firstMember.metadata.memberId) ?? new Set<string>();
  return members.every((member) => {
    const actual = memberTopicIds.get(member.metadata.memberId) ?? new Set<string>();
    return actual.size === expected.size && [...expected].every((topicId) => actual.has(topicId));
  });
}

function assignHomogeneousConsumerGroupTargets(
  members: readonly ConsumerGroupMemberState[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
): void {
  const topicsById = new Map(topics.map((topic) => [topic.topicId, topic]));
  const unassignedPartitions: UnassignedConsumerGroupPartition[] = [];
  let totalPartitionCount = 0;
  for (const topic of topics) {
    const owners = partitionOwners.get(topic.topicId);
    if (!owners) {
      continue;
    }
    totalPartitionCount += topic.partitionCount;
    for (let partition = 0; partition < topic.partitionCount; partition += 1) {
      if (owners[partition] === -1) {
        unassignedPartitions.push({ topicId: topic.topicId, partition });
      }
    }
  }
  const minimumQuota = Math.floor(totalPartitionCount / members.length);
  let membersWithExtraQuota = totalPartitionCount % members.length;
  const unfilledMembers: Array<{ readonly memberIndex: number; readonly remainingQuota: number }> = [];

  for (let memberIndex = 0; memberIndex < members.length; memberIndex += 1) {
    const member = members[memberIndex];
    if (!member) {
      continue;
    }
    const memberId = member.metadata.memberId;
    const memberAssignment = assignments.get(memberId);
    if (!memberAssignment) {
      continue;
    }
    let quota = minimumQuota;
    let quotaHasExtraPartition = false;
    if (membersWithExtraQuota > 0) {
      quota += 1;
      quotaHasExtraPartition = true;
    }

    const oldTopics = [...memberAssignment]
      .sort(([leftId], [rightId]) => compareKafkaUuids(leftId, rightId));
    for (const [topicId, existingPartitions] of oldTopics) {
      const topic = topicsById.get(topicId);
      if (!topic) {
        memberAssignment.delete(topicId);
        continue;
      }
      const partitions = [...existingPartitions].sort((left, right) => left - right);
      if (partitions.length <= quota) {
        quota -= partitions.length;
        continue;
      }
      const retainedPartitions = new Set<number>();
      const owners = partitionOwners.get(topicId);
      for (const partition of partitions) {
        if (quota > 0) {
          quota -= 1;
          retainedPartitions.add(partition);
        } else {
          if (owners) {
            owners[partition] = -1;
          }
          unassignedPartitions.push({ topicId, partition });
        }
      }
      if (retainedPartitions.size === 0) {
        memberAssignment.delete(topicId);
      } else {
        memberAssignment.set(topicId, retainedPartitions);
      }
    }

    if (quota > 0 && quotaHasExtraPartition &&
      members.length - memberIndex > membersWithExtraQuota) {
      quota -= 1;
      quotaHasExtraPartition = false;
    }
    if (quota > 0) {
      unfilledMembers.push({ memberIndex, remainingQuota: quota });
    }
    if (quotaHasExtraPartition) {
      membersWithExtraQuota -= 1;
    }
  }

  let unassignedIndex = 0;
  for (const unfilledMember of unfilledMembers) {
    const member = members[unfilledMember.memberIndex];
    if (!member) {
      continue;
    }
    const memberAssignment = assignments.get(member.metadata.memberId);
    if (!memberAssignment) {
      continue;
    }
    for (let count = 0; count < unfilledMember.remainingQuota &&
      unassignedIndex < unassignedPartitions.length; count += 1) {
      const partition = unassignedPartitions[unassignedIndex];
      unassignedIndex += 1;
      if (!partition) {
        continue;
      }
      addConsumerGroupAssignmentPartition(
        assignments,
        member.metadata.memberId,
        partition.topicId,
        partition.partition,
      );
      const owners = partitionOwners.get(partition.topicId);
      if (owners) {
        owners[partition.partition] = unfilledMember.memberIndex;
      }
    }
  }
  if (unassignedIndex < unassignedPartitions.length) {
    throw new KafkaProtocolError('Kafka uniform assignor could not place every subscribed partition');
  }
}

function assignHeterogeneousConsumerGroupTargets(
  members: readonly ConsumerGroupMemberState[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
): void {
  const memberAssignmentSizes = members.map((member) =>
    [...(assignments.get(member.metadata.memberId)?.values() ?? [])]
      .reduce((total, partitions) => total + partitions.size, 0));
  const balancer = new ConsumerGroupAssignmentBalancer(memberAssignmentSizes);

  for (const topic of [...topics].sort(compareUniformConsumerGroupTopics)) {
    const owners = partitionOwners.get(topic.topicId);
    if (!owners) {
      continue;
    }
    const unassigned: number[] = [];
    for (let partition = 0; partition < topic.partitionCount; partition += 1) {
      if (owners[partition] === -1) {
        unassigned.push(partition);
      }
    }
    if (unassigned.length === 0) {
      continue;
    }
    balancer.initialize(topic.subscribers);
    for (const partition of unassigned) {
      const memberIndex = balancer.nextLeastLoadedMember();
      assignUniformConsumerGroupPartition(
        members,
        assignments,
        partitionOwners,
        memberAssignmentSizes,
        topic.topicId,
        partition,
        memberIndex,
      );
    }
  }

  const reassignableTopics = [...topics]
    .filter((topic) => topic.subscribers.length >= 2)
    .sort(compareUniformConsumerGroupTopics);
  if (reassignableTopics.length === 0) {
    return;
  }
  let lastRebalanceTopicIndex = -1;
  for (let iteration = 0; iteration < 16; iteration += 1) {
    for (let topicIndex = 0; topicIndex < reassignableTopics.length; topicIndex += 1) {
      if (topicIndex === lastRebalanceTopicIndex) {
        return;
      }
      const topic = reassignableTopics[topicIndex];
      if (!topic) {
        continue;
      }
      const reassigned = rebalanceUniformConsumerGroupTopic(
        topic,
        members,
        assignments,
        partitionOwners,
        memberAssignmentSizes,
        balancer,
      );
      if (reassigned > 0 || lastRebalanceTopicIndex === -1) {
        lastRebalanceTopicIndex = topicIndex;
      }
    }
  }
}

function compareUniformConsumerGroupTopics(
  left: ConsumerGroupAssignorTopic,
  right: ConsumerGroupAssignorTopic,
): number {
  const leftSubscriberCount = left.subscribers.length;
  const rightSubscriberCount = right.subscribers.length;
  const order = right.partitionCount / rightSubscriberCount - left.partitionCount / leftSubscriberCount;
  return order || leftSubscriberCount - rightSubscriberCount || compareKafkaUuids(left.topicId, right.topicId);
}

function assignUniformConsumerGroupPartition(
  members: readonly ConsumerGroupMemberState[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
  topicId: string,
  partition: number,
  memberIndex: number,
): void {
  const owners = partitionOwners.get(topicId);
  if (!owners) {
    return;
  }
  const previousOwner = owners[partition];
  if (previousOwner === memberIndex) {
    return;
  }
  if (previousOwner !== undefined && previousOwner >= 0) {
    const previousMember = members[previousOwner];
    if (previousMember) {
      removeConsumerGroupAssignmentPartition(assignments, previousMember.metadata.memberId, topicId, partition);
      memberAssignmentSizes[previousOwner] = (memberAssignmentSizes[previousOwner] ?? 0) - 1;
    }
  }
  const member = members[memberIndex];
  if (!member) {
    return;
  }
  addConsumerGroupAssignmentPartition(assignments, member.metadata.memberId, topicId, partition);
  owners[partition] = memberIndex;
  memberAssignmentSizes[memberIndex] = (memberAssignmentSizes[memberIndex] ?? 0) + 1;
}

function rebalanceUniformConsumerGroupTopic(
  topic: ConsumerGroupAssignorTopic,
  members: readonly ConsumerGroupMemberState[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
  balancer: ConsumerGroupAssignmentBalancer,
): number {
  const imbalance = balancer.initialize(topic.subscribers);
  if (imbalance <= 1) {
    return 0;
  }
  const owners = partitionOwners.get(topic.topicId);
  if (!owners) {
    return 0;
  }
  const partitionsByOwner = new Map<number, number[]>();
  for (let partition = 0; partition < topic.partitionCount; partition += 1) {
    const owner = owners[partition];
    if (owner === undefined || owner < 0) {
      continue;
    }
    const partitions = partitionsByOwner.get(owner) ?? [];
    partitions.push(partition);
    partitionsByOwner.set(owner, partitions);
  }

  let reassignedPartitionCount = 0;
  while (!balancer.isBalanced()) {
    let mostLoadedMemberIndex: number;
    while (true) {
      mostLoadedMemberIndex = balancer.nextMostLoadedMember();
      if (mostLoadedMemberIndex === -1) {
        break;
      }
      if ((partitionsByOwner.get(mostLoadedMemberIndex)?.length ?? 0) === 0) {
        balancer.excludeMostLoadedMember();
        continue;
      }
      break;
    }
    if (mostLoadedMemberIndex === -1) {
      break;
    }
    const ownedPartitions = partitionsByOwner.get(mostLoadedMemberIndex);
    const partition = ownedPartitions?.pop();
    if (partition === undefined) {
      break;
    }
    const leastLoadedMemberIndex = balancer.nextLeastLoadedMember();
    if (balancer.isBalanced()) {
      break;
    }
    assignUniformConsumerGroupPartition(
      members,
      assignments,
      partitionOwners,
      memberAssignmentSizes,
      topic.topicId,
      partition,
      leastLoadedMemberIndex,
    );
    reassignedPartitionCount += 1;
  }
  return reassignedPartitionCount;
}

class ConsumerGroupAssignmentBalancer {
  private sortedMembers: number[] = [];
  private leastLoadedRangeEnd = 0;
  private leastLoadedRangePartitionCount = -1;
  private nextLeastLoaded = 0;
  private mostLoadedRangeStart = 0;
  private mostLoadedRangeEnd = 0;
  private mostLoadedRangePartitionCount = 1;
  private nextMostLoaded = -1;

  constructor(private readonly memberAssignmentSizes: readonly number[]) {}

  initialize(members: readonly number[]): number {
    if (members.length === 0) {
      throw new KafkaProtocolError('Kafka uniform assignor has a topic without subscribers');
    }
    this.sortedMembers = [...members].sort((left, right) =>
      (this.memberAssignmentSizes[left] ?? 0) - (this.memberAssignmentSizes[right] ?? 0) || left - right);
    this.leastLoadedRangeEnd = 0;
    this.leastLoadedRangePartitionCount = (this.memberAssignmentSizes[this.sortedMembers[0] ?? 0] ?? 0) - 1;
    this.nextLeastLoaded = 0;
    this.mostLoadedRangeStart = this.sortedMembers.length;
    this.mostLoadedRangeEnd = this.sortedMembers.length;
    this.mostLoadedRangePartitionCount =
      (this.memberAssignmentSizes[this.sortedMembers[this.sortedMembers.length - 1] ?? 0] ?? 0) + 1;
    this.nextMostLoaded = this.sortedMembers.length - 1;
    return (this.memberAssignmentSizes[this.sortedMembers[this.sortedMembers.length - 1] ?? 0] ?? 0) -
      (this.memberAssignmentSizes[this.sortedMembers[0] ?? 0] ?? 0);
  }

  nextLeastLoadedMember(): number {
    if (this.nextLeastLoaded >= this.leastLoadedRangeEnd) {
      this.leastLoadedRangePartitionCount += 1;
      while (this.leastLoadedRangeEnd < this.sortedMembers.length &&
        this.memberAssignmentSizes[this.sortedMembers[this.leastLoadedRangeEnd] ?? 0] ===
          this.leastLoadedRangePartitionCount) {
        this.leastLoadedRangeEnd += 1;
      }
      this.nextLeastLoaded = 0;
    }
    const memberIndex = this.sortedMembers[this.nextLeastLoaded];
    if (memberIndex === undefined) {
      throw new KafkaProtocolError('Kafka uniform assignor could not select a subscribed member');
    }
    this.nextLeastLoaded += 1;
    return memberIndex;
  }

  nextMostLoadedMember(): number {
    if (this.nextMostLoaded < this.mostLoadedRangeStart) {
      if (this.mostLoadedRangeEnd <= this.mostLoadedRangeStart && this.mostLoadedRangeStart > 0) {
        this.mostLoadedRangePartitionCount =
          this.memberAssignmentSizes[this.sortedMembers[this.mostLoadedRangeStart - 1] ?? 0] ?? 0;
      } else {
        this.mostLoadedRangePartitionCount -= 1;
      }
      while (this.mostLoadedRangeStart > 0 &&
        this.memberAssignmentSizes[this.sortedMembers[this.mostLoadedRangeStart - 1] ?? 0] ===
          this.mostLoadedRangePartitionCount) {
        this.mostLoadedRangeStart -= 1;
      }
      this.nextMostLoaded = this.mostLoadedRangeEnd - 1;
    }
    if (this.nextMostLoaded < 0) {
      return -1;
    }
    const memberIndex = this.sortedMembers[this.nextMostLoaded];
    this.nextMostLoaded -= 1;
    return memberIndex ?? -1;
  }

  excludeMostLoadedMember(): void {
    const excludedIndex = this.sortedMembers[this.nextMostLoaded + 1];
    const lastIndex = this.sortedMembers[this.mostLoadedRangeEnd - 1];
    if (excludedIndex === undefined || lastIndex === undefined) {
      return;
    }
    this.sortedMembers[this.nextMostLoaded + 1] = lastIndex;
    this.sortedMembers[this.mostLoadedRangeEnd - 1] = excludedIndex;
    this.mostLoadedRangeEnd -= 1;
  }

  isBalanced(): boolean {
    return this.mostLoadedRangePartitionCount - this.leastLoadedRangePartitionCount <= 1;
  }
}

function compareConsumerGroupRangeMembers(
  left: ConsumerGroupMemberState,
  right: ConsumerGroupMemberState,
): number {
  const leftInstanceId = left.metadata.instanceId;
  const rightInstanceId = right.metadata.instanceId;
  if (leftInstanceId !== null && rightInstanceId !== null) {
    return compareKafkaStrings(leftInstanceId, rightInstanceId) ||
      compareKafkaStrings(left.metadata.memberId, right.metadata.memberId);
  }
  if (leftInstanceId !== null) {
    return -1;
  }
  if (rightInstanceId !== null) {
    return 1;
  }
  return compareKafkaStrings(left.metadata.memberId, right.metadata.memberId);
}

function compareKafkaStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function compareKafkaUuids(left: string, right: string): number {
  const leftHex = left.replaceAll('-', '');
  const rightHex = right.replaceAll('-', '');
  const leftMostSignificant = BigInt.asIntN(64, BigInt(`0x${leftHex.slice(0, 16)}`));
  const rightMostSignificant = BigInt.asIntN(64, BigInt(`0x${rightHex.slice(0, 16)}`));
  if (leftMostSignificant !== rightMostSignificant) {
    return leftMostSignificant < rightMostSignificant ? -1 : 1;
  }
  const leftLeastSignificant = BigInt.asIntN(64, BigInt(`0x${leftHex.slice(16)}`));
  const rightLeastSignificant = BigInt.asIntN(64, BigInt(`0x${rightHex.slice(16)}`));
  return leftLeastSignificant < rightLeastSignificant ? -1 :
    leftLeastSignificant > rightLeastSignificant ? 1 : 0;
}

function replaceConsumerGroupTargetAssignments(
  group: ConsumerGroupState,
  assignments: ReadonlyMap<string, readonly KafkaConsumerGroupTopicPartitions[]>,
): void {
  group.targetAssignments.clear();
  for (const [memberId, assignment] of assignments) {
    group.targetAssignments.set(memberId, assignment.map((topic) => ({
      topicId: topic.topicId,
      partitions: [...topic.partitions],
    })));
  }
}

function* consumerGroupTargetAssignmentWrites(
  previous: ConsumerGroupState | undefined,
  next: ConsumerGroupState,
): IterableIterator<ConsumerGroupRecordWrite> {
  const memberIds = new Set<string>();
  for (const memberId of previous?.targetAssignments.keys() ?? []) {
    memberIds.add(memberId);
  }
  for (const memberId of next.targetAssignments.keys()) {
    memberIds.add(memberId);
  }
  for (const memberId of [...memberIds].sort()) {
    const oldAssignment = previous?.targetAssignments.get(memberId);
    const newAssignment = next.targetAssignments.get(memberId);
    if (!newAssignment) {
      yield { key: { type: 'target-assignment', groupId: next.groupId, memberId }, value: null };
    } else if (!oldAssignment || !consumerGroupTopicPartitionsEqual(oldAssignment, newAssignment)) {
      yield {
        key: { type: 'target-assignment', groupId: next.groupId, memberId },
        value: { type: 'target-assignment', partitions: newAssignment },
      };
    }
  }
}

function consumerGroupTargetAssignmentsEqual(
  left: ReadonlyMap<string, readonly KafkaConsumerGroupTopicPartitions[]>,
  right: ReadonlyMap<string, readonly KafkaConsumerGroupTopicPartitions[]>,
): boolean {
  if (left.size !== right.size) {
    return false;
  }
  for (const [memberId, assignment] of left) {
    const other = right.get(memberId);
    if (!other || !consumerGroupTopicPartitionsEqual(assignment, other)) {
      return false;
    }
  }
  return true;
}

function consumerGroupTopicPartitionsEqual(
  left: readonly (KafkaConsumerGroupTopicPartitions | KafkaConsumerGroupRecordTopicPartitions)[],
  right: readonly (KafkaConsumerGroupTopicPartitions | KafkaConsumerGroupRecordTopicPartitions)[],
): boolean {
  const keys = (topics: readonly (KafkaConsumerGroupTopicPartitions | KafkaConsumerGroupRecordTopicPartitions)[]): string[] =>
    topics.flatMap((topic) => topic.partitions.map((partition) => consumerGroupPartitionKey(topic.topicId, partition)))
      .sort();
  const leftKeys = keys(left);
  const rightKeys = keys(right);
  return leftKeys.length === rightKeys.length && leftKeys.every((key, index) => key === rightKeys[index]);
}

function consumerGroupCurrentAssignmentEqual(
  left: ConsumerGroupCurrentAssignment,
  right: ConsumerGroupCurrentAssignment,
): boolean {
  return left.memberEpoch === right.memberEpoch && left.previousMemberEpoch === right.previousMemberEpoch &&
    left.state === right.state && consumerGroupRecordTopicPartitionsEqual(left.assignedPartitions, right.assignedPartitions) &&
    consumerGroupRecordTopicPartitionsEqual(left.partitionsPendingRevocation, right.partitionsPendingRevocation);
}

function consumerGroupRecordTopicPartitionsEqual(
  left: readonly KafkaConsumerGroupRecordTopicPartitions[],
  right: readonly KafkaConsumerGroupRecordTopicPartitions[],
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

function validateConsumerGroupOwnedPartitions(
  requested: readonly KafkaConsumerGroupTopicPartitions[],
  member: ConsumerGroupMemberState,
  group: ConsumerGroupState,
  logManager: KafkaLogManager,
): KafkaConsumerGroupRecordTopicPartitions[] | number {
  const owned = new Set([
    ...flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions)
      .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)),
    ...flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation)
      .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)),
    ...flattenConsumerGroupPartitions(group.targetAssignments.get(member.metadata.memberId) ?? [])
      .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)),
  ]);
  const seen = new Set<string>();
  const entries: Array<{ readonly topicId: string; readonly partition: number; readonly assignmentEpoch: number }> = [];
  for (const topic of requested) {
    const topicName = logManager.getTopicName(topic.topicId);
    if (!topicName) {
      return unknownTopicId;
    }
    const partitions = logManager.getTopicPartitionMetadata(topicName);
    const seenInTopic = new Set<number>();
    for (const partition of topic.partitions) {
      const key = consumerGroupPartitionKey(topic.topicId, partition);
      if (seenInTopic.has(partition)) {
        return invalidRequest;
      }
      seenInTopic.add(partition);
      if (!partitions[partition] || partition < 0) {
        return unknownTopicOrPartition;
      }
      if (!owned.has(key)) {
        return fencedMemberEpoch;
      }
      if (seen.has(key)) {
        return invalidRequest;
      }
      seen.add(key);
      entries.push({ topicId: topic.topicId, partition, assignmentEpoch: member.currentAssignment.memberEpoch });
    }
  }
  return groupConsumerGroupPartitions(entries);
}

function preserveConsumerGroupAssignmentEpochs(
  requested: readonly KafkaConsumerGroupRecordTopicPartitions[],
  previous: readonly KafkaConsumerGroupRecordTopicPartitions[],
  defaultEpoch: number,
): KafkaConsumerGroupRecordTopicPartitions[] {
  const epochs = new Map(flattenConsumerGroupPartitions(previous)
    .map((partition) => [consumerGroupPartitionKey(partition.topicId, partition.partition), partition.assignmentEpoch]));
  return groupConsumerGroupPartitions(flattenConsumerGroupPartitions(requested, defaultEpoch).map((partition) => ({
    ...partition,
    assignmentEpoch: epochs.get(consumerGroupPartitionKey(partition.topicId, partition.partition)) ?? defaultEpoch,
  })));
}

function resetConsumerGroupAssignmentEpochsToZero(
  topics: readonly KafkaConsumerGroupRecordTopicPartitions[],
): KafkaConsumerGroupRecordTopicPartitions[] {
  return groupConsumerGroupPartitions(flattenConsumerGroupPartitions(topics).map((partition) => ({
    ...partition,
    assignmentEpoch: 0,
  })));
}

function isConsumerGroupPartitionSubset(
  candidate: readonly KafkaConsumerGroupRecordTopicPartitions[],
  assignment: readonly KafkaConsumerGroupRecordTopicPartitions[],
): boolean {
  const allowed = new Set(flattenConsumerGroupPartitions(assignment)
    .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
  return flattenConsumerGroupPartitions(candidate)
    .every(({ topicId, partition }) => allowed.has(consumerGroupPartitionKey(topicId, partition)));
}

function reconcileConsumerGroupMember(
  group: ConsumerGroupState,
  memberId: string,
  newlyJoined: boolean,
  forceResponse = false,
): KafkaConsumerGroupAssignment | null {
  const member = group.members.get(memberId);
  if (!member) {
    return null;
  }
  const previousAssignment = member.currentAssignment;
  const target = group.targetAssignments.get(memberId) ?? [];
  const targetKeys = new Set(flattenConsumerGroupPartitions(target)
    .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
  const current = flattenConsumerGroupPartitions(previousAssignment.assignedPartitions);
  const pending = flattenConsumerGroupPartitions(previousAssignment.partitionsPendingRevocation);
  const currentAndPending = uniqueConsumerGroupPartitions([...current, ...pending]);
  const revoked = currentAndPending.filter(({ topicId, partition }) =>
    !targetKeys.has(consumerGroupPartitionKey(topicId, partition)));
  if (revoked.length > 0) {
    const retained = current.filter(({ topicId, partition }) =>
      targetKeys.has(consumerGroupPartitionKey(topicId, partition)));
    member.currentAssignment = {
      ...previousAssignment,
      state: 1,
      assignedPartitions: groupConsumerGroupPartitions(retained),
      partitionsPendingRevocation: groupConsumerGroupPartitions(revoked),
    };
    return { topicPartitions: protocolConsumerGroupPartitions(member.currentAssignment.assignedPartitions) };
  }

  const nextEpoch = group.assignmentEpoch;
  const ownerKeys = new Set<string>();
  for (const [otherMemberId, otherMember] of group.members) {
    if (otherMemberId === memberId) {
      continue;
    }
    for (const partition of flattenConsumerGroupPartitions(otherMember.currentAssignment.assignedPartitions)) {
      ownerKeys.add(consumerGroupPartitionKey(partition.topicId, partition.partition));
    }
    for (const partition of flattenConsumerGroupPartitions(otherMember.currentAssignment.partitionsPendingRevocation)) {
      ownerKeys.add(consumerGroupPartitionKey(partition.topicId, partition.partition));
    }
  }
  const currentByKey = new Map(current.map((partition) => [
    consumerGroupPartitionKey(partition.topicId, partition.partition), partition,
  ]));
  for (const partition of flattenConsumerGroupPartitions(target, nextEpoch)) {
    const key = consumerGroupPartitionKey(partition.topicId, partition.partition);
    if (!currentByKey.has(key) && !ownerKeys.has(key)) {
      currentByKey.set(key, { ...partition, assignmentEpoch: nextEpoch });
    }
  }
  const assigned = groupConsumerGroupPartitions([...currentByKey.values()]);
  const memberEpoch = Math.max(previousAssignment.memberEpoch, nextEpoch);
  const epochChanged = memberEpoch !== previousAssignment.memberEpoch;
  const complete = consumerGroupTopicPartitionsEqual(assigned, target);
  member.currentAssignment = {
    type: 'current-assignment',
    memberEpoch,
    previousMemberEpoch: epochChanged ? previousAssignment.memberEpoch : previousAssignment.previousMemberEpoch,
    state: complete ? 0 : 2,
    assignedPartitions: assigned,
    partitionsPendingRevocation: [],
  };
  const assignmentChanged = !consumerGroupTopicPartitionsEqual(previousAssignment.assignedPartitions, assigned);
  if (newlyJoined || assignmentChanged || !complete || forceResponse) {
    return { topicPartitions: protocolConsumerGroupPartitions(assigned) };
  }
  return null;
}

interface ConsumerGroupPartition {
  readonly topicId: string;
  readonly partition: number;
  readonly assignmentEpoch: number;
}

function flattenConsumerGroupPartitions(
  topics: readonly (KafkaConsumerGroupTopicPartitions | KafkaConsumerGroupRecordTopicPartitions)[],
  defaultEpoch = 0,
): ConsumerGroupPartition[] {
  return topics.flatMap((topic) => topic.partitions.map((partition, index) => ({
    topicId: topic.topicId,
    partition,
    assignmentEpoch: !('assignmentEpochs' in topic) || topic.assignmentEpochs === undefined ||
      topic.assignmentEpochs === null
      ? defaultEpoch
      : topic.assignmentEpochs[index] ?? defaultEpoch,
  })));
}

function uniqueConsumerGroupPartitions(partitions: readonly ConsumerGroupPartition[]): ConsumerGroupPartition[] {
  const unique = new Map<string, ConsumerGroupPartition>();
  for (const partition of partitions) {
    unique.set(consumerGroupPartitionKey(partition.topicId, partition.partition), partition);
  }
  return [...unique.values()];
}

function groupConsumerGroupPartitions(
  partitions: readonly ConsumerGroupPartition[],
): KafkaConsumerGroupRecordTopicPartitions[] {
  const topics = new Map<string, ConsumerGroupPartition[]>();
  for (const partition of uniqueConsumerGroupPartitions(partitions)) {
    const values = topics.get(partition.topicId) ?? [];
    values.push(partition);
    topics.set(partition.topicId, values);
  }
  return [...topics]
    .sort(([leftId], [rightId]) => compareKafkaUuids(leftId, rightId))
    .map(([topicId, values]) => {
      const sorted = values.sort((left, right) => left.partition - right.partition);
      return {
        topicId,
        partitions: sorted.map(({ partition }) => partition),
        assignmentEpochs: sorted.map(({ assignmentEpoch }) => assignmentEpoch),
      };
    });
}

function protocolConsumerGroupPartitions(
  topics: readonly (KafkaConsumerGroupTopicPartitions | KafkaConsumerGroupRecordTopicPartitions)[],
): KafkaConsumerGroupTopicPartitions[] {
  return topics.filter((topic) => topic.partitions.length > 0).map((topic) => ({
    topicId: topic.topicId,
    partitions: [...topic.partitions],
  }));
}

function consumerGroupPartitionKey(topicId: string, partition: number): string {
  return `${topicId}:${partition}`;
}

function offsetKeyIdentity(groupId: string, topic: string, partitionIndex: number): string {
  return JSON.stringify([groupId, topic, partitionIndex]);
}

function shareStateIdentityKey(topicId: string, partitionIndex: number): string {
  return `${topicId}:${partitionIndex}`;
}

function encodeOffsetCommitValueV1(
  offset: bigint,
  metadata: string,
  commitTimestamp: bigint,
  expireTimestamp: bigint,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeInt64(offset)
    .writeString(metadata)
    .writeInt64(commitTimestamp)
    .writeInt64(expireTimestamp)
    .toUint8Array();
}

function encodeOffsetCommitValueV3(
  offset: bigint,
  leaderEpoch: number,
  metadata: string,
  commitTimestamp: bigint,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(3)
    .writeInt64(offset)
    .writeInt32(leaderEpoch)
    .writeString(metadata)
    .writeInt64(commitTimestamp)
    .toUint8Array();
}

function encodeOffsetCommitValueV4(
  offset: bigint,
  leaderEpoch: number,
  metadata: string,
  commitTimestamp: bigint,
  topicId: string,
): Uint8Array {
  const topicIdBytes = Buffer.from(topicId, 'base64url');
  if (topicIdBytes.byteLength !== 16 || topicIdBytes.toString('base64url') !== topicId) {
    throw new KafkaProtocolError('Kafka offset commit topic ID must be a 16-byte base64url UUID');
  }
  return new KafkaEncoder()
    .writeInt16(4)
    .writeInt64(offset)
    .writeInt32(leaderEpoch)
    .writeCompactString(metadata)
    .writeInt64(commitTimestamp)
    .writeTaggedFields(new Map([[0, topicIdBytes]]))
    .toUint8Array();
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
