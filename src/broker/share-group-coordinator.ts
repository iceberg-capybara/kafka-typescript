
import {
  coordinatorNotAvailable,
  fencedMemberEpoch,
  groupIdNotFound,
  groupMaxSizeReached,
  invalidGroupId,
  nonEmptyGroup,
  unknownMemberId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { KafkaProduceError } from '../errors.js';
import { compareKafkaStrings } from './consumer-group-assignor.js';
import {
  cloneShareGroupState,
  cloneShareTopicPartitions,
  computeShareGroupTargetAssignments,
  describeShareGroupAssignment,
  hashShareGroupSubscriptions,
  newShareGroupMemberState,
  newShareGroupState,
  replaceShareGroupTargetAssignments,
  shareGroupMemberMetadataEqual,
  shareGroupTargetAssignmentsEqual,
  shareHeartbeatError,
  shareTopicPartitionsEqual,
} from './share-group-state.js';
import { sameStrings } from './consumer-group-state.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type {
  KafkaShareGroupDescribeResponse,
  KafkaDescribedShareGroup,
  KafkaDescribedShareGroupMember,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
} from '../protocol/share.js';
import type { KafkaShareGroupStateTopicPartitions } from '../protocol/share-group-record.js';
import type {
  KafkaAlterShareGroupOffsetsRequest,
  KafkaAlterShareGroupOffsetsResponse,
  KafkaDeleteShareGroupOffsetsRequest,
  KafkaDeleteShareGroupOffsetsResponse,
} from '../protocol/share-offsets.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { ShareGroupMemberState, ShareGroupRecordWrite, ShareGroupState } from './share-group-state.js';

const zeroKafkaTopicId = Buffer.alloc(16).toString('base64url');

function shareStateIdentityKey(topicId: string, partitionIndex: number): string {
  return `${topicId}:${partitionIndex}`;
}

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

export interface KafkaShareGroupCoordinatorOptions {
  readonly alterShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
  readonly deleteShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateDeletion[],
  ) => Promise<readonly KafkaShareGroupStateDeletionResult[]>;
}

export interface KafkaShareGroupCoordinatorContext {
  readonly shareGroups: Map<string, ShareGroupState>;
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly logManager: KafkaLogManager;
  readonly options: KafkaShareGroupCoordinatorOptions;
  readonly shareGroupHeartbeatIntervalMs: number;
  readonly shareGroupSessionTimeoutMs: number;
  readonly shareGroupMaxSize: number;
  isClosed(): boolean;
  isCoordinatorAvailable(groupId: string): boolean;
  partitionFor(groupId: string): number;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  appendShareGroupRecords(partition: number, writes: readonly ShareGroupRecordWrite[]): Promise<boolean>;
  persistShareGroupStateMetadata(partition: number, groupId: string, group: ShareGroupState): Promise<boolean>;
  initializeShareGroupStatePartitions(groupId: string, partition: number): Promise<number>;
  expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void>;
  runMemberExpiration(
    member: ShareGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void;
}

export class KafkaShareGroupCoordinator {
  constructor(private readonly context: KafkaShareGroupCoordinatorContext) {}

  private get shareGroups(): Map<string, ShareGroupState> { return this.context.shareGroups; }
  private get groups(): ReadonlyMap<string, ConsumerGroup> { return this.context.groups; }
  private get consumerGroups(): ReadonlyMap<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get logManager(): KafkaLogManager { return this.context.logManager; }
  private get options(): KafkaShareGroupCoordinatorOptions { return this.context.options; }
  private get shareGroupHeartbeatIntervalMs(): number { return this.context.shareGroupHeartbeatIntervalMs; }
  private get shareGroupSessionTimeoutMs(): number { return this.context.shareGroupSessionTimeoutMs; }
  private get shareGroupMaxSize(): number { return this.context.shareGroupMaxSize; }
  private get closed(): boolean { return this.context.isClosed(); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private appendShareGroupRecords(partition: number, writes: readonly ShareGroupRecordWrite[]): Promise<boolean> {
    return this.context.appendShareGroupRecords(partition, writes);
  }
  private persistShareGroupStateMetadata(partition: number, groupId: string, group: ShareGroupState): Promise<boolean> {
    return this.context.persistShareGroupStateMetadata(partition, groupId, group);
  }
  private initializeShareGroupStatePartitions(groupId: string, partition: number): Promise<number> {
    return this.context.initializeShareGroupStatePartitions(groupId, partition);
  }
  private runMemberExpiration(
    member: ShareGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void {
    this.context.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs);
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

async updateShareGroupHeartbeat(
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

async leaveShareGroupHeartbeat(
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

touchShareGroupMember(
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
        () => this.context.expireShareGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.shareGroupSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
  }

activateRecoveredShareGroupMembers(): void {
    for (const [groupId, group] of this.shareGroups) {
      for (const [memberId, member] of group.members) {
        this.touchShareGroupMember(groupId, memberId, member);
      }
    }
  }

async expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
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

}
