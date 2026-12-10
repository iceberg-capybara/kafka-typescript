
import {
  coordinatorNotAvailable,
  fencedInstanceId,
  fencedMemberEpoch,
  groupIdNotFound,
  groupMaxSizeReached,
  inconsistentGroupProtocol,
  invalidGroupId,
  invalidRegularExpression,
  invalidRequest,
  unknownMemberId,
  unreleasedInstanceId,
  unsupportedAssignor,
} from '../protocol/error-codes.js';
import { computeConsumerGroupTargetAssignments } from './consumer-group-assignor.js';
import {
  cloneConsumerGroupMemberState,
  cloneConsumerGroupState,
  consumerGroupCurrentAssignmentEqual,
  consumerGroupMemberMetadataEqual,
  consumerGroupPartitionKey,
  consumerGroupRecordTopicPartitionsEqual,
  consumerGroupTargetAssignmentWrites,
  consumerGroupTargetAssignmentsEqual,
  consumerHeartbeatError,
  consumerHeartbeatSuccess,
  emptyConsumerGroupCurrentAssignment,
  flattenConsumerGroupPartitions,
  isConsumerGroupPartitionSubset,
  newConsumerGroupMemberState,
  preserveConsumerGroupAssignmentEpochs,
  reconcileConsumerGroupMember,
  resetConsumerGroupAssignmentEpochsToZero,
  replaceConsumerGroupTargetAssignments,
  sameStrings,
  selectConsumerGroupAssignor,
  updateConsumerGroupMemberMetadata,
  validateConsumerGroupHeartbeatRequest,
  validateConsumerGroupOwnedPartitions,
} from './consumer-group-state.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type {
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
} from '../protocol/consumer-group.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type {
  ConsumerGroupMemberState,
  ConsumerGroupRecordWrite,
  ConsumerGroupState,
} from './consumer-group-state.js';

export interface KafkaConsumerGroupCoordinatorContext {
  readonly brokerNodeId: number;
  readonly memberIdSequence: { value: number };
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: Map<string, ConsumerGroupState>;
  readonly logManager: KafkaLogManager;
  readonly consumerAssignors: readonly ('uniform' | 'range')[];
  readonly consumerHeartbeatIntervalMs: number;
  readonly consumerSessionTimeoutMs: number;
  readonly consumerMaxGroupSize: number;
  isClosed(): boolean;
  isCoordinatorAvailable(groupId: string): boolean;
  partitionFor(groupId: string): number;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  appendConsumerGroupRecords(partition: number, writes: readonly ConsumerGroupRecordWrite[]): Promise<boolean>;
  runMemberExpiration(
    member: ConsumerGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void;
  joinConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  leaveConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  leaveStaticConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    instanceId: string | null,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  touchConsumerGroupMember(groupId: string, memberId: string, member: ConsumerGroupMemberState): void;
  expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void>;
}

export class KafkaConsumerGroupCoordinator {
  constructor(private readonly context: KafkaConsumerGroupCoordinatorContext) {}

  private get broker(): { readonly nodeId: number } { return { nodeId: this.context.brokerNodeId }; }
  private get memberIdSequence(): { value: number } { return this.context.memberIdSequence; }
  private get groups(): ReadonlyMap<string, ConsumerGroup> { return this.context.groups; }
  private get consumerGroups(): Map<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get logManager(): KafkaLogManager { return this.context.logManager; }
  private get consumerAssignors(): readonly ('uniform' | 'range')[] { return this.context.consumerAssignors; }
  private get consumerHeartbeatIntervalMs(): number { return this.context.consumerHeartbeatIntervalMs; }
  private get consumerSessionTimeoutMs(): number { return this.context.consumerSessionTimeoutMs; }
  private get consumerMaxGroupSize(): number { return this.context.consumerMaxGroupSize; }
  private get closed(): boolean { return this.context.isClosed(); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private appendConsumerGroupRecords(partition: number, writes: readonly ConsumerGroupRecordWrite[]): Promise<boolean> {
    return this.context.appendConsumerGroupRecords(partition, writes);
  }
  private runMemberExpiration(
    member: ConsumerGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void {
    this.context.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs);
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
        memberId = `consumer-${this.broker.nodeId}-${this.memberIdSequence.value}`;
        this.memberIdSequence.value += 1;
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
        return this.context.leaveStaticConsumerGroupHeartbeat(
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
          return this.context.leaveConsumerGroupHeartbeat(request.groupId, staticMember.metadata.memberId, partition);
        }
        return this.context.leaveConsumerGroupHeartbeat(request.groupId, memberId, partition);
      }
      if (request.memberEpoch === 0) {
        return this.context.joinConsumerGroupHeartbeat(
          apiVersion,
          { ...request, memberId },
          clientId,
          clientHost,
          partition,
        );
      }
      return this.context.updateConsumerGroupHeartbeat(
        apiVersion,
        { ...request, memberId },
        clientId,
        clientHost,
        partition,
      );
    });
  }

async joinConsumerGroupHeartbeat(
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
    this.context.touchConsumerGroupMember(request.groupId, request.memberId, committed);
    return consumerHeartbeatSuccess(committed, responseAssignment, this.consumerHeartbeatIntervalMs);
  }

async updateConsumerGroupHeartbeat(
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
    this.context.touchConsumerGroupMember(request.groupId, request.memberId, committed);
    return consumerHeartbeatSuccess(committed, responseAssignment, this.consumerHeartbeatIntervalMs);
  }

async leaveConsumerGroupHeartbeat(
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

async leaveStaticConsumerGroupHeartbeat(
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

touchConsumerGroupMember(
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
        () => this.context.expireConsumerGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.consumerSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
  }

activateRecoveredConsumerGroupMembers(): void {
    for (const [groupId, group] of this.consumerGroups) {
      for (const [memberId, member] of group.members) {
        this.context.touchConsumerGroupMember(groupId, memberId, member);
      }
    }
  }

async expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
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
      await this.context.leaveConsumerGroupHeartbeat(groupId, memberId, partition);
    });
  }
}
