import type { KafkaJoinGroupRequest, KafkaSyncGroupRequest } from '../protocol/consumer.js';
import {
  coordinatorNotAvailable,
  inconsistentGroupProtocol,
  unknownMemberId,
} from '../protocol/error-codes.js';
import type {
  ConsumerGroup,
  GroupMember,
  JoinGroupResponse,
  JoinWaiter,
  SyncGroupResponse,
  SyncWaiter,
} from './classic-group-types.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type { ShareGroupState } from './share-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';

export type ClassicJoinRequest = KafkaJoinGroupRequest & {
  readonly apiVersion?: number;
  readonly clientId?: string;
  readonly clientHost?: string;
};

export interface JoinGroupMutationResult {
  readonly response: Promise<JoinGroupResponse>;
}

export interface SyncGroupMutationResult {
  readonly response: Promise<SyncGroupResponse>;
}

export interface ClassicJoinLifecycle {
  setGroup(groupId: string, group: ConsumerGroup): void;
  createEmptyClassicGroup(groupId: string): ConsumerGroup;
  appendClassicGroupMetadata(group: ConsumerGroup, assignments: ReadonlyMap<string, Uint8Array>): Promise<boolean>;
  removeGroup(group: ConsumerGroup, persistTombstone?: boolean): void;
  scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void;
}

export interface ClassicJoinWaiterLifecycle {
  partitionFor(groupId: string): number;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  removeJoinWaiter(group: ConsumerGroup, waiter: JoinWaiter): void;
  removeMemberAndRebalance(group: ConsumerGroup, memberId: string): Promise<void>;
  joinError(errorCode: number, memberId: string): JoinGroupResponse;
  refreshRebalanceTimerRef(group: ConsumerGroup): void;
  maybeCompleteRebalance(group: ConsumerGroup): void;
}

export interface ExistingClassicJoinMemberContext {
  readonly request: ClassicJoinRequest;
  readonly memberId: string;
  readonly existingMember: GroupMember | undefined;
  readonly staticMember: GroupMember | undefined;
  readonly protocols: Map<string, Uint8Array>;
  readonly rebalanceTimeoutMs: number;
}

export async function prepareGroupForClassicJoin(
  request: ClassicJoinRequest,
  offsetsPartition: number,
  lifecycle: {
    consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
    shareGroups: ReadonlyMap<string, ShareGroupState>;
    streamsGroups: ReadonlyMap<string, StreamsGroupState>;
    joinConsumerGroupClassicProtocol(request: ClassicJoinRequest): Promise<JoinGroupResponse>;
    convertEmptyConsumerGroupToClassicGroup(
      partition: number,
      group: ConsumerGroupState,
      protocolType: string,
    ): Promise<boolean>;
    convertEmptyStreamsGroupToClassicGroup(
      partition: number,
      group: StreamsGroupState,
      protocolType: string,
    ): Promise<boolean>;
    joinError(errorCode: number, memberId: string): JoinGroupResponse;
  },
): Promise<JoinGroupMutationResult | undefined> {
  const consumerGroup = lifecycle.consumerGroups.get(request.groupId);
  if (consumerGroup) {
    if (consumerGroup.members.size > 0) {
      const response = await lifecycle.joinConsumerGroupClassicProtocol(request);
      return { response: Promise.resolve(response) };
    }
    if (request.memberId.length > 0) {
      return { response: Promise.resolve(lifecycle.joinError(unknownMemberId, request.memberId)) };
    }
    const converted = await lifecycle.convertEmptyConsumerGroupToClassicGroup(
      offsetsPartition,
      consumerGroup,
      request.protocolType,
    );
    if (!converted) {
      return { response: Promise.resolve(lifecycle.joinError(coordinatorNotAvailable, request.memberId)) };
    }
  }
  if (lifecycle.shareGroups.has(request.groupId)) {
    return { response: Promise.resolve(lifecycle.joinError(inconsistentGroupProtocol, request.memberId)) };
  }
  const streamsGroup = lifecycle.streamsGroups.get(request.groupId);
  if (!streamsGroup) {
    return undefined;
  }
  if (streamsGroup.members.size > 0) {
    return { response: Promise.resolve(lifecycle.joinError(inconsistentGroupProtocol, request.memberId)) };
  }
  if (request.memberId.length > 0) {
    return { response: Promise.resolve(lifecycle.joinError(unknownMemberId, request.memberId)) };
  }
  const converted = await lifecycle.convertEmptyStreamsGroupToClassicGroup(
    offsetsPartition,
    streamsGroup,
    request.protocolType,
  );
  return converted
    ? undefined
    : { response: Promise.resolve(lifecycle.joinError(coordinatorNotAvailable, request.memberId)) };
}

export function updateExistingClassicGroupMember(
  context: ExistingClassicJoinMemberContext,
  group: ConsumerGroup,
  lifecycle: {
    beginRebalance(group: ConsumerGroup): void;
    scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void;
  },
): void {
  const { request, memberId } = context;
  const member = context.existingMember ?? {
    memberId,
    groupInstanceId: request.groupInstanceId ?? null,
    clientId: request.clientId ?? '',
    clientHost: request.clientHost ?? '',
    protocolType: request.protocolType,
    protocols: context.protocols,
    sessionTimeoutMs: request.sessionTimeoutMs,
    rebalanceTimeoutMs: context.rebalanceTimeoutMs,
    joined: false,
    assignment: new Uint8Array(),
    heartbeatTimer: undefined,
  };
  const addedDuringInitialRebalance = group.state === 'preparing' && group.initialRebalanceDelay &&
    group.members.size > 0 && !context.existingMember && !context.staticMember;
  if (group.state !== 'preparing') {
    lifecycle.beginRebalance(group);
  }
  member.protocolType = request.protocolType;
  member.clientId = request.clientId ?? '';
  member.clientHost = request.clientHost ?? '';
  member.groupInstanceId = request.groupInstanceId ?? member.groupInstanceId;
  member.protocols = context.protocols;
  member.sessionTimeoutMs = request.sessionTimeoutMs;
  member.rebalanceTimeoutMs = context.rebalanceTimeoutMs;
  member.joined = true;
  group.members.set(memberId, member);
  if (addedDuringInitialRebalance) {
    group.newMemberAdded = true;
  }
  if (!group.members.has(group.leaderId)) {
    group.leaderId = memberId;
  }
  lifecycle.scheduleRebalance(group, context.rebalanceTimeoutMs);
}

export async function createInitialClassicGroup(
  request: ClassicJoinRequest,
  memberId: string,
  protocols: Map<string, Uint8Array>,
  rebalanceTimeoutMs: number,
  lifecycle: ClassicJoinLifecycle,
): Promise<ConsumerGroup | undefined> {
  const emptyGroup = lifecycle.createEmptyClassicGroup(request.groupId);
  lifecycle.setGroup(request.groupId, emptyGroup);
  if (!await lifecycle.appendClassicGroupMetadata(emptyGroup, new Map())) {
    lifecycle.removeGroup(emptyGroup, false);
    return undefined;
  }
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
  const group: ConsumerGroup = {
    groupId: request.groupId,
    members: new Map([[memberId, member]]),
    joinWaiters: [],
    syncWaiters: [],
    assignments: new Map(),
    pendingSyncMemberIds: new Set(),
    syncTimer: undefined,
    state: 'preparing',
    generationId: 0,
    leaderId: memberId,
    protocolType: request.protocolType,
    protocolName: '',
    currentStateTimestamp: -1n,
    persisted: true,
    simple: false,
    rebalanceTimer: undefined,
    initialRebalanceDelay: true,
  };
  lifecycle.setGroup(request.groupId, group);
  lifecycle.scheduleRebalance(group, rebalanceTimeoutMs);
  return group;
}

export function createClassicMemberJoinResponse(
  group: ConsumerGroup,
  memberId: string,
  apiVersion: number,
  includeMembersForLeader: boolean,
  skipAssignmentForNewerLeader: boolean,
): JoinGroupResponse {
  const isLeader = memberId === group.leaderId;
  const includeMembers = isLeader &&
    (includeMembersForLeader || (skipAssignmentForNewerLeader && apiVersion >= 9));
  return {
    throttleTimeMs: 0,
    errorCode: 0,
    generationId: group.generationId,
    protocolType: group.protocolType,
    protocolName: group.protocolName,
    leader: group.leaderId,
    skipAssignment: skipAssignmentForNewerLeader && apiVersion >= 9 && isLeader,
    memberId,
    members: includeMembers
      ? [...group.members.values()].map((member) => ({
        memberId: member.memberId,
        groupInstanceId: member.groupInstanceId,
        metadata: member.protocols.get(group.protocolName) ?? new Uint8Array(),
      }))
      : [],
  };
}

export function restoreStaticMemberReplacement(
  group: ConsumerGroup,
  replacementMemberId: string,
  staticMember: GroupMember,
  previousMembers: readonly (readonly [string, GroupMember])[],
  previousAssignments: ReadonlyMap<string, Uint8Array>,
  previousPendingSyncMemberIds: ReadonlySet<string>,
  previousLeaderId: string,
  previousStateTimestamp: bigint,
  previousPersisted: boolean,
  lifecycle: {
    removeMember(group: ConsumerGroup, memberId: string): void;
    refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void;
  },
): void {
  lifecycle.removeMember(group, replacementMemberId);
  group.members.clear();
  for (const [memberId, member] of previousMembers) {
    group.members.set(memberId, member);
  }
  group.assignments.clear();
  for (const [memberId, assignment] of previousAssignments) {
    group.assignments.set(memberId, assignment);
  }
  group.pendingSyncMemberIds?.clear();
  for (const memberId of previousPendingSyncMemberIds) {
    group.pendingSyncMemberIds?.add(memberId);
  }
  group.leaderId = previousLeaderId;
  group.currentStateTimestamp = previousStateTimestamp;
  group.persisted = previousPersisted;
  lifecycle.refreshMemberTimer(group, staticMember);
}

export function registerClassicJoinWaiter(
  currentGroup: ConsumerGroup,
  memberId: string,
  signal: AbortSignal | undefined,
  lifecycle: ClassicJoinWaiterLifecycle,
): Promise<JoinGroupResponse> {
  return new Promise<JoinGroupResponse>((resolve) => {
    const waiter: JoinWaiter = {
      memberId,
      resolve,
      signal,
      onAbort: signal
        ? (): void => {
          void lifecycle.withOffsetPartitionMutation(lifecycle.partitionFor(currentGroup.groupId), async () => {
            lifecycle.removeJoinWaiter(currentGroup, waiter);
            await lifecycle.removeMemberAndRebalance(currentGroup, memberId);
          }).then(
            () => resolve(lifecycle.joinError(coordinatorNotAvailable, memberId)),
            () => resolve(lifecycle.joinError(coordinatorNotAvailable, memberId)),
          );
        }
        : undefined,
    };
    if (signal?.aborted) {
      void lifecycle.withOffsetPartitionMutation(lifecycle.partitionFor(currentGroup.groupId), async () => {
        await lifecycle.removeMemberAndRebalance(currentGroup, memberId);
      }).then(
        () => resolve(lifecycle.joinError(coordinatorNotAvailable, memberId)),
        () => resolve(lifecycle.joinError(coordinatorNotAvailable, memberId)),
      );
      return;
    }
    signal?.addEventListener('abort', waiter.onAbort as () => void, { once: true });
    currentGroup.joinWaiters.push(waiter);
    lifecycle.refreshRebalanceTimerRef(currentGroup);
    lifecycle.maybeCompleteRebalance(currentGroup);
  });
}

export function buildClassicSyncAssignments(
  request: KafkaSyncGroupRequest,
  group: ConsumerGroup,
): Map<string, Uint8Array> {
  const requestedAssignments = new Map(request.assignments.map(({ memberId, assignment }) => [memberId, assignment]));
  const assignments = new Map<string, Uint8Array>();
  for (const memberId of group.members.keys()) {
    assignments.set(memberId, requestedAssignments.get(memberId) ?? new Uint8Array());
  }
  return assignments;
}

export function restartClassicGroupAfterSyncFailure(
  group: ConsumerGroup,
  lifecycle: {
    isCurrentGroup(group: ConsumerGroup): boolean;
    isGroupPreparing(group: ConsumerGroup): boolean;
    beginRebalance(group: ConsumerGroup): void;
    maxRebalanceTimeout(group: ConsumerGroup): number;
    scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void;
  },
): void {
  if (!lifecycle.isCurrentGroup(group) || lifecycle.isGroupPreparing(group)) {
    return;
  }
  lifecycle.beginRebalance(group);
  lifecycle.scheduleRebalance(group, lifecycle.maxRebalanceTimeout(group));
}

export function resolveClassicGroupSyncWaiters(
  group: ConsumerGroup,
  leaderMemberId: string,
  lifecycle: {
    clearSyncWaiter(waiter: SyncWaiter): void;
    refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void;
    syncSuccess(group: ConsumerGroup, assignment: Uint8Array): SyncGroupResponse;
  },
): void {
  const leader = group.members.get(leaderMemberId);
  if (leader) {
    lifecycle.refreshMemberTimer(group, leader);
  }
  for (const waiter of group.syncWaiters.splice(0)) {
    lifecycle.clearSyncWaiter(waiter);
    const member = group.members.get(waiter.memberId);
    if (member) {
      lifecycle.refreshMemberTimer(group, member);
    }
    waiter.resolve(lifecycle.syncSuccess(group, group.assignments.get(waiter.memberId) ?? new Uint8Array()));
  }
}
