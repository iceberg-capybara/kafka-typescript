import type { KafkaClassicGroupMetadata } from '../protocol/classic-group-record.js';
import type { ConsumerGroup, GroupMember } from './classic-group-coordinator.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type { ShareGroupState } from './share-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';

export interface ClassicGroupRecordContext {
  readonly groups: Map<string, ConsumerGroup>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly shareGroups: ReadonlyMap<string, ShareGroupState>;
  readonly streamsGroups: ReadonlyMap<string, StreamsGroupState>;
  readonly offsetGroupEmptySince: Map<string, bigint>;
  readonly removeGroup: (group: ConsumerGroup, persistTombstone: boolean) => void;
  readonly refreshMemberTimer: (group: ConsumerGroup, member: GroupMember) => void;
}

export function createSimpleClassicGroup(context: ClassicGroupRecordContext, groupId: string): void {
  if (context.groups.has(groupId) || context.consumerGroups.has(groupId) || context.shareGroups.has(groupId) ||
    context.streamsGroups.has(groupId)) {
    return;
  }
  context.groups.set(groupId, {
    groupId,
    members: new Map(),
    joinWaiters: [],
    syncWaiters: [],
    assignments: new Map(),
    pendingSyncMemberIds: new Set(),
    syncTimer: undefined,
    state: 'empty',
    generationId: 0,
    leaderId: '',
    protocolType: '',
    protocolName: '',
    currentStateTimestamp: BigInt(Date.now()),
    persisted: false,
    simple: true,
    rebalanceTimer: undefined,
    initialRebalanceDelay: true,
  });
}

export function applyClassicGroupMetadata(
  context: ClassicGroupRecordContext,
  groupId: string,
  value: KafkaClassicGroupMetadata | null,
): void {
  if (value === null) {
    deleteClassicGroupMetadata(context, groupId);
    return;
  }
  const group = context.groups.get(groupId) ?? createClassicGroupFromMetadata(groupId, value);
  clearRecoveredClassicGroupMembers(group);
  updateClassicGroupMetadata(group, value);
  updateClassicGroupEmptyTimestamp(context.offsetGroupEmptySince, groupId, value);
  context.groups.set(groupId, group);
  restoreClassicGroupMembers(context.refreshMemberTimer, group, value);
}

function deleteClassicGroupMetadata(context: ClassicGroupRecordContext, groupId: string): void {
  const group = context.groups.get(groupId);
  if (group) {
    context.removeGroup(group, false);
  } else {
    context.groups.delete(groupId);
  }
}

function createClassicGroupFromMetadata(groupId: string, value: KafkaClassicGroupMetadata): ConsumerGroup {
  return {
    groupId,
    members: new Map(),
    joinWaiters: [],
    syncWaiters: [],
    assignments: new Map(),
    pendingSyncMemberIds: new Set(),
    syncTimer: undefined,
    state: value.members.length === 0 ? 'empty' : 'stable',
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

function clearRecoveredClassicGroupMembers(group: ConsumerGroup): void {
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
}

function updateClassicGroupMetadata(group: ConsumerGroup, value: KafkaClassicGroupMetadata): void {
  group.state = value.members.length === 0 ? 'empty' : 'stable';
  group.generationId = value.generationId;
  group.leaderId = value.leaderId ?? '';
  group.protocolType = value.protocolType;
  group.protocolName = value.protocolName ?? '';
  group.currentStateTimestamp = value.currentStateTimestamp;
  group.persisted = true;
  group.simple = value.members.length === 0 && value.protocolType.length === 0;
  group.initialRebalanceDelay = value.members.length === 0;
}

function updateClassicGroupEmptyTimestamp(
  timestamps: Map<string, bigint>,
  groupId: string,
  value: KafkaClassicGroupMetadata,
): void {
  if (value.members.length === 0) {
    timestamps.set(groupId, value.currentStateTimestamp);
  } else {
    timestamps.delete(groupId);
  }
}

function restoreClassicGroupMembers(
  refreshMemberTimer: ClassicGroupRecordContext['refreshMemberTimer'],
  group: ConsumerGroup,
  value: KafkaClassicGroupMetadata,
): void {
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
    refreshMemberTimer(group, member);
  }
}
