import { invalidRequest, unsupportedVersion } from '../protocol/error-codes.js';
import { compareKafkaStrings, compareKafkaUuids } from './consumer-group-assignor.js';
import { computeGroupMetadataHash } from './group-metadata-hash.js';
import type {
  KafkaShareGroupAssignment,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
  KafkaShareTopicPartitions,
} from '../protocol/share.js';
import type {
  KafkaShareGroupRecordKey,
  KafkaShareGroupRecordValue,
} from '../protocol/share-group-record.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

export interface ShareGroupMemberState {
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

export interface ShareGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  readonly members: Map<string, ShareGroupMemberState>;
  readonly targetAssignments: Map<string, KafkaShareTopicPartitions[]>;
  statePartitionMetadataExists: boolean;
  readonly initializedTopicPartitions: Map<string, { readonly topicName: string; readonly partitions: Set<number> }>;
  readonly initializingTopicPartitions: Map<string, { readonly topicName: string; readonly partitions: Set<number> }>;
  readonly deletingTopics: Map<string, string>;
}

export interface ShareGroupRecordWrite {
  readonly key: KafkaShareGroupRecordKey;
  readonly value: KafkaShareGroupRecordValue | null;
}

export function newShareGroupState(groupId: string): ShareGroupState {
  return {
    groupId,
    groupEpoch: 0,
    metadataHash: 0n,
    assignmentEpoch: 0,
    assignmentTimestamp: 0n,
    members: new Map(),
    targetAssignments: new Map(),
    statePartitionMetadataExists: false,
    initializedTopicPartitions: new Map(),
    initializingTopicPartitions: new Map(),
    deletingTopics: new Map(),
  };
}

export function newShareGroupMemberState(memberId: string): ShareGroupMemberState {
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

export function cloneShareGroupState(group: ShareGroupState | undefined, groupId: string): ShareGroupState {
  const clone = newShareGroupState(groupId);
  if (!group) {
    return clone;
  }
  clone.groupEpoch = group.groupEpoch;
  clone.metadataHash = group.metadataHash;
  clone.assignmentEpoch = group.assignmentEpoch;
  clone.assignmentTimestamp = group.assignmentTimestamp;
  clone.statePartitionMetadataExists = group.statePartitionMetadataExists;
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

export function cloneShareTopicPartitions(
  topics: readonly KafkaShareTopicPartitions[],
): KafkaShareTopicPartitions[] {
  return topics.map((topic) => ({ topicId: topic.topicId, partitions: [...topic.partitions] }));
}

export function replaceShareGroupTargetAssignments(
  group: ShareGroupState,
  assignments: ReadonlyMap<string, readonly KafkaShareTopicPartitions[]>,
): void {
  group.targetAssignments.clear();
  for (const memberId of group.members.keys()) {
    group.targetAssignments.set(memberId, cloneShareTopicPartitions(assignments.get(memberId) ?? []));
  }
}

export function computeShareGroupTargetAssignments(
  group: ShareGroupState,
  logManager: KafkaLogManager,
): Map<string, KafkaShareTopicPartitions[]> {
  const assignments = new Map<string, Map<string, Set<number>>>();
  const memberIds = [...group.members.keys()].sort(compareKafkaStrings);
  for (const memberId of memberIds) {
    assignments.set(memberId, new Map());
  }
  if (memberIds.length === 0) {
    return new Map();
  }

  const subscriptions = new Map(memberIds.map((memberId) => [
    memberId,
    [...new Set(group.members.get(memberId)?.subscribedTopicNames ?? [])].sort(compareKafkaStrings),
  ]));
  const topicNames = [...new Set([...subscriptions.values()].flat())].sort(compareKafkaStrings);
  const targetPartitionsByTopic = new Map<string, { readonly topicId: string; readonly partitions: number[] }>();
  for (const topicName of topicNames) {
    const topicId = logManager.getTopicId(topicName);
    const initialized = topicId ? group.initializedTopicPartitions.get(topicId)?.partitions : undefined;
    if (!topicId || !initialized || group.deletingTopics.has(topicId)) {
      continue;
    }
    const partitions = logManager.getTopicPartitionMetadata(topicName)
      .map(({ partition }) => partition)
      .filter((partition) => initialized.has(partition))
      .sort((left, right) => left - right);
    targetPartitionsByTopic.set(topicName, { topicId, partitions });
  }

  const assignPartitions = (
    partitions: readonly { readonly topicId: string; readonly partition: number }[],
    subscribers: readonly string[],
  ): void => assignSharePartitions(group, assignments, partitions, subscribers);

  const sameSubscriptionSet = (left: readonly string[], right: readonly string[]): boolean =>
    left.length === right.length && left.every((topicName, index) => topicName === right[index]);
  const firstSubscription = subscriptions.get(memberIds[0] ?? '') ?? [];
  const homogeneous = memberIds.every((memberId) =>
    sameSubscriptionSet(firstSubscription, subscriptions.get(memberId) ?? []));
  if (homogeneous) {
    const partitions = firstSubscription.flatMap((topicName) => {
      const topic = targetPartitionsByTopic.get(topicName);
      return topic?.partitions.map((partition) => ({ topicId: topic.topicId, partition })) ?? [];
    });
    assignPartitions(partitions, memberIds);
  } else {
    for (const topicName of topicNames) {
      const topic = targetPartitionsByTopic.get(topicName);
      if (!topic) {
        continue;
      }
      const subscribers = memberIds.filter((memberId) => subscriptions.get(memberId)?.includes(topicName));
      assignPartitions(
        topic.partitions.map((partition) => ({ topicId: topic.topicId, partition })),
        subscribers,
      );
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

type ShareAssignmentPartition = { readonly topicId: string; readonly partition: number };

interface ShareAssignmentState {
  readonly desiredSharing: number;
  readonly desiredAssignmentCounts: Map<string, number>;
  readonly partitionByKey: Map<string, ShareAssignmentPartition>;
  readonly ownersByPartition: Map<string, Set<string>>;
  readonly partitionsByMember: Map<string, Set<string>>;
}

function assignSharePartitions(
  group: ShareGroupState,
  assignments: Map<string, Map<string, Set<number>>>,
  partitions: readonly ShareAssignmentPartition[],
  subscribers: readonly string[],
): void {
  if (partitions.length === 0 || subscribers.length === 0) {
    return;
  }
  const orderedPartitions = [...partitions].sort((left, right) =>
    compareKafkaUuids(left.topicId, right.topicId) || left.partition - right.partition);
  const state = createShareAssignmentState(orderedPartitions, subscribers);
  restoreShareAssignments(group, state, subscribers);
  trimShareMemberAssignments(state, subscribers);
  trimOverSharedPartitions(state);
  fillShareAssignments(state, subscribers);
  materializeShareAssignments(state, assignments);
}

function createShareAssignmentState(
  orderedPartitions: readonly ShareAssignmentPartition[],
  subscribers: readonly string[],
): ShareAssignmentState {
  const desiredSharing = Math.ceil(subscribers.length / orderedPartitions.length);
  const preciseDesiredAssignmentCount = desiredSharing * orderedPartitions.length / subscribers.length;
  const desiredAssignmentCounts = new Map(subscribers.map((memberId, index) => [
    memberId,
    Math.ceil(preciseDesiredAssignmentCount * (index + 1)) -
      Math.ceil(preciseDesiredAssignmentCount * index),
  ]));
  const partitionByKey = new Map(orderedPartitions.map((partition) => [
    sharePartitionKey(partition), partition,
  ]));
  const ownersByPartition = new Map<string, Set<string>>(
    orderedPartitions.map((partition) => [sharePartitionKey(partition), new Set<string>()]),
  );
  const partitionsByMember = new Map(subscribers.map((memberId) => [memberId, new Set<string>()]));
  return { desiredSharing, desiredAssignmentCounts, partitionByKey, ownersByPartition, partitionsByMember };
}

function restoreShareAssignments(
  group: ShareGroupState,
  state: ShareAssignmentState,
  subscribers: readonly string[],
): void {
  for (const memberId of subscribers) {
    const previousAssignment = group.targetAssignments.get(memberId) ?? [];
    for (const topic of previousAssignment) {
      for (const partition of topic.partitions) {
        const key = `${topic.topicId}:${partition}`;
        const owners = state.ownersByPartition.get(key);
        const ownedPartitions = state.partitionsByMember.get(memberId);
        if (owners && ownedPartitions) {
          owners.add(memberId);
          ownedPartitions.add(key);
        }
      }
    }
  }
}

function trimShareMemberAssignments(state: ShareAssignmentState, subscribers: readonly string[]): void {
  for (const memberId of subscribers) {
    const ownedPartitions = state.partitionsByMember.get(memberId);
    const desiredCount = state.desiredAssignmentCounts.get(memberId) ?? 0;
    if (!ownedPartitions || ownedPartitions.size <= desiredCount) {
      continue;
    }
    const excess = [...ownedPartitions].sort((leftKey, rightKey) => {
      const leftOwnerCount = state.ownersByPartition.get(leftKey)?.size ?? 0;
      const rightOwnerCount = state.ownersByPartition.get(rightKey)?.size ?? 0;
      return rightOwnerCount - leftOwnerCount || compareKafkaStrings(leftKey, rightKey);
    });
    for (const key of excess.slice(0, ownedPartitions.size - desiredCount)) {
      removeShareAssignment(state, memberId, key);
    }
  }
}

function trimOverSharedPartitions(state: ShareAssignmentState): void {
  for (const [key, owners] of state.ownersByPartition) {
    if (owners.size <= state.desiredSharing) {
      continue;
    }
    const overSharedOwners = [...owners].sort((left, right) =>
      (state.partitionsByMember.get(right)?.size ?? 0) - (state.partitionsByMember.get(left)?.size ?? 0) ||
      compareKafkaStrings(left, right));
    for (const memberId of overSharedOwners.slice(0, owners.size - state.desiredSharing)) {
      removeShareAssignment(state, memberId, key);
    }
  }
}

function fillShareAssignments(state: ShareAssignmentState, subscribers: readonly string[]): void {
  const unfilledMembers = subscribers.filter((memberId) =>
    (state.partitionsByMember.get(memberId)?.size ?? 0) < (state.desiredAssignmentCounts.get(memberId) ?? 0));
  let nextMemberIndex = 0;
  for (const [key] of state.ownersByPartition) {
    const owners = state.ownersByPartition.get(key);
    if (!owners) {
      continue;
    }
    while (owners.size < state.desiredSharing && unfilledMembers.length > 0) {
      const selectedIndex = findAvailableShareMember(owners, unfilledMembers, nextMemberIndex);
      if (selectedIndex < 0) {
        break;
      }
      const memberId = unfilledMembers[selectedIndex];
      if (!memberId) {
        break;
      }
      addShareAssignment(state, memberId, key);
      nextMemberIndex = updateShareMemberCursor(state, unfilledMembers, selectedIndex, memberId);
    }
  }
}

function findAvailableShareMember(owners: ReadonlySet<string>, unfilledMembers: readonly string[], start: number): number {
  for (let offset = 0; offset < unfilledMembers.length; offset += 1) {
    const candidateIndex = (start + offset) % unfilledMembers.length;
    const candidate = unfilledMembers[candidateIndex];
    if (candidate !== undefined && !owners.has(candidate)) {
      return candidateIndex;
    }
  }
  return -1;
}

function updateShareMemberCursor(
  state: ShareAssignmentState,
  unfilledMembers: string[],
  selectedIndex: number,
  memberId: string,
): number {
  const desiredCount = state.desiredAssignmentCounts.get(memberId) ?? 0;
  const currentCount = state.partitionsByMember.get(memberId)?.size ?? 0;
  if (currentCount >= desiredCount) {
    unfilledMembers.splice(selectedIndex, 1);
    return unfilledMembers.length === 0 ? 0 : selectedIndex % unfilledMembers.length;
  }
  return unfilledMembers.length === 0 ? 0 : (selectedIndex + 1) % unfilledMembers.length;
}

function materializeShareAssignments(
  state: ShareAssignmentState,
  assignments: Map<string, Map<string, Set<number>>>,
): void {
  for (const [key, owners] of state.ownersByPartition) {
    const partition = state.partitionByKey.get(key);
    if (!partition) {
      continue;
    }
    for (const memberId of owners) {
      const memberAssignment = assignments.get(memberId);
      if (!memberAssignment) {
        continue;
      }
      const memberPartitions = memberAssignment.get(partition.topicId) ?? new Set<number>();
      memberPartitions.add(partition.partition);
      memberAssignment.set(partition.topicId, memberPartitions);
    }
  }
}

function removeShareAssignment(state: ShareAssignmentState, memberId: string, key: string): void {
  state.ownersByPartition.get(key)?.delete(memberId);
  state.partitionsByMember.get(memberId)?.delete(key);
}

function addShareAssignment(state: ShareAssignmentState, memberId: string, key: string): void {
  state.ownersByPartition.get(key)?.add(memberId);
  state.partitionsByMember.get(memberId)?.add(key);
}

function sharePartitionKey(partition: ShareAssignmentPartition): string {
  return `${partition.topicId}:${partition.partition}`;
}

export function describeShareGroupAssignment(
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

export function shareGroupMemberMetadataEqual(
  left: ShareGroupMemberState,
  right: ShareGroupMemberState,
): boolean {
  return left.rackId === right.rackId && left.clientId === right.clientId &&
    left.clientHost === right.clientHost && left.subscribedTopicNames.length === right.subscribedTopicNames.length &&
    left.subscribedTopicNames.every((topic, index) => topic === right.subscribedTopicNames[index]);
}

export function shareTopicPartitionsEqual(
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

export function shareGroupTargetAssignmentsEqual(
  left: ReadonlyMap<string, readonly KafkaShareTopicPartitions[]>,
  right: ReadonlyMap<string, readonly KafkaShareTopicPartitions[]>,
): boolean {
  return left.size === right.size && [...left].every(([memberId, assignment]) => {
    const nextAssignment = right.get(memberId);
    return nextAssignment !== undefined && shareTopicPartitionsEqual(assignment, nextAssignment);
  });
}

export function hashShareGroupSubscriptions(group: ShareGroupState, logManager: KafkaLogManager): bigint {
  return computeGroupMetadataHash(
    [...group.members.values()].flatMap((member) => member.subscribedTopicNames),
    logManager,
  );
}

export function shareHeartbeatError(errorCode: number, errorMessage: string | null = null): KafkaShareGroupHeartbeatResponse {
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

export function validateShareGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaShareGroupHeartbeatRequest,
): { readonly errorCode: number; readonly errorMessage: string | null } {
  if (!Number.isInteger(apiVersion) || apiVersion !== 1) {
    return { errorCode: unsupportedVersion, errorMessage: null };
  }
  if (request.memberId.length === 0) {
    return { errorCode: invalidRequest, errorMessage: "MemberId can't be empty." };
  }
  if (request.groupId.length === 0) {
    return { errorCode: invalidRequest, errorMessage: "GroupId can't be empty." };
  }
  if (request.rackId === '') {
    return { errorCode: invalidRequest, errorMessage: "RackId can't be empty." };
  }
  if (!Number.isInteger(request.memberEpoch) || request.memberEpoch < -1) {
    return { errorCode: invalidRequest, errorMessage: 'MemberEpoch is invalid.' };
  }
  if (request.memberEpoch === 0 &&
    (request.subscribedTopicNames === null || request.subscribedTopicNames.length === 0 ||
      request.subscribedTopicNames.some((topicName) => topicName.length === 0))) {
    return { errorCode: invalidRequest, errorMessage: 'SubscribedTopicNames must be set in first request.' };
  }
  return { errorCode: 0, errorMessage: null };
}
