import {
  fencedMemberEpoch,
  invalidRegularExpression,
  invalidRequest,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { compareKafkaUuids, compileConsumerGroupRegex } from './consumer-group-assignor.js';
import type {
  KafkaConsumerGroupAssignment,
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
  KafkaConsumerGroupTopicPartitions,
} from '../protocol/consumer-group.js';
import type {
  KafkaConsumerGroupMemberMetadataRecord,
  KafkaConsumerGroupRecordKey,
  KafkaConsumerGroupRecordTopicPartitions,
  KafkaConsumerGroupRecordValue,
} from '../protocol/consumer-group-record.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

export type ConsumerGroupCurrentAssignment = Extract<
  KafkaConsumerGroupRecordValue,
  { readonly type: 'current-assignment' }
>;

export interface ConsumerGroupMemberState {
  metadata: KafkaConsumerGroupMemberMetadataRecord;
  currentAssignment: ConsumerGroupCurrentAssignment;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastHeartbeatAt: number;
}

export interface ConsumerGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  readonly members: Map<string, ConsumerGroupMemberState>;
  readonly targetAssignments: Map<string, readonly KafkaConsumerGroupTopicPartitions[]>;
}

export interface ConsumerGroupRecordWrite {
  readonly key: KafkaConsumerGroupRecordKey;
  readonly value: KafkaConsumerGroupRecordValue | null;
}

export function newConsumerGroupState(groupId: string): ConsumerGroupState {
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

export function newConsumerGroupMemberState(groupId: string, memberId: string): ConsumerGroupMemberState {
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

export function emptyConsumerGroupCurrentAssignment(): ConsumerGroupCurrentAssignment {
  return {
    type: 'current-assignment',
    memberEpoch: 0,
    previousMemberEpoch: -1,
    state: 0,
    assignedPartitions: [],
    partitionsPendingRevocation: [],
  };
}

export function consumerHeartbeatError(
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

export function consumerHeartbeatSuccess(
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

export function validateConsumerGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaConsumerGroupHeartbeatRequest,
): number {
  if (hasInvalidConsumerHeartbeatBaseFields(apiVersion, request)) {
    return invalidRequest;
  }
  if (request.memberEpoch === 0) {
    if (hasInvalidInitialConsumerHeartbeatFields(request)) {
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

function hasInvalidConsumerHeartbeatBaseFields(
  apiVersion: number,
  request: KafkaConsumerGroupHeartbeatRequest,
): boolean {
  const invalidApiVersion = !Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1;
  const invalidMember = request.memberId.length === 0 && apiVersion >= 1;
  const invalidIdentity = request.groupId.length === 0 || request.memberEpoch < -2 ||
    request.instanceId === '' || request.rackId === '';
  const invalidSubscription = request.rebalanceTimeoutMs < -1 ||
    request.subscribedTopicNames?.some((topic) => topic.length === 0) === true ||
    apiVersion === 0 && request.subscribedTopicRegex !== null;
  return invalidApiVersion || invalidMember || invalidIdentity || invalidSubscription;
}

function hasInvalidInitialConsumerHeartbeatFields(request: KafkaConsumerGroupHeartbeatRequest): boolean {
  return request.rebalanceTimeoutMs < 0 ||
    request.subscribedTopicNames === null && request.subscribedTopicRegex === null ||
    request.topicPartitions === null || request.topicPartitions.length > 0;
}

export function cloneConsumerGroupState(group: ConsumerGroupState | undefined, groupId: string): ConsumerGroupState {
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

export function cloneConsumerGroupMemberState(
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

export function selectConsumerGroupAssignor(
  group: ConsumerGroupState,
  requested: string | null,
  supported: readonly ('uniform' | 'range')[],
  memberId?: string,
): 'uniform' | 'range' | null {
  if (requested !== null && requested !== 'uniform' && requested !== 'range') {
    return null;
  }
  const counts = new Map<string, number>();
  let replacedMember = false;
  for (const [candidateMemberId, member] of group.members) {
    const assignor = candidateMemberId === memberId ? requested : member.metadata.serverAssignor;
    if (candidateMemberId === memberId) {
      replacedMember = true;
    }
    if (assignor !== null && assignor !== undefined) {
      counts.set(assignor, (counts.get(assignor) ?? 0) + 1);
    }
  }
  if (memberId !== undefined && !replacedMember && requested !== null) {
    counts.set(requested, (counts.get(requested) ?? 0) + 1);
  }
  let selected: string | undefined;
  let selectedCount = -1;
  for (const [assignor, count] of counts) {
    if (count > selectedCount) {
      selected = assignor;
      selectedCount = count;
    }
  }
  selected ??= supported[0];
  if (selected !== 'uniform' && selected !== 'range' || !supported.includes(selected)) {
    return null;
  }
  return selected;
}

export function updateConsumerGroupMemberMetadata(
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
    subscribedTopicRegex: resolveSubscribedTopicRegex(previous, request, apiVersion),
    rebalanceTimeoutMs: request.rebalanceTimeoutMs >= 0
      ? request.rebalanceTimeoutMs
      : previous.rebalanceTimeoutMs,
    serverAssignor: request.serverAssignor ?? previous.serverAssignor,
  };
}

function resolveSubscribedTopicRegex(
  previous: KafkaConsumerGroupMemberMetadataRecord,
  request: KafkaConsumerGroupHeartbeatRequest,
  apiVersion: number,
): string | null {
  if (apiVersion < 1 || request.subscribedTopicRegex === null) {
    return previous.subscribedTopicRegex;
  }
  return request.subscribedTopicRegex.length === 0 ? null : request.subscribedTopicRegex;
}

export function consumerGroupMemberMetadataEqual(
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

export function sameStrings(left: readonly string[], right: readonly string[]): boolean {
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

export function replaceConsumerGroupTargetAssignments(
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

export function* consumerGroupTargetAssignmentWrites(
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

export function consumerGroupTargetAssignmentsEqual(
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

export function consumerGroupTopicPartitionsEqual(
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

export function consumerGroupCurrentAssignmentEqual(
  left: ConsumerGroupCurrentAssignment,
  right: ConsumerGroupCurrentAssignment,
): boolean {
  return left.memberEpoch === right.memberEpoch && left.previousMemberEpoch === right.previousMemberEpoch &&
    left.state === right.state && consumerGroupRecordTopicPartitionsEqual(left.assignedPartitions, right.assignedPartitions) &&
    consumerGroupRecordTopicPartitionsEqual(left.partitionsPendingRevocation, right.partitionsPendingRevocation);
}

export function consumerGroupRecordTopicPartitionsEqual(
  left: readonly KafkaConsumerGroupRecordTopicPartitions[],
  right: readonly KafkaConsumerGroupRecordTopicPartitions[],
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

export function resetConsumerGroupAssignmentEpochsToZero(
  topics: readonly KafkaConsumerGroupRecordTopicPartitions[],
): KafkaConsumerGroupRecordTopicPartitions[] {
  return groupConsumerGroupPartitions(flattenConsumerGroupPartitions(topics).map((partition) => ({
    ...partition,
    assignmentEpoch: 0,
  })));
}

export function isConsumerGroupPartitionSubset(
  candidate: readonly KafkaConsumerGroupRecordTopicPartitions[],
  assignment: readonly KafkaConsumerGroupRecordTopicPartitions[],
): boolean {
  const allowed = new Set(flattenConsumerGroupPartitions(assignment)
    .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
  return flattenConsumerGroupPartitions(candidate)
    .every(({ topicId, partition }) => allowed.has(consumerGroupPartitionKey(topicId, partition)));
}

export function reconcileConsumerGroupMember(
  group: ConsumerGroupState,
  memberId: string,
  newlyJoined: boolean,
  forceResponse = false,
  reportedOwnedPartitions: ReadonlySet<string> | null = null,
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
  const stillOwnsRevokedPartitions = reportedOwnedPartitions === null
    ? revoked.length > 0
    : revoked.some(({ topicId, partition }) =>
      reportedOwnedPartitions.has(consumerGroupPartitionKey(topicId, partition)));
  const pendingRevocation = stillOwnsRevokedPartitions ? revoked : [];
  const retained = current.filter(({ topicId, partition }) =>
    targetKeys.has(consumerGroupPartitionKey(topicId, partition)));
  if (pendingRevocation.length > 0) {
    member.currentAssignment = {
      ...previousAssignment,
      state: 1,
      assignedPartitions: groupConsumerGroupPartitions(retained),
      partitionsPendingRevocation: groupConsumerGroupPartitions(pendingRevocation),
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
  const currentByKey = new Map(retained.map((partition) => [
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

export function flattenConsumerGroupPartitions(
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

export function groupConsumerGroupPartitions(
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

export function protocolConsumerGroupPartitions(
  topics: readonly (KafkaConsumerGroupTopicPartitions | KafkaConsumerGroupRecordTopicPartitions)[],
): KafkaConsumerGroupTopicPartitions[] {
  return topics.filter((topic) => topic.partitions.length > 0).map((topic) => ({
    topicId: topic.topicId,
    partitions: [...topic.partitions],
  }));
}

export function consumerGroupPartitionKey(topicId: string, partition: number): string {
  return `${topicId}:${partition}`;
}

export function validateConsumerGroupOwnedPartitions(
  requested: readonly KafkaConsumerGroupTopicPartitions[],
  member: ConsumerGroupMemberState,
  group: ConsumerGroupState,
  logManager: KafkaLogManager,
): KafkaConsumerGroupRecordTopicPartitions[] | number {
  const owned = new Set([
    ...flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions),
    ...flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation),
    ...flattenConsumerGroupPartitions(group.targetAssignments.get(member.metadata.memberId) ?? []),
  ].map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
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
