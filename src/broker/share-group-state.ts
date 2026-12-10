import { invalidGroupId, invalidRequest, unsupportedVersion } from '../protocol/error-codes.js';
import { compareKafkaStrings, compareKafkaUuids } from './consumer-group-assignor.js';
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

export function hashShareGroupSubscriptions(group: ShareGroupState): bigint {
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
