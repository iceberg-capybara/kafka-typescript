import { RE2JS, RE2JSCompileException, RE2JSSyntaxException } from 're2js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerGroupTopicPartitions } from '../protocol/consumer-group.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

interface ConsumerGroupAssignorMember {
  readonly metadata: {
    readonly memberId: string;
    readonly instanceId: string | null;
    readonly subscribedTopicNames: readonly string[];
    readonly subscribedTopicRegex: string | null;
  };
}

interface ConsumerGroupAssignorState {
  readonly members: ReadonlyMap<string, ConsumerGroupAssignorMember>;
  readonly targetAssignments: ReadonlyMap<string, readonly KafkaConsumerGroupTopicPartitions[]>;
}

export function compileConsumerGroupRegex(pattern: string): RE2JS | null {
  try {
    return RE2JS.compile(pattern);
  } catch (error) {
    if (error instanceof RE2JSSyntaxException || error instanceof RE2JSCompileException) {
      return null;
    }
    throw error;
  }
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

export function computeConsumerGroupTargetAssignments(
  group: ConsumerGroupAssignorState,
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
        .filter((member): member is ConsumerGroupAssignorMember => member !== undefined)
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
  members: readonly ConsumerGroupAssignorMember[],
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
  members: readonly ConsumerGroupAssignorMember[],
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
  members: readonly ConsumerGroupAssignorMember[],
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
  members: readonly ConsumerGroupAssignorMember[],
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
  members: readonly ConsumerGroupAssignorMember[],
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
  members: readonly ConsumerGroupAssignorMember[],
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
  left: ConsumerGroupAssignorMember,
  right: ConsumerGroupAssignorMember,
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

export function compareKafkaStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

export function compareKafkaUuids(left: string, right: string): number {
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
