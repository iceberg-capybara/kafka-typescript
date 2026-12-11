import { groupIdNotFound, invalidGroupId } from '../protocol/error-codes.js';
import type {
  KafkaConsumerGroupTopicPartitions,
} from '../protocol/consumer-group.js';
import {
  flattenConsumerGroupPartitions,
  groupConsumerGroupPartitions,
  protocolConsumerGroupPartitions,
} from './consumer-group-state.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type { ShareGroupState } from './share-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';
import type { OffsetValue } from './offset-coordinator.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type {
  KafkaDescribedConsumerGroup,
  KafkaDescribedConsumerGroupAssignment,
} from '../protocol/consumer-group-admin.js';
import type {
  KafkaDescribedGroup,
  KafkaListedGroup,
} from '../protocol/group-admin.js';
import { compareKafkaStrings } from './consumer-group-assignor.js';

export interface KafkaGroupAdminCoordinatorContext {
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly shareGroups: ReadonlyMap<string, ShareGroupState>;
  readonly streamsGroups: ReadonlyMap<string, StreamsGroupState>;
  readonly offsets: ReadonlyMap<string, ReadonlyMap<string, ReadonlyMap<number, OffsetValue>>>;
  readonly consumerAssignors: readonly ('uniform' | 'range')[];
  readonly logManager: KafkaLogManager;
  readonly hasCommittedOffsets: (groupId: string) => boolean;
  readonly hasPendingTransactionalOffsets: (groupId: string) => boolean;
  readonly pendingOffsetGroupIds: () => Set<string>;
}

function collectListGroupIds(context: KafkaGroupAdminCoordinatorContext): Set<string> {
  const groupIds = new Set(context.groups.keys());
  for (const groupId of context.consumerGroups.keys()) {
    groupIds.add(groupId);
  }
  for (const groupId of context.shareGroups.keys()) {
    groupIds.add(groupId);
  }
  for (const groupId of context.streamsGroups.keys()) {
    groupIds.add(groupId);
  }
  for (const groupId of context.offsets.keys()) {
    if (context.hasCommittedOffsets(groupId) || context.hasPendingTransactionalOffsets(groupId)) {
      groupIds.add(groupId);
    }
  }
  for (const groupId of context.pendingOffsetGroupIds()) {
    groupIds.add(groupId);
  }
  return groupIds;
}

function matchesListGroupsFilters(
  state: string,
  type: string,
  stateFilter: ReadonlySet<string>,
  typeFilter: ReadonlySet<string>,
): boolean {
  const normalizedState = state.toLowerCase();
  return (stateFilter.size === 0 || stateFilter.has(normalizedState)) &&
    (typeFilter.size === 0 || typeFilter.has(type));
}

export class KafkaGroupAdminCoordinator {
  constructor(private readonly context: KafkaGroupAdminCoordinatorContext) {}

  listGroups(statesFilter: readonly string[], typesFilter: readonly string[]): readonly KafkaListedGroup[] {
    const stateFilter = new Set(statesFilter.map((state) => state.trim().toLowerCase()));
    const typeFilter = new Set(typesFilter.map((type) => type.trim().toLowerCase()));
    const listed: KafkaListedGroup[] = [];
    for (const groupId of collectListGroupIds(this.context)) {
      const group = this.listedGroup(groupId, stateFilter, typeFilter);
      if (group) {
        listed.push(group);
      }
    }
    return listed.sort((left, right) => compareKafkaStrings(left.groupId, right.groupId));
  }

  private listedGroup(
    groupId: string,
    stateFilter: ReadonlySet<string>,
    typeFilter: ReadonlySet<string>,
  ): KafkaListedGroup | undefined {
    if (this.context.consumerGroups.has(groupId)) {
      return this.listedConsumerGroup(groupId, stateFilter, typeFilter);
    }
    if (this.context.shareGroups.has(groupId)) {
      return this.listedShareGroup(groupId, stateFilter, typeFilter);
    }
    if (this.context.streamsGroups.has(groupId)) {
      return this.listedStreamsGroup(groupId, stateFilter, typeFilter);
    }
    return this.listedClassicGroup(groupId, stateFilter, typeFilter);
  }

  private listedConsumerGroup(
    groupId: string,
    stateFilter: ReadonlySet<string>,
    typeFilter: ReadonlySet<string>,
  ): KafkaListedGroup | undefined {
    const group = this.context.consumerGroups.get(groupId);
    if (!group) {
      return undefined;
    }
    const state = describeConsumerGroupState(group);
    if (!matchesListGroupsFilters(state, 'consumer', stateFilter, typeFilter)) {
      return undefined;
    }
    return { groupId, protocolType: 'consumer', state, type: 'consumer' };
  }

  private listedShareGroup(
    groupId: string,
    stateFilter: ReadonlySet<string>,
    typeFilter: ReadonlySet<string>,
  ): KafkaListedGroup | undefined {
    const group = this.context.shareGroups.get(groupId);
    if (!group) {
      return undefined;
    }
    const state = group.members.size === 0 ? 'Empty' : 'Stable';
    if (!matchesListGroupsFilters(state, 'share', stateFilter, typeFilter)) {
      return undefined;
    }
    return { groupId, protocolType: 'share', state, type: 'share' };
  }

  private listedStreamsGroup(
    groupId: string,
    stateFilter: ReadonlySet<string>,
    typeFilter: ReadonlySet<string>,
  ): KafkaListedGroup | undefined {
    const group = this.context.streamsGroups.get(groupId);
    if (!group) {
      return undefined;
    }
    const state = describeStreamsGroupState(group);
    const filterState = state === 'NotReady' ? 'not_ready' : state.toLowerCase();
    if (!matchesListGroupsFilters(filterState, 'streams', stateFilter, typeFilter)) {
      return undefined;
    }
    return { groupId, protocolType: 'streams', state, type: 'streams' };
  }

  private listedClassicGroup(
    groupId: string,
    stateFilter: ReadonlySet<string>,
    typeFilter: ReadonlySet<string>,
  ): KafkaListedGroup | undefined {
    const group = this.context.groups.get(groupId);
    const state = group ? describeGroupState(group.state) : 'Empty';
    if (!matchesListGroupsFilters(state, 'classic', stateFilter, typeFilter)) {
      return undefined;
    }
    return { groupId, protocolType: group?.protocolType ?? '', state, type: 'classic' };
  }

  describeGroups(groupIds: readonly string[], apiVersion: number): readonly KafkaDescribedGroup[] {
    return groupIds.map((groupId) => {
      const group = this.context.groups.get(groupId);
      const hasOtherGroupType = this.context.consumerGroups.has(groupId) || this.context.shareGroups.has(groupId) ||
        this.context.streamsGroups.has(groupId);
      const hasOffsets = !group && !hasOtherGroupType &&
        (this.context.hasCommittedOffsets(groupId) || this.context.hasPendingTransactionalOffsets(groupId));
      if (!group && !hasOffsets) {
        return {
          errorCode: apiVersion >= 6 ? groupIdNotFound : 0,
          ...(apiVersion >= 6 ? {
            errorMessage: hasOtherGroupType
              ? `Group ${groupId} is not a classic group.`
              : `Group ${groupId} not found.`,
          } : {}),
          groupId,
          groupState: 'Dead',
          protocolType: '',
          protocolData: '',
          members: [],
          authorizedOperations: -0x8000_0000,
        };
      }
      const isStable = group !== undefined && group.state === 'stable';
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
      const group = this.context.consumerGroups.get(groupId);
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
        .find((assignor): assignor is string => assignor !== null) ?? this.context.consumerAssignors[0] ?? '';
      const describeAssignment = (
        topicPartitions: readonly KafkaConsumerGroupTopicPartitions[],
      ): KafkaDescribedConsumerGroupAssignment => ({
        topicPartitions: topicPartitions.flatMap(({ topicId, partitions }) => {
          const topicName = this.context.logManager.getTopicName(topicId);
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
}

function describeGroupState(state: ConsumerGroup['state']): string {
  switch (state) {
    case 'empty':
      return 'Empty';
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

function describeStreamsGroupState(group: StreamsGroupState): string {
  const members = [...group.members.values()].filter((member) => member.metadata !== null);
  if (members.length === 0) {
    return 'Empty';
  }
  if (group.topology === null || group.topology.epoch !== group.validatedTopologyEpoch) {
    return 'NotReady';
  }
  if (group.groupEpoch > group.assignmentEpoch) {
    return 'Assigning';
  }
  if (members.some((member) => member.currentAssignment?.state !== 1 ||
    member.currentAssignment.memberEpoch !== group.assignmentEpoch)) {
    return 'Reconciling';
  }
  return 'Stable';
}
