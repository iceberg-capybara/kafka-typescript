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
  readonly offsets: ReadonlyMap<string, ReadonlyMap<string, ReadonlyMap<number, OffsetValue>>>;
  readonly consumerAssignors: readonly ('uniform' | 'range')[];
  readonly logManager: KafkaLogManager;
  readonly hasCommittedOffsets: (groupId: string) => boolean;
  readonly hasPendingTransactionalOffsets: (groupId: string) => boolean;
  readonly pendingOffsetGroupIds: () => Set<string>;
}

export class KafkaGroupAdminCoordinator {
  constructor(private readonly context: KafkaGroupAdminCoordinatorContext) {}

  listGroups(statesFilter: readonly string[], typesFilter: readonly string[]): readonly KafkaListedGroup[] {
    const stateFilter = new Set(statesFilter.map((state) => state.trim().toLowerCase()));
    const typeFilter = new Set(typesFilter.map((type) => type.trim().toLowerCase()));
    const groupIds = new Set(this.context.groups.keys());
    for (const groupId of this.context.consumerGroups.keys()) {
      groupIds.add(groupId);
    }
    for (const groupId of this.context.shareGroups.keys()) {
      groupIds.add(groupId);
    }
    for (const groupId of this.context.offsets.keys()) {
      if (this.context.hasCommittedOffsets(groupId) || this.context.hasPendingTransactionalOffsets(groupId)) {
        groupIds.add(groupId);
      }
    }
    for (const groupId of this.context.pendingOffsetGroupIds()) {
      groupIds.add(groupId);
    }
    const listed: KafkaListedGroup[] = [];
    for (const groupId of groupIds) {
      const consumerGroup = this.context.consumerGroups.get(groupId);
      if (consumerGroup) {
        const state = describeConsumerGroupState(consumerGroup);
        if ((stateFilter.size > 0 && !stateFilter.has(state.toLowerCase())) ||
          (typeFilter.size > 0 && !typeFilter.has('consumer'))) {
          continue;
        }
        listed.push({ groupId, protocolType: 'consumer', state, type: 'consumer' });
        continue;
      }
      const shareGroup = this.context.shareGroups.get(groupId);
      if (shareGroup) {
        const state = shareGroup.members.size === 0 ? 'Empty' : 'Stable';
        if ((stateFilter.size > 0 && !stateFilter.has(state.toLowerCase())) ||
          (typeFilter.size > 0 && !typeFilter.has('share'))) {
          continue;
        }
        listed.push({ groupId, protocolType: 'share', state, type: 'share' });
        continue;
      }
      const group = this.context.groups.get(groupId);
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
      const group = this.context.groups.get(groupId);
      const hasOffsets = !group && (this.context.hasCommittedOffsets(groupId) || this.context.hasPendingTransactionalOffsets(groupId));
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
