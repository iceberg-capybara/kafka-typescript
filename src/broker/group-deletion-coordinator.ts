import {
  coordinatorNotAvailable,
  groupDeletionFailed,
  groupIdNotFound,
  invalidRequest,
  nonEmptyGroup,
} from '../protocol/error-codes.js';
import { KafkaProduceError } from '../errors.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import {
  encodeKafkaClassicGroupMetadataKey,
} from '../protocol/classic-group-record.js';
import {
  encodeConsumerGroupRecordKey,
  type KafkaConsumerGroupRecordKey,
} from '../protocol/consumer-group-record.js';
import {
  encodeShareGroupRecordKey,
  type KafkaShareGroupRecordKey,
} from '../protocol/share-group-record.js';
import {
  encodeStreamsGroupRecordKey,
  type KafkaStreamsGroupRecordKey,
} from '../protocol/streams-group-record.js';
import type { KafkaDeletedGroup } from '../protocol/group-admin.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import { compareKafkaStrings } from './consumer-group-assignor.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type { ShareGroupState } from './share-group-state.js';
import {
  cloneStreamsGroupState,
  streamsGroupMetadataWrite,
} from './streams-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';
import {
  encodeOffsetCommitKey,
  offsetKeyIdentity,
  type OffsetValue,
  type PendingOffsetKey,
} from './offset-coordinator.js';
import type { KafkaStreamsGroupTopologyDescriptionPlugin } from './group-coordinator.js';

const storedDescriptionTopologyEpochNone = -1;
const storedDescriptionTopologyEpochUncertain = -2;

export interface KafkaGroupDeletionCoordinatorContext {
  readonly groups: Map<string, ConsumerGroup>;
  readonly consumerGroups: Map<string, ConsumerGroupState>;
  readonly shareGroups: Map<string, ShareGroupState>;
  readonly streamsGroups: Map<string, StreamsGroupState>;
  readonly offsets: Map<string, Map<string, Map<number, OffsetValue>>>;
  readonly pendingGroupDeletions: Map<string, Promise<void>>;
  readonly logManager: KafkaLogManager;
  readonly offsetsPartitions: () => readonly (KafkaPartitionLog | undefined)[];
  readonly streamsGroupTopologyDescriptionPlugin: KafkaStreamsGroupTopologyDescriptionPlugin | undefined;
  readonly acquireStreamsTopologyDescriptionOperation: (groupId: string) => Promise<() => void>;
  readonly clearTopologyDescriptionBackoff: (groupId: string) => void;
  readonly partitionFor: (groupId: string) => number;
  readonly isCoordinatorAvailable: (groupId: string) => boolean;
  readonly withOffsetPartitionMutation: <T>(partition: number, operation: () => Promise<T>) => Promise<T>;
  readonly refreshOffsetLogPartition: (partition: number) => Promise<void>;
  readonly appendOffsetLogBatch: (partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array) => Promise<void>;
  readonly appendStreamsGroupRecords: (partition: number, writes: readonly import('./streams-group-state.js').StreamsGroupRecordWrite[]) => Promise<boolean>;
  readonly hasCommittedOffsets: (groupId: string) => boolean;
  readonly hasPendingTransactionalOffsets: (groupId: string) => boolean;
  readonly pendingOffsetKeysForGroup: (groupId: string) => PendingOffsetKey[];
  readonly removeGroup: (group: ConsumerGroup) => void;
}

export class KafkaGroupDeletionCoordinator {
  constructor(private readonly context: KafkaGroupDeletionCoordinatorContext) {}

  async deleteGroups(groupIds: readonly string[]): Promise<readonly KafkaDeletedGroup[]> {
    const uniqueGroupIds = [...new Set(groupIds)];
    const groupLocks = new Map<string, { readonly previous: Promise<void>; readonly release: () => void }>();
    const topologyDescriptionReleases: Array<() => void> = [];
    for (const groupId of uniqueGroupIds) {
      if (groupId.length === 0) {
        continue;
      }
      const previous = this.context.pendingGroupDeletions.get(groupId) ?? Promise.resolve();
      let release = (): void => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      this.context.pendingGroupDeletions.set(groupId, previous.then(() => gate));
      groupLocks.set(groupId, { previous, release });
    }

    try {
      await Promise.all([...groupLocks.values()].map(({ previous }) => previous));
      for (const groupId of [...uniqueGroupIds].sort(compareKafkaStrings)) {
        topologyDescriptionReleases.push(
          await this.context.acquireStreamsTopologyDescriptionOperation(groupId),
        );
      }
      const groupsByPartition = new Map<number, string[]>();
      const immediateResults = new Map<string, KafkaDeletedGroup>();
      for (const groupId of uniqueGroupIds) {
        const partition = this.context.offsetsPartitions().length === 0 ? -1 : this.context.partitionFor(groupId);
        const partitionGroupIds = groupsByPartition.get(partition) ?? [];
        partitionGroupIds.push(groupId);
        groupsByPartition.set(partition, partitionGroupIds);
      }

      const partitionResults = await Promise.all([...groupsByPartition].map(([partition, partitionGroupIds]) =>
        this.context.withOffsetPartitionMutation(partition, async () => {
          try {
            return await this.deleteGroupsFromPartition(partition, partitionGroupIds);
          } catch (cause) {
            const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
            const errorMessage = cause instanceof Error ? cause.message : null;
            return partitionGroupIds.map((groupId) => ({ groupId, errorCode, errorMessage }));
          }
        })));
      for (const results of partitionResults) {
        for (const result of results) {
          immediateResults.set(result.groupId, result);
        }
      }
      return uniqueGroupIds.map((groupId) => immediateResults.get(groupId) ?? {
        groupId,
        errorCode: coordinatorNotAvailable,
      });
    } finally {
      for (const release of topologyDescriptionReleases.reverse()) {
        release();
      }
      for (const [groupId, lock] of groupLocks) {
        lock.release();
        const pending = this.context.pendingGroupDeletions.get(groupId);
        if (pending) {
          void pending.then(() => {
            if (this.context.pendingGroupDeletions.get(groupId) === pending) {
              this.context.pendingGroupDeletions.delete(groupId);
            }
          });
        }
      }
    }
  }

  private async deleteGroupsFromPartition(
    partition: number,
    groupIds: readonly string[],
  ): Promise<readonly KafkaDeletedGroup[]> {
    await this.context.refreshOffsetLogPartition(partition);
    let eligibleGroupIds: string[] = [];
    const results = new Map<string, KafkaDeletedGroup>();
    for (const groupId of groupIds) {
      if (!this.context.isCoordinatorAvailable(groupId)) {
        results.set(groupId, { groupId, errorCode: coordinatorNotAvailable });
        continue;
      }
      const group = this.context.groups.get(groupId);
      const consumerGroup = this.context.consumerGroups.get(groupId);
      const shareGroup = this.context.shareGroups.get(groupId);
      const streamsGroup = this.context.streamsGroups.get(groupId);
      if (group && group.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (consumerGroup && consumerGroup.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (shareGroup && shareGroup.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (streamsGroup && streamsGroup.members.size > 0) {
        results.set(groupId, { groupId, errorCode: nonEmptyGroup });
        continue;
      }
      if (!group && !consumerGroup && !shareGroup && !streamsGroup && !this.context.hasCommittedOffsets(groupId) &&
        !this.context.hasPendingTransactionalOffsets(groupId)) {
        results.set(groupId, { groupId, errorCode: groupIdNotFound });
        continue;
      }
      eligibleGroupIds.push(groupId);
    }
    const plugin = this.context.streamsGroupTopologyDescriptionPlugin;
    if (plugin && eligibleGroupIds.length > 0) {
      const pluginDeleteGroupIds = eligibleGroupIds.filter((groupId) => {
        const group = this.context.streamsGroups.get(groupId);
        return group !== undefined &&
          group.storedDescriptionTopologyEpoch !== storedDescriptionTopologyEpochNone;
      });
      const barrierWrites = pluginDeleteGroupIds.flatMap((groupId) => {
        const group = this.context.streamsGroups.get(groupId);
        if (!group || group.storedDescriptionTopologyEpoch === storedDescriptionTopologyEpochUncertain) {
          return [];
        }
        const next = cloneStreamsGroupState(group);
        next.storedDescriptionTopologyEpoch = storedDescriptionTopologyEpochUncertain;
        return [streamsGroupMetadataWrite(next)];
      });
      let deleteGroupIds = pluginDeleteGroupIds;
      if (barrierWrites.length > 0 && !await this.context.appendStreamsGroupRecords(partition, barrierWrites)) {
        for (const groupId of pluginDeleteGroupIds) {
          results.set(groupId, { groupId, errorCode: coordinatorNotAvailable });
        }
        deleteGroupIds = [];
      } else {
        const deleteResults = await Promise.all(deleteGroupIds.map(async (groupId) => {
          try {
            await plugin.deleteTopology(groupId);
            return { groupId, errorCode: 0 } as const;
          } catch (cause) {
            return {
              groupId,
              errorCode: groupDeletionFailed,
              errorMessage: cause instanceof Error ? cause.message : String(cause),
            } as const;
          }
        }));
        const failedDeletes = new Set<string>();
        for (const result of deleteResults) {
          if (result.errorCode !== 0) {
            failedDeletes.add(result.groupId);
            results.set(result.groupId, result);
          }
        }
        deleteGroupIds = deleteGroupIds.filter((groupId) => !failedDeletes.has(groupId));
      }
      eligibleGroupIds = eligibleGroupIds.filter((groupId) => !pluginDeleteGroupIds.includes(groupId) ||
        deleteGroupIds.includes(groupId));
    }
    if (eligibleGroupIds.length === 0) {
      return groupIds.map((groupId) => results.get(groupId) ?? { groupId, errorCode: coordinatorNotAvailable });
    }

    const offsetLog = this.context.offsetsPartitions()[partition];
    const tombstonesByKey = new Map<string, { readonly key: Uint8Array; readonly value: null }>();
    const consumerGroupTombstones = new Map<string, KafkaConsumerGroupRecordKey>();
    const shareGroupTombstones = new Map<string, KafkaShareGroupRecordKey>();
    const streamsGroupTombstones = new Map<string, KafkaStreamsGroupRecordKey>();
    for (const groupId of eligibleGroupIds) {
      const consumerGroup = this.context.consumerGroups.get(groupId);
      const shareGroup = this.context.shareGroups.get(groupId);
      const streamsGroup = this.context.streamsGroups.get(groupId);
      if (consumerGroup) {
        const addConsumerGroupTombstone = (key: KafkaConsumerGroupRecordKey): void => {
          consumerGroupTombstones.set(JSON.stringify(key), key);
        };
        for (const memberId of consumerGroup.members.keys()) {
          addConsumerGroupTombstone({ type: 'member-metadata', groupId, memberId });
          addConsumerGroupTombstone({ type: 'current-assignment', groupId, memberId });
        }
        for (const memberId of consumerGroup.targetAssignments.keys()) {
          addConsumerGroupTombstone({ type: 'target-assignment', groupId, memberId });
        }
        addConsumerGroupTombstone({ type: 'target-assignment-metadata', groupId });
        addConsumerGroupTombstone({ type: 'group-metadata', groupId });
      }
      if (shareGroup) {
        const addShareGroupTombstone = (key: KafkaShareGroupRecordKey): void => {
          shareGroupTombstones.set(JSON.stringify(key), key);
        };
        for (const memberId of shareGroup.members.keys()) {
          addShareGroupTombstone({ type: 'share-group-member-metadata', groupId, memberId });
          addShareGroupTombstone({ type: 'share-group-current-assignment', groupId, memberId });
        }
        for (const memberId of shareGroup.targetAssignments.keys()) {
          addShareGroupTombstone({ type: 'share-group-target-assignment', groupId, memberId });
        }
        addShareGroupTombstone({ type: 'share-group-target-assignment-metadata', groupId });
        addShareGroupTombstone({ type: 'share-group-state-partition-metadata', groupId });
        addShareGroupTombstone({ type: 'share-group-metadata', groupId });
      }
      if (streamsGroup) {
        const addStreamsGroupTombstone = (key: KafkaStreamsGroupRecordKey): void => {
          streamsGroupTombstones.set(JSON.stringify(key), key);
        };
        for (const memberId of streamsGroup.members.keys()) {
          addStreamsGroupTombstone({ type: 'streams-group-member-metadata', groupId, memberId });
          addStreamsGroupTombstone({ type: 'streams-group-current-assignment', groupId, memberId });
        }
        for (const memberId of streamsGroup.targetAssignments.keys()) {
          addStreamsGroupTombstone({ type: 'streams-group-target-assignment', groupId, memberId });
        }
        addStreamsGroupTombstone({ type: 'streams-group-target-assignment-metadata', groupId });
        addStreamsGroupTombstone({ type: 'streams-group-topology', groupId });
        addStreamsGroupTombstone({ type: 'streams-group-metadata', groupId });
      }
      const groupOffsets = this.context.offsets.get(groupId);
      for (const [topic, partitions] of groupOffsets ?? []) {
        for (const partitionIndex of partitions.keys()) {
          tombstonesByKey.set(offsetKeyIdentity(groupId, topic, partitionIndex), {
            key: encodeOffsetCommitKey(groupId, topic, partitionIndex),
            value: null,
          });
        }
      }
      for (const pendingOffset of this.context.pendingOffsetKeysForGroup(groupId)) {
        tombstonesByKey.set(
          offsetKeyIdentity(groupId, pendingOffset.topic, pendingOffset.partitionIndex),
          {
            key: encodeOffsetCommitKey(groupId, pendingOffset.topic, pendingOffset.partitionIndex),
            value: null,
          },
        );
      }
    }
    const tombstones = [...tombstonesByKey.values()];
    const consumerRecordTombstones = [...consumerGroupTombstones.values()]
      .sort((left, right) => Number(left.type === 'group-metadata') - Number(right.type === 'group-metadata'))
      .map((key) => ({ key: encodeConsumerGroupRecordKey(key), value: null }));
    const shareRecordTombstones = [...shareGroupTombstones.values()]
      .sort((left, right) => Number(left.type === 'share-group-metadata') - Number(right.type === 'share-group-metadata'))
      .map((key) => ({ key: encodeShareGroupRecordKey(key), value: null }));
    const streamsRecordTombstones = [...streamsGroupTombstones.values()]
      .sort((left, right) => Number(left.type === 'streams-group-metadata') - Number(right.type === 'streams-group-metadata'))
      .map((key) => ({ key: encodeStreamsGroupRecordKey(key), value: null }));
    const classicGroupRecordTombstones = eligibleGroupIds.map((groupId) => ({
      key: encodeKafkaClassicGroupMetadataKey(groupId),
      value: null,
    }));
    const recordTombstones = [
      ...tombstones.map(({ key, value }) => ({ key, value })),
      ...classicGroupRecordTombstones,
      ...consumerRecordTombstones,
      ...shareRecordTombstones,
      ...streamsRecordTombstones,
    ];
    if (recordTombstones.length > 0 && !offsetLog) {
      return groupIds.map((groupId) => results.get(groupId) ?? {
        groupId,
        errorCode: coordinatorNotAvailable,
      });
    }
    if (offsetLog && recordTombstones.length > 0) {
      const timestamp = Date.now();
      let batch: Uint8Array;
      try {
        batch = encodeRecordBatch(
          recordTombstones.map((record) => ({ ...record, timestamp })),
          this.context.logManager.maxBatchBytes,
        );
      } catch {
        return groupIds.map((groupId) => results.get(groupId) ?? { groupId, errorCode: invalidRequest });
      }
      try {
        await this.context.appendOffsetLogBatch(partition, offsetLog, batch);
      } catch (cause) {
        const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        const errorMessage = cause instanceof Error ? cause.message : null;
        return groupIds.map((groupId) => results.get(groupId) ?? {
          groupId,
          errorCode,
          errorMessage,
        });
      }
      await this.context.refreshOffsetLogPartition(partition);
    }

    for (const groupId of eligibleGroupIds) {
      this.context.offsets.delete(groupId);
      const group = this.context.groups.get(groupId);
      if (group) {
        this.context.removeGroup(group);
      }
      const consumerGroup = this.context.consumerGroups.get(groupId);
      if (consumerGroup) {
        for (const member of consumerGroup.members.values()) {
          if (member.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
        }
        this.context.consumerGroups.delete(groupId);
      }
      const shareGroup = this.context.shareGroups.get(groupId);
      if (shareGroup) {
        for (const member of shareGroup.members.values()) {
          if (member.heartbeatTimer) {
            clearTimeout(member.heartbeatTimer);
          }
        }
        this.context.shareGroups.delete(groupId);
      }
      this.context.streamsGroups.delete(groupId);
      this.context.clearTopologyDescriptionBackoff(groupId);
      results.set(groupId, { groupId, errorCode: 0 });
    }
    return groupIds.map((groupId) => results.get(groupId) ?? { groupId, errorCode: coordinatorNotAvailable });
  }
}
