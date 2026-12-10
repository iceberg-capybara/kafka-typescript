import { coordinatorNotAvailable, groupAuthorizationFailed, invalidGroupId, topicAuthorizationFailed, unknownTopicOrPartition } from '../protocol/error-codes.js';
import {
  encodeDescribeShareGroupOffsetsResponse,
  type KafkaDescribeShareGroupOffsetsRequestGroup,
  type KafkaDescribeShareGroupOffsetsResponseGroup,
  type KafkaDescribeShareGroupOffsetsResponsePartition,
  type KafkaDescribeShareGroupOffsetsResponseTopic,
} from '../protocol/share-offsets.js';
import {
  kafkaAclOperations,
  kafkaAclResourceTypes,
} from './acl-authorizer.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaShareStateSummaryRequest, KafkaShareStateSummaryResponse } from '../protocol/share-state.js';

export interface KafkaShareGroupPartitionOffsetRequest {
  readonly topicName: string;
  readonly partitionIndex: number;
  readonly leaderEpoch: number;
}

export interface KafkaShareGroupPartitionOffsetResult {
  readonly errorCode: number;
  readonly offset: bigint;
}

export interface KafkaShareGroupOffsetsApiContext {
  readonly zeroTopicId: string;
  readonly logManager: KafkaLogManager;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly shareGroupInitializedPartitions: (groupId: string) => readonly {
    readonly topicId: string;
    readonly partitions: readonly number[];
  }[];
  readonly readStateSummary: (
    groupId: string,
    topics: KafkaShareStateSummaryRequest['topics'],
  ) => Promise<KafkaShareStateSummaryResponse>;
  readonly latestShareGroupPartitionOffsets: (
    requests: readonly KafkaShareGroupPartitionOffsetRequest[],
  ) => Promise<ReadonlyMap<string, KafkaShareGroupPartitionOffsetResult>>;
}

export function shareOffsetIdentityKey(topicId: string, partitionIndex: number): string {
  return topicId + '\u0000' + String(partitionIndex);
}

export async function describeShareGroupOffsetsApiResponse(
  context: KafkaShareGroupOffsetsApiContext,
  apiVersion: number,
  groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[],
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const { logManager } = context;
  const responseGroups = await Promise.all(groups.map(async (group): Promise<KafkaDescribeShareGroupOffsetsResponseGroup> => {
    if (group.groupId.length === 0) {
      return { groupId: group.groupId, topics: [], errorCode: invalidGroupId, errorMessage: null };
    }
    if (!context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.group,
      group.groupId,
      kafkaAclOperations.describe,
    )) {
      return {
        groupId: group.groupId,
        topics: [],
        errorCode: groupAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe this share group.',
      };
    }

    const requestedTopics = group.topics === null
      ? context.shareGroupInitializedPartitions(group.groupId)
        .flatMap((topic) => {
          const topicName = logManager.getTopicName(topic.topicId);
          return topicName === undefined
            ? []
            : [{ topicName, topicId: topic.topicId, partitionIndexes: topic.partitions }];
        })
      : group.topics.map((topic) => ({
        topicName: topic.topicName,
        topicId: logManager.getTopicId(topic.topicName) ?? context.zeroTopicId,
        partitionIndexes: topic.partitions.map((partition) => partition.partitionIndex),
      }));

    const plans = requestedTopics.map((topic) => {
      const authorized = context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.topicName,
        kafkaAclOperations.describe,
      );
      const topicExists = topic.topicId !== context.zeroTopicId;
      const metadata = topicExists ? logManager.getTopicPartitionMetadata(topic.topicName) : [];
      const validPartitions: { partitionIndex: number; leaderEpoch: number }[] = [];
      const invalidPartitions = new Map<number, KafkaDescribeShareGroupOffsetsResponsePartition>();
      if (authorized && topicExists) {
        for (const partitionIndex of topic.partitionIndexes) {
          const partitionMetadata = metadata[partitionIndex];
          if (!partitionMetadata || partitionIndex < 0) {
            invalidPartitions.set(partitionIndex, {
              partitionIndex,
              startOffset: -1n,
              leaderEpoch: 0,
              errorCode: unknownTopicOrPartition,
              errorMessage: null,
              ...(apiVersion >= 1 ? { lag: -1n } : {}),
            });
            continue;
          }
          validPartitions.push({ partitionIndex, leaderEpoch: partitionMetadata.leaderEpoch });
        }
      }
      return {
        topicName: topic.topicName,
        topicId: topic.topicId,
        partitionIndexes: topic.partitionIndexes,
        authorized,
        topicExists,
        validPartitions,
        invalidPartitions,
      };
    });

    const summaryTopics = plans.flatMap((plan) => plan.authorized && plan.topicExists && plan.validPartitions.length > 0
      ? [{
        topicId: plan.topicId,
        partitions: plan.validPartitions.map(({ partitionIndex, leaderEpoch }) => ({
          partition: partitionIndex,
          leaderEpoch,
        })),
      }]
      : []);
    const summary = summaryTopics.length === 0
      ? { results: [] }
      : await context.readStateSummary(group.groupId, summaryTopics);
    const summaryByIdentity = new Map<string, KafkaShareStateSummaryResponse['results'][number]['partitions'][number]>();
    for (const topic of summary.results) {
      for (const partition of topic.partitions) {
        summaryByIdentity.set(shareOffsetIdentityKey(topic.topicId, partition.partition), partition);
      }
    }

    const latestOffsetRequests: KafkaShareGroupPartitionOffsetRequest[] = [];
    if (apiVersion >= 1) {
      for (const topic of summary.results) {
        const topicName = logManager.getTopicName(topic.topicId);
        if (!topicName) {
          continue;
        }
        for (const partition of topic.partitions) {
          if (partition.errorCode === 0 && partition.startOffset !== -1n &&
            partition.deliveryCompleteCount !== -1) {
            latestOffsetRequests.push({
              topicName,
              partitionIndex: partition.partition,
              leaderEpoch: partition.leaderEpoch,
            });
          }
        }
      }
    }
    const latestOffsets = apiVersion >= 1
      ? await context.latestShareGroupPartitionOffsets(latestOffsetRequests)
      : new Map<string, KafkaShareGroupPartitionOffsetResult>();

    const responseTopics: KafkaDescribeShareGroupOffsetsResponseTopic[] = plans.map((plan) => ({
      topicName: plan.topicName,
      topicId: plan.topicId,
      partitions: plan.partitionIndexes.map((partitionIndex) => {
        if (!plan.authorized) {
          return {
            partitionIndex,
            startOffset: -1n,
            leaderEpoch: 0,
            errorCode: topicAuthorizationFailed,
            errorMessage: null,
            ...(apiVersion >= 1 ? { lag: -1n } : {}),
          };
        }
        if (!plan.topicExists) {
          return {
            partitionIndex,
            startOffset: -1n,
            leaderEpoch: 0,
            errorCode: 0,
            errorMessage: null,
            ...(apiVersion >= 1 ? { lag: -1n } : {}),
          };
        }
        const invalid = plan.invalidPartitions.get(partitionIndex);
        if (invalid) {
          return invalid;
        }
        const state = summaryByIdentity.get(shareOffsetIdentityKey(plan.topicId, partitionIndex));
        if (!state) {
          return {
            partitionIndex,
            startOffset: -1n,
            leaderEpoch: 0,
            errorCode: coordinatorNotAvailable,
            errorMessage: null,
            ...(apiVersion >= 1 ? { lag: -1n } : {}),
          };
        }
        if (state.errorCode !== 0) {
          return {
            partitionIndex,
            startOffset: -1n,
            leaderEpoch: 0,
            errorCode: state.errorCode,
            errorMessage: state.errorMessage,
            ...(apiVersion >= 1 ? { lag: -1n } : {}),
          };
        }
        if (apiVersion < 1 || state.startOffset === -1n || state.deliveryCompleteCount === -1) {
          return {
            partitionIndex,
            startOffset: state.startOffset,
            leaderEpoch: state.leaderEpoch,
            errorCode: 0,
            errorMessage: null,
            ...(apiVersion >= 1 ? { lag: -1n } : {}),
          };
        }
        const latest = latestOffsets.get(shareOffsetIdentityKey(plan.topicId, partitionIndex));
        if (!latest || latest.errorCode !== 0) {
          return {
            partitionIndex,
            startOffset: -1n,
            leaderEpoch: 0,
            errorCode: latest?.errorCode ?? coordinatorNotAvailable,
            errorMessage: null,
            lag: -1n,
          };
        }
        return {
          partitionIndex,
          startOffset: state.startOffset,
          leaderEpoch: state.leaderEpoch,
          errorCode: 0,
          errorMessage: null,
          lag: latest.offset - state.startOffset - BigInt(state.deliveryCompleteCount),
        };
      }),
    }));
    return { groupId: group.groupId, topics: responseTopics, errorCode: 0, errorMessage: null };
  }));
  return encodeDescribeShareGroupOffsetsResponse(apiVersion, { throttleTimeMs: 0, groups: responseGroups });
}
