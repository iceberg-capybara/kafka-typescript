import {
  fencedLeaderEpoch,
  invalidRequest,
  kafkaStorageError,
  leaderNotAvailable,
  notLeaderOrFollower,
  offsetNotAvailable,
  topicAuthorizationFailed,
  unknownLeaderEpoch,
  unknownTopicOrPartition,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import {
  decodeListOffsetsRequest,
  encodeListOffsetsResponse,
  listOffsetsEarliestLocalTimestamp,
  listOffsetsEarliestPendingUploadTimestamp,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTieredTimestamp,
  listOffsetsLatestTimestamp,
  listOffsetsMaxTimestamp,
  type KafkaListOffsetsPartitionResponse,
  type KafkaListOffsetsTopicResponse,
} from '../protocol/list-offsets.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

export interface KafkaListOffsetsApiContext {
  readonly nodeId: number;
  readonly logManager: KafkaLogManager;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
}

const listOffsetsTimestampMinVersions = new Map<bigint, number>([
  [listOffsetsEarliestTimestamp, 1],
  [listOffsetsLatestTimestamp, 1],
  [listOffsetsMaxTimestamp, 7],
  [listOffsetsEarliestLocalTimestamp, 8],
  [listOffsetsLatestTieredTimestamp, 9],
  [listOffsetsEarliestPendingUploadTimestamp, 11],
]);

function isUnsupportedListOffsetsTimestamp(apiVersion: number, timestamp: bigint): boolean {
  if (timestamp >= 0n) {
    return false;
  }
  const minimumVersion = listOffsetsTimestampMinVersions.get(timestamp);
  return minimumVersion === undefined || apiVersion < minimumVersion;
}

export async function listOffsetsApiResponse(
  context: KafkaListOffsetsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const { logManager } = context;
  const request = decodeListOffsetsRequest(apiVersion, body);
  const partitionCounts = new Map<string, number>();
  const partitionKey = (topic: string, partition: number): string => JSON.stringify([topic, partition]);
  for (const topic of request.topics) {
    for (const partition of topic.partitions) {
      const key = partitionKey(topic.name, partition.partitionIndex);
      partitionCounts.set(key, (partitionCounts.get(key) ?? 0) + 1);
    }
  }
  const responsePartitions = new Map<string, KafkaListOffsetsPartitionResponse[]>();
  const reportedDuplicates = new Set<string>();
  const isolationLevel = request.isolationLevel ?? 0;
  for (const topic of request.topics) {
    const topicLogs = logManager.getTopic(topic.name);
    const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
    let partitions = responsePartitions.get(topic.name);
    if (!partitions) {
      partitions = [];
      responsePartitions.set(topic.name, partitions);
    }
    for (const partition of topic.partitions) {
      const key = partitionKey(topic.name, partition.partitionIndex);
      if ((partitionCounts.get(key) ?? 0) > 1) {
        if (!reportedDuplicates.has(key)) {
          partitions.push({
            partitionIndex: partition.partitionIndex,
            errorCode: invalidRequest,
            timestamp: -1n,
            offset: -1n,
          });
          reportedDuplicates.add(key);
        }
        continue;
      }
      if (isUnsupportedListOffsetsTimestamp(apiVersion, partition.timestamp)) {
        partitions.push({
          partitionIndex: partition.partitionIndex,
          errorCode: unsupportedVersion,
          timestamp: -1n,
          offset: -1n,
        });
        continue;
      }
      const metadata = topicMetadata[partition.partitionIndex];
      const log = topicLogs?.[partition.partitionIndex];
      const errorResponse = (errorCode: number): KafkaListOffsetsPartitionResponse => ({
        partitionIndex: partition.partitionIndex,
        errorCode,
        timestamp: -1n,
        offset: -1n,
      });
      if (!context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.name,
        kafkaAclOperations.describe,
      )) {
        partitions.push(errorResponse(topicAuthorizationFailed));
        continue;
      }
      if (!metadata || metadata.leaderId < 0 || metadata.leaderId !== context.nodeId || !log) {
        const errorCode = !metadata
            ? unknownTopicOrPartition
            : metadata.leaderId < 0
              ? apiVersion >= 5 ? offsetNotAvailable : leaderNotAvailable
              : metadata.leaderId !== context.nodeId
                ? notLeaderOrFollower
                : kafkaStorageError;
        partitions.push(errorResponse(errorCode));
        continue;
      }
      const leaderEpoch = metadata.leaderEpoch ?? -1;
      const requestedLeaderEpoch = partition.currentLeaderEpoch ?? -1;
      if (apiVersion >= 4 && requestedLeaderEpoch >= 0 && requestedLeaderEpoch < leaderEpoch) {
        partitions.push(errorResponse(fencedLeaderEpoch));
        continue;
      }
      if (apiVersion >= 4 && requestedLeaderEpoch > leaderEpoch) {
        partitions.push(errorResponse(unknownLeaderEpoch));
        continue;
      }
      const isClientRequest = (request.replicaId ?? -1) === -1;
      const maxFetchableOffset = isClientRequest
        ? isolationLevel === 1 ? log.lastStableOffset : log.highWatermark
        : log.logEndOffset;
      let match: {
        readonly timestamp: bigint;
        readonly offset: bigint;
        readonly leaderEpoch?: number;
      } | null;
      if (partition.timestamp === listOffsetsEarliestTimestamp) {
        const earliestLeaderEpoch = log.leaderEpochForOffset(log.logStartOffset);
        match = {
          timestamp: -1n,
          offset: log.logStartOffset,
          ...(earliestLeaderEpoch === undefined ? {} : { leaderEpoch: earliestLeaderEpoch }),
        };
      } else if (partition.timestamp === listOffsetsLatestTimestamp) {
        match = {
          timestamp: -1n,
          offset: maxFetchableOffset,
          leaderEpoch,
        };
      } else if (partition.timestamp === listOffsetsMaxTimestamp && apiVersion >= 7) {
        match = await log.findOffsetByMaxTimestamp();
        if (match && match.offset >= maxFetchableOffset) {
          match = null;
        }
      } else if (partition.timestamp === listOffsetsEarliestLocalTimestamp && apiVersion >= 8) {
        const localStartLeaderEpoch = log.leaderEpochForOffset(log.logStartOffset);
        match = {
          timestamp: -1n,
          offset: log.logStartOffset,
          ...(localStartLeaderEpoch === undefined ? {} : { leaderEpoch: localStartLeaderEpoch }),
        };
      } else if ((partition.timestamp === listOffsetsLatestTieredTimestamp && apiVersion >= 9) ||
        (partition.timestamp === listOffsetsEarliestPendingUploadTimestamp && apiVersion >= 11)) {
        // Return an unknown offset when remote storage is not configured.
        match = null;
      } else if (partition.timestamp >= 0n) {
        match = await log.findOffsetByTimestamp(partition.timestamp, maxFetchableOffset);
      } else {
        partitions.push(errorResponse(invalidRequest));
        continue;
      }
      partitions.push({
        partitionIndex: partition.partitionIndex,
        errorCode: 0,
        timestamp: match?.timestamp ?? -1n,
        offset: match?.offset ?? -1n,
        ...(match?.leaderEpoch === undefined ? {} : { leaderEpoch: match.leaderEpoch }),
      });
    }
  }
  const topics: KafkaListOffsetsTopicResponse[] = [...responsePartitions].map(([name, partitions]) => ({
    name,
    partitions,
  }));
  return encodeListOffsetsResponse(apiVersion, { topics, throttleTimeMs: 0 });
}
