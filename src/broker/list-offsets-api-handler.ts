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
  type KafkaListOffsetsRequest,
  type KafkaListOffsetsRequestPartition,
  type KafkaListOffsetsPartitionResponse,
  type KafkaListOffsetsTopicResponse,
} from '../protocol/list-offsets.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';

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

interface ListOffsetsMatch {
  readonly timestamp: bigint;
  readonly offset: bigint;
  readonly leaderEpoch?: number;
}

type ListOffsetsPartitionRoute =
  | { readonly errorCode: number }
  | { readonly metadata: KafkaTopicPartitionMetadata; readonly log: KafkaPartitionLog };

function listOffsetsErrorResponse(partitionIndex: number, errorCode: number): KafkaListOffsetsPartitionResponse {
  return { partitionIndex, errorCode, timestamp: -1n, offset: -1n };
}

function partitionCountsForListOffsets(request: KafkaListOffsetsRequest): Map<string, number> {
  const counts = new Map<string, number>();
  for (const topic of request.topics) {
    for (const partition of topic.partitions) {
      const key = JSON.stringify([topic.name, partition.partitionIndex]);
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
  }
  return counts;
}

function routeListOffsetsPartition(
  context: KafkaListOffsetsApiContext,
  apiVersion: number,
  topicName: string,
  partitionIndex: number,
  metadata: KafkaTopicPartitionMetadata | undefined,
  log: KafkaPartitionLog | undefined,
  principal: string,
  clientHost: string,
): ListOffsetsPartitionRoute {
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    topicName,
    kafkaAclOperations.describe,
  )) {
    return { errorCode: topicAuthorizationFailed };
  }
  if (!metadata) {
    return { errorCode: unknownTopicOrPartition };
  }
  if (metadata.leaderId < 0) {
    return { errorCode: apiVersion >= 5 ? offsetNotAvailable : leaderNotAvailable };
  }
  if (metadata.leaderId !== context.nodeId) {
    return { errorCode: notLeaderOrFollower };
  }
  if (!log) {
    return { errorCode: kafkaStorageError };
  }
  return { metadata, log };
}

function listOffsetsLeaderEpochError(
  apiVersion: number,
  requestedLeaderEpoch: number,
  leaderEpoch: number,
): number | null {
  if (apiVersion < 4 || requestedLeaderEpoch < 0) {
    return null;
  }
  if (requestedLeaderEpoch < leaderEpoch) {
    return fencedLeaderEpoch;
  }
  if (requestedLeaderEpoch > leaderEpoch) {
    return unknownLeaderEpoch;
  }
  return null;
}

function listOffsetsMaxFetchableOffset(
  request: KafkaListOffsetsRequest,
  isolationLevel: 0 | 1,
  log: KafkaPartitionLog,
): bigint {
  if ((request.replicaId ?? -1) !== -1) {
    return log.logEndOffset;
  }
  return isolationLevel === 1 ? log.lastStableOffset : log.highWatermark;
}

async function findListOffsetsMatch(
  apiVersion: number,
  request: KafkaListOffsetsRequest,
  partition: KafkaListOffsetsRequestPartition,
  isolationLevel: 0 | 1,
  log: KafkaPartitionLog,
  leaderEpoch: number,
): Promise<ListOffsetsMatch | null> {
  const maxFetchableOffset = listOffsetsMaxFetchableOffset(request, isolationLevel, log);
  if (partition.timestamp === listOffsetsEarliestTimestamp ||
    (partition.timestamp === listOffsetsEarliestLocalTimestamp && apiVersion >= 8)) {
    const offset = log.logStartOffset;
    const earliestLeaderEpoch = log.leaderEpochForOffset(offset);
    return {
      timestamp: -1n,
      offset,
      ...(earliestLeaderEpoch === undefined ? {} : { leaderEpoch: earliestLeaderEpoch }),
    };
  }
  if (partition.timestamp === listOffsetsLatestTimestamp) {
    return { timestamp: -1n, offset: maxFetchableOffset, leaderEpoch };
  }
  if (partition.timestamp === listOffsetsMaxTimestamp && apiVersion >= 7) {
    const match = await log.findOffsetByMaxTimestamp();
    return match && match.offset < maxFetchableOffset ? match : null;
  }
  if (partition.timestamp === listOffsetsLatestTieredTimestamp && apiVersion >= 9 ||
    partition.timestamp === listOffsetsEarliestPendingUploadTimestamp && apiVersion >= 11) {
    // Return an unknown offset when remote storage is not configured.
    return null;
  }
  if (partition.timestamp >= 0n) {
    return log.findOffsetByTimestamp(partition.timestamp, maxFetchableOffset);
  }
  return null;
}

async function resolveListOffsetsPartition(
  context: KafkaListOffsetsApiContext,
  apiVersion: number,
  request: KafkaListOffsetsRequest,
  topicName: string,
  partition: KafkaListOffsetsRequestPartition,
  isolationLevel: 0 | 1,
  principal: string,
  clientHost: string,
): Promise<KafkaListOffsetsPartitionResponse> {
  if (isUnsupportedListOffsetsTimestamp(apiVersion, partition.timestamp)) {
    return listOffsetsErrorResponse(partition.partitionIndex, unsupportedVersion);
  }
  const metadata = context.logManager.getTopicPartitionMetadata(topicName)[partition.partitionIndex];
  const log = context.logManager.getTopic(topicName)?.[partition.partitionIndex];
  const route = routeListOffsetsPartition(
    context,
    apiVersion,
    topicName,
    partition.partitionIndex,
    metadata,
    log,
    principal,
    clientHost,
  );
  if ('errorCode' in route) {
    return listOffsetsErrorResponse(partition.partitionIndex, route.errorCode);
  }
  const leaderEpoch = route.metadata.leaderEpoch ?? -1;
  const epochError = listOffsetsLeaderEpochError(apiVersion, partition.currentLeaderEpoch ?? -1, leaderEpoch);
  if (epochError !== null) {
    return listOffsetsErrorResponse(partition.partitionIndex, epochError);
  }
  const match = await findListOffsetsMatch(apiVersion, request, partition, isolationLevel, route.log, leaderEpoch);
  if (partition.timestamp < 0n && match === null &&
    partition.timestamp !== listOffsetsMaxTimestamp &&
    partition.timestamp !== listOffsetsLatestTieredTimestamp &&
    partition.timestamp !== listOffsetsEarliestPendingUploadTimestamp) {
    return listOffsetsErrorResponse(partition.partitionIndex, invalidRequest);
  }
  return {
    partitionIndex: partition.partitionIndex,
    errorCode: 0,
    timestamp: match?.timestamp ?? -1n,
    offset: match?.offset ?? -1n,
    ...(match?.leaderEpoch === undefined ? {} : { leaderEpoch: match.leaderEpoch }),
  };
}

export async function listOffsetsApiResponse(
  context: KafkaListOffsetsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeListOffsetsRequest(apiVersion, body);
  const partitionCounts = partitionCountsForListOffsets(request);
  const responsePartitions = new Map<string, KafkaListOffsetsPartitionResponse[]>();
  const reportedDuplicates = new Set<string>();
  const isolationLevel = request.isolationLevel ?? 0;
  for (const topic of request.topics) {
    let partitions = responsePartitions.get(topic.name);
    if (!partitions) {
      partitions = [];
      responsePartitions.set(topic.name, partitions);
    }
    for (const partition of topic.partitions) {
      const key = JSON.stringify([topic.name, partition.partitionIndex]);
      if ((partitionCounts.get(key) ?? 0) > 1) {
        if (!reportedDuplicates.has(key)) {
          partitions.push(listOffsetsErrorResponse(partition.partitionIndex, invalidRequest));
          reportedDuplicates.add(key);
        }
        continue;
      }
      partitions.push(await resolveListOffsetsPartition(
        context,
        apiVersion,
        request,
        topic.name,
        partition,
        isolationLevel,
        principal,
        clientHost,
      ));
    }
  }
  const topics: KafkaListOffsetsTopicResponse[] = [...responsePartitions].map(([name, partitions]) => ({
    name,
    partitions,
  }));
  return encodeListOffsetsResponse(apiVersion, { topics, throttleTimeMs: 0 });
}
