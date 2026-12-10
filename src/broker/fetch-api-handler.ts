import { performance } from 'node:perf_hooks';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import {
  fencedLeaderEpoch,
  fetchSessionIdNotFound,
  kafkaStorageError,
  leaderNotAvailable,
  messageTooLarge,
  notLeaderOrFollower,
  offsetOutOfRange,
  rebootstrapRequired,
  topicAuthorizationFailed,
  unknownLeaderEpoch,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import {
  decodeFetchRequest,
  encodeFetchResponse,
  type KafkaFetchResponsePartition,
  type KafkaFetchResponseTopic,
} from '../protocol/fetch.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';

export interface KafkaFetchApiHandlerContext {
  readonly nodeId: () => number;
  readonly maxResponseBytes: () => number;
  readonly clusterResourceName: string;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly brokerMetadata: () => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
    readonly rack?: string | null;
  }[];
  readonly hasCurrentMetadataLeader: () => boolean;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly requireLogManager: () => KafkaLogManager;
  readonly fetchResponseDataBytesLimit: () => number;
  readonly fetchResponseReservationBytes: () => number;
  readonly recordFollowerFetch: (
    topic: string,
    partition: number,
    replicaId: number,
    fetchOffset: bigint,
    logStartOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ) => Promise<void>;
}

export async function fetchApiResponse(
  context: KafkaFetchApiHandlerContext,
  body: Uint8Array,
  signal: AbortSignal,
  apiVersion: number,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  const logManager = context.requireLogManager();
  const request = decodeFetchRequest(apiVersion, body);
  if (request.clusterId !== null && request.clusterId !== logManager.clusterId) {
    return encodeFetchResponse(apiVersion, [], { errorCode: rebootstrapRequired });
  }
  if (request.sessionId !== 0) {
    return encodeFetchResponse(apiVersion, [], { errorCode: fetchSessionIdNotFound });
  }
  const replicaFetch = request.replicaId >= 0;
  const replicaFetchAuthorized = !replicaFetch || context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.clusterAction,
  );
  const responseDataBytesLimit = context.fetchResponseDataBytesLimit();
  const responseReservationBytes = context.fetchResponseReservationBytes();
  const startedAt = Date.now();
  while (true) {
    if (signal.aborted) {
      return null;
    }
    await quotaContext.reserveResponseBytes?.(responseReservationBytes);
    const generation = logManager.dataGeneration;
    const topics: KafkaFetchResponseTopic[] = [];
    let totalBytes = 0;
    let hasError = false;
    let hasLeaderEndpoint = false;
    const controllerAvailable = context.hasCurrentMetadataLeader();
    for (const topic of request.topics) {
      const topicName = topic.topicId === undefined ? topic.name : logManager.getTopicName(topic.topicId) ?? null;
      const topicLogs = topicName === null ? undefined : logManager.getTopic(topicName);
      const topicMetadata = topicName === null ? [] : logManager.getTopicPartitionMetadata(topicName);
      const partitions: KafkaFetchResponsePartition[] = [];
      for (const requested of topic.partitions) {
        const metadata = topicMetadata[requested.partitionIndex];
        const partitionLog = topicLogs?.[requested.partitionIndex];
        const partitionId = requested.partitionIndex;
        let errorCode = 0;
        if (replicaFetch && !replicaFetchAuthorized) {
          errorCode = topicAuthorizationFailed;
        } else if (topicName === null) {
          errorCode = unknownTopicId;
        } else if (!replicaFetch && !context.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          topicName,
          kafkaAclOperations.read,
        )) {
          errorCode = topicAuthorizationFailed;
        } else if (!controllerAvailable) {
          errorCode = notLeaderOrFollower;
        } else if (!metadata) {
          errorCode = unknownTopicOrPartition;
        } else if (requested.currentLeaderEpoch >= 0 && requested.currentLeaderEpoch < metadata.leaderEpoch) {
          errorCode = fencedLeaderEpoch;
        } else if (requested.currentLeaderEpoch > metadata.leaderEpoch) {
          errorCode = unknownLeaderEpoch;
        } else if (metadata.leaderId < 0) {
          errorCode = leaderNotAvailable;
        } else if (metadata.leaderId !== context.nodeId()) {
          errorCode = notLeaderOrFollower;
        } else if (!partitionLog) {
          errorCode = kafkaStorageError;
        }
        if (errorCode !== 0) {
          hasError = true;
          const includeCurrentLeader = apiVersion >= 16 && metadata &&
            (errorCode === notLeaderOrFollower || errorCode === fencedLeaderEpoch);
          if (includeCurrentLeader) {
            hasLeaderEndpoint ||= metadata.leaderId >= 0;
          }
          partitions.push({
            partitionIndex: partitionId,
            errorCode: apiVersion <= 5 && errorCode === kafkaStorageError ? notLeaderOrFollower : errorCode,
            highWatermark: 0n,
            lastStableOffset: -1n,
            logStartOffset: -1n,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
            ...(includeCurrentLeader
              ? { currentLeader: { leaderId: metadata.leaderId, leaderEpoch: metadata.leaderEpoch } }
              : {}),
          });
          continue;
        }
        const currentMetadata = metadata as NonNullable<typeof metadata>;
        const currentLog = partitionLog as NonNullable<typeof partitionLog>;
        if (replicaFetch && (!currentMetadata.replicas.includes(request.replicaId) || request.replicaId === context.nodeId())) {
          hasError = true;
          partitions.push({
            partitionIndex: partitionId,
            errorCode: notLeaderOrFollower,
            highWatermark: currentLog.highWatermark,
            lastStableOffset: currentLog.lastStableOffset,
            logStartOffset: currentLog.logStartOffset,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
          });
          continue;
        }
        if (requested.fetchOffset > currentLog.logEndOffset ||
          requested.fetchOffset < currentLog.logStartOffset) {
          hasError = true;
          partitions.push({
            partitionIndex: partitionId,
            errorCode: offsetOutOfRange,
            highWatermark: currentLog.highWatermark,
            lastStableOffset: currentLog.lastStableOffset,
            logStartOffset: currentLog.logStartOffset,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
          });
          continue;
        }
        const divergingEpoch = apiVersion >= 12 && requested.lastFetchedEpoch >= 0
          ? currentLog.validateOffsetAndEpoch(requested.fetchOffset, requested.lastFetchedEpoch)
          : undefined;
        if (divergingEpoch) {
          hasError = true;
          partitions.push({
            partitionIndex: partitionId,
            errorCode: 0,
            highWatermark: currentLog.highWatermark,
            lastStableOffset: currentLog.lastStableOffset,
            logStartOffset: currentLog.logStartOffset,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
            divergingEpoch,
          });
          continue;
        }
        if (replicaFetch) {
          await context.recordFollowerFetch(
            topicName ?? '',
            partitionId,
            request.replicaId,
            requested.fetchOffset,
            requested.logStartOffset,
            currentMetadata,
            currentLog,
            logManager,
          );
        }
        const remainingMaxBytes = Math.max(
          0,
          Math.min(request.maxBytes, responseDataBytesLimit) - totalBytes,
        );
        const result = totalBytes > 0 && remainingMaxBytes === 0
          ? {
            records: null,
            highWatermark: currentLog.highWatermark,
            lastStableOffset: currentLog.lastStableOffset,
            logStartOffset: currentLog.logStartOffset,
            abortedTransactions: request.isolationLevel === 1 ? [] : null,
          }
          : await currentLog.fetch(
            requested.fetchOffset,
            Math.min(requested.maxBytes, remainingMaxBytes),
            totalBytes === 0,
            request.isolationLevel,
            replicaFetch ? currentLog.logEndOffset : currentLog.highWatermark,
            responseDataBytesLimit,
          );
        if ('oversizedBatch' in result && result.oversizedBatch) {
          hasError = true;
          partitions.push({
            partitionIndex: partitionId,
            errorCode: messageTooLarge,
            highWatermark: currentLog.highWatermark,
            lastStableOffset: currentLog.lastStableOffset,
            logStartOffset: currentLog.logStartOffset,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
          });
          continue;
        }
        totalBytes += result.records?.byteLength ?? 0;
        partitions.push({
          partitionIndex: partitionId,
          errorCode: 0,
          highWatermark: result.highWatermark,
          lastStableOffset: result.lastStableOffset,
          logStartOffset: result.logStartOffset,
          abortedTransactions: result.abortedTransactions,
          preferredReadReplica: -1,
          records: result.records,
        });
      }
      topics.push({
        name: topicName,
        ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
        partitions,
      });
    }
    const remainingWaitMs = request.maxWaitMs - (Date.now() - startedAt);
    if (totalBytes >= request.minBytes || remainingWaitMs <= 0 || hasError) {
      if (!replicaFetch) {
        quotaContext.throttleTimeMs = Math.max(
          quotaContext.throttleTimeMs,
          context.clientQuotaManager.recordConsumerBytes(principal, clientId, totalBytes),
        );
      }
      return encodeFetchResponse(apiVersion, topics, {
        throttleTimeMs: quotaContext.throttleTimeMs,
        ...(apiVersion >= 16 && hasLeaderEndpoint ? { nodeEndpoints: context.brokerMetadata() } : {}),
      });
    }
    const waitStartedAt = performance.now();
    quotaContext.releaseResponseBytes?.(responseReservationBytes);
    topics.length = 0;
    try {
      await logManager.waitForDataAfter(generation, remainingWaitMs, signal);
    } finally {
      quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
    }
  }
}
