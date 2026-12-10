import { KafkaCorruptMessageError, KafkaMetadataCommitTimeoutError, KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import {
  corruptMessage,
  invalidRecord,
  invalidTopic,
  kafkaStorageError,
  leaderNotAvailable,
  notEnoughReplicas,
  notEnoughReplicasAfterAppend,
  notLeaderOrFollower,
  requestTimedOut,
  topicAuthorizationFailed,
  transactionalIdAuthorizationFailed,
  unknownTopicId,
  unknownTopicOrPartition,
  duplicateSequenceNumber,
} from '../protocol/error-codes.js';
import {
  decodeProduceRequest,
  encodeProduceResponse,
  type KafkaProducePartitionResponse,
  type KafkaProduceTopicResponse,
} from '../protocol/produce.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';

const maxConcurrentProducePartitions = 16;
export const internalOffsetsTopic = '__consumer_offsets';

export interface KafkaProduceApiHandlerContext {
  readonly nodeId: () => number;
  readonly autoCreateTopics: () => boolean;
  readonly defaultPartitions: () => number;
  readonly minInSyncReplicas: () => number;
  readonly clusterResourceName: string;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly brokerMetadata: () => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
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
  readonly requireTransactionManager: () => KafkaTransactionManager;
  readonly ensureTransactionPartition?: (
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
  ) => Promise<number>;
  readonly refreshInSyncReplicas: (
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ) => Promise<void>;
  readonly waitForHighWatermark: (
    logManager: KafkaLogManager,
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal: AbortSignal,
  ) => Promise<boolean>;
}

export async function produceApiResponse(
  context: KafkaProduceApiHandlerContext,
  apiVersion: number,
  body: Uint8Array,
  signal: AbortSignal,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  const logManager = context.requireLogManager();
  const request = decodeProduceRequest(apiVersion, body);
  const transactionalId = request.transactionalId ?? null;
  const transactionalIdAuthorized = transactionalId === null || context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.transactionalId,
    transactionalId,
    kafkaAclOperations.write,
  );
  const deadline = Date.now() + request.timeoutMs;
  const topics: KafkaProduceTopicResponse[] = [];
  const leaderIds = new Set<number>();
  let producedBytes = 0;
  const partitionFailure = (
    partitionIndex: number,
    errorCode: number,
    metadata?: KafkaTopicPartitionMetadata,
    partitionLog?: KafkaPartitionLog,
  ): KafkaProducePartitionResponse => {
    const currentLeader = apiVersion >= 10 && errorCode === notLeaderOrFollower && metadata !== undefined
      ? { leaderId: metadata.leaderId, leaderEpoch: metadata.leaderEpoch ?? -1 }
      : undefined;
    if (currentLeader && currentLeader.leaderId >= 0) {
      leaderIds.add(currentLeader.leaderId);
    }
    return {
      partitionIndex,
      errorCode,
      baseOffset: -1n,
      logAppendTimeMs: -1n,
      logStartOffset: partitionLog?.logStartOffset ?? -1n,
      ...(currentLeader === undefined ? {} : { currentLeader }),
    };
  };
  for (const topic of request.topics) {
    const topicName = apiVersion >= 13
      ? logManager.getTopicName(topic.topicId ?? '') ?? null
      : topic.name;
    if (topicName === null) {
      topics.push({
        name: null,
        ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
        partitions: topic.partitions.map(({ partitionIndex }) =>
          partitionFailure(partitionIndex, unknownTopicId)),
      });
      continue;
    }
    const topicId = logManager.getTopicId(topicName) ?? topic.topicId;
    if (topicName === internalOffsetsTopic) {
      topics.push({
        name: topicName,
        ...(apiVersion >= 13 ? { topicId } : {}),
        partitions: topic.partitions.map(({ partitionIndex }) => partitionFailure(partitionIndex, invalidTopic)),
      });
      continue;
    }
    const topicAuthorized = context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      topicName,
      kafkaAclOperations.write,
    );
    if (!transactionalIdAuthorized || !topicAuthorized) {
      topics.push({
        name: topicName,
        ...(apiVersion >= 13 ? { topicId } : {}),
        partitions: topic.partitions.map(({ partitionIndex }) => partitionFailure(
          partitionIndex,
          transactionalIdAuthorized ? topicAuthorizationFailed : transactionalIdAuthorizationFailed,
        )),
      });
      continue;
    }
    let topicLogs = logManager.getTopic(topicName);
    let topicError = unknownTopicOrPartition;
    if (!topicLogs && context.autoCreateTopics() && context.hasCurrentMetadataLeader()) {
      const canCreateTopic = context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.clusterResourceName,
        kafkaAclOperations.create,
      ) || context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topicName,
        kafkaAclOperations.create,
      );
      if (!canCreateTopic) {
        topics.push({
          name: topicName,
          ...(apiVersion >= 13 ? { topicId } : {}),
          partitions: topic.partitions.map(({ partitionIndex }) =>
            partitionFailure(partitionIndex, topicAuthorizationFailed)),
        });
        continue;
      }
      const quotaResult = context.clientQuotaManager.recordControllerMutation(
        principal,
        clientId,
        context.defaultPartitions(),
        false,
      );
      quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
      try {
        const remainingTimeoutMs = Math.max(0, deadline - Date.now());
        topicLogs = await logManager.ensureTopic(topicName, context.defaultPartitions(), remainingTimeoutMs);
      } catch (cause) {
        if (!(cause instanceof KafkaMetadataCommitTimeoutError)) {
          throw cause;
        }
        topicError = requestTimedOut;
      }
    }
    const topicMetadata = logManager.getTopicPartitionMetadata(topicName);
    const processPartition = async (requested: (typeof topic.partitions)[number]) => {
      let partitionMetadata = topicMetadata[requested.partitionIndex];
      const partitionLog = topicLogs?.[requested.partitionIndex];
      if (!context.hasCurrentMetadataLeader() || !partitionMetadata || partitionMetadata.leaderId < 0 ||
        partitionMetadata.leaderId !== context.nodeId() || !partitionLog) {
        const errorCode = !context.hasCurrentMetadataLeader()
            ? notLeaderOrFollower
            : !partitionMetadata
            ? topicError
            : partitionMetadata.leaderId < 0
              ? leaderNotAvailable
              : partitionMetadata.leaderId !== context.nodeId()
                ? notLeaderOrFollower
                : leaderNotAvailable;
        return partitionFailure(requested.partitionIndex, errorCode, partitionMetadata, partitionLog);
      }
      if (requested.recordSet === null || requested.recordSet === undefined) {
        return partitionFailure(requested.partitionIndex, invalidRecord, partitionMetadata, partitionLog);
      }
      try {
        await context.refreshInSyncReplicas(
          topicName,
          requested.partitionIndex,
          partitionMetadata,
          partitionLog,
          logManager,
        );
        partitionMetadata = logManager.getTopicPartitionMetadata(topicName)[requested.partitionIndex] ?? partitionMetadata;
        if (!context.hasCurrentMetadataLeader() || partitionMetadata.leaderId !== context.nodeId()) {
          return partitionFailure(
            requested.partitionIndex,
            notLeaderOrFollower,
            partitionMetadata,
            partitionLog,
          );
        }
        const configuredMinimumIsr = Number(logManager.getTopicConfigValues(topicName)
          .get('min.insync.replicas') ?? context.minInSyncReplicas());
        const minimumIsr = Math.min(configuredMinimumIsr, partitionMetadata.replicas.length);
        if (request.acks === -1 && partitionMetadata.isr.length < minimumIsr) {
          return partitionFailure(
            requested.partitionIndex,
            notEnoughReplicas,
            partitionMetadata,
            partitionLog,
          );
        }
        const recordSet = requested.recordSet;
        if (recordSet === null || recordSet === undefined) {
          return partitionFailure(requested.partitionIndex, invalidRecord, partitionMetadata, partitionLog);
        }
        const implicitTransactionPartitionRegistration = transactionalId !== null && apiVersion >= 12 &&
          logManager.getFeatureLevel('transaction.version') >= 2
          ? async (producerId: bigint, producerEpoch: number): Promise<void> => {
            const errorCode = context.ensureTransactionPartition
              ? await context.ensureTransactionPartition(
                transactionalId,
                producerId,
                producerEpoch,
                topicName,
                requested.partitionIndex,
              )
              : await context.requireTransactionManager().addPartitions(
                transactionalId,
                producerId,
                producerEpoch,
                [{ topic: topicName, partition: requested.partitionIndex }],
              );
            if (errorCode !== 0) {
              throw new KafkaProduceError(errorCode,
                `Kafka transaction could not add ${topicName}-${requested.partitionIndex}`);
            }
          }
          : undefined;
        if (implicitTransactionPartitionRegistration) {
          const batch = decodeRecordSetWithPosition(recordSet).batches[0];
          if (!batch || !batch.isTransactional || batch.isControlBatch || batch.producerId < 0n) {
            return partitionFailure(requested.partitionIndex, invalidRecord, partitionMetadata, partitionLog);
          }
        }
        const baseOffset = transactionalId === null
          ? await partitionLog.append(recordSet, partitionMetadata.leaderEpoch)
          : await context.requireTransactionManager().appendTransactional(
            transactionalId,
            topicName,
            requested.partitionIndex,
            recordSet,
            partitionMetadata.leaderEpoch,
            implicitTransactionPartitionRegistration,
          );
        producedBytes += recordSet.byteLength;
        if (partitionMetadata.isr.length === 1 && partitionMetadata.isr[0] === context.nodeId() &&
          partitionMetadata.isr.length >= minimumIsr) {
          await partitionLog.advanceHighWatermark(partitionLog.logEndOffset);
        }
        logManager.notifyRecordsAppended();
        let replicated = true;
        if (request.acks === -1) {
          const waitStartedAt = performance.now();
          try {
            replicated = await context.waitForHighWatermark(
              logManager,
              partitionLog,
              partitionLog.logEndOffset,
              Math.max(0, deadline - Date.now()),
              signal,
            );
          } finally {
            quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
          }
        }
        const afterAppendMetadata = logManager.getTopicPartitionMetadata(topicName)[requested.partitionIndex] ??
          partitionMetadata;
        const afterAppendMinimumIsr = Math.min(configuredMinimumIsr, afterAppendMetadata.replicas.length);
        const errorCode = request.acks === -1 && afterAppendMetadata.isr.length < afterAppendMinimumIsr
          ? notEnoughReplicasAfterAppend
          : replicated ? 0 : requestTimedOut;
        return {
          partitionIndex: requested.partitionIndex,
          errorCode,
          baseOffset: errorCode === 0 ? baseOffset : -1n,
          logAppendTimeMs: -1n,
          logStartOffset: partitionLog.logStartOffset,
        };
      } catch (cause) {
        if (cause instanceof KafkaProduceError) {
          if (cause.errorCode === duplicateSequenceNumber && request.acks === -1 &&
            cause.baseOffset !== undefined && cause.endOffset !== undefined) {
            const waitStartedAt = performance.now();
            let replicated: boolean;
            try {
              replicated = await context.waitForHighWatermark(
                logManager,
                partitionLog,
                cause.endOffset,
                Math.max(0, deadline - Date.now()),
                signal,
              );
            } finally {
              quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
            }
            return {
              partitionIndex: requested.partitionIndex,
              errorCode: replicated ? duplicateSequenceNumber : requestTimedOut,
              baseOffset: replicated ? cause.baseOffset : -1n,
              logAppendTimeMs: -1n,
              logStartOffset: partitionLog.logStartOffset,
            };
          }
          return {
            partitionIndex: requested.partitionIndex,
            errorCode: cause.errorCode,
            baseOffset: cause.baseOffset ?? -1n,
            logAppendTimeMs: -1n,
            logStartOffset: partitionLog.logStartOffset,
          };
        } else {
          return partitionFailure(
            requested.partitionIndex,
            cause instanceof KafkaCorruptMessageError
              ? corruptMessage
              : cause instanceof KafkaProtocolError ? invalidRecord : kafkaStorageError,
            partitionMetadata,
            partitionLog,
          );
        }
      }
    };
    const partitions: KafkaProducePartitionResponse[] = [];
    for (let start = 0; start < topic.partitions.length; start += maxConcurrentProducePartitions) {
      const batch = topic.partitions.slice(start, start + maxConcurrentProducePartitions);
      partitions.push(...await Promise.all(batch.map(processPartition)));
    }
    topics.push({
      name: topicName,
      ...(apiVersion >= 13 ? { topicId } : {}),
      partitions,
    });
  }
  quotaContext.throttleTimeMs = Math.max(
    quotaContext.throttleTimeMs,
    context.clientQuotaManager.recordProducerBytes(principal, clientId, producedBytes),
  );
  if (request.acks === 0) {
    if (topics.some((topic) => topic.partitions.some((partition) => partition.errorCode !== 0))) {
      throw new KafkaProtocolError('Produce request with acks=0 failed');
    }
    return null;
  }
  const endpoints = context.brokerMetadata().filter((broker) => leaderIds.has(broker.nodeId));
  return encodeProduceResponse(apiVersion, {
    topics,
    throttleTimeMs: 0,
    ...(apiVersion >= 10 && endpoints.length > 0
      ? { nodeEndpoints: endpoints.map(({ nodeId, host, port }) => ({ nodeId, host, port, rack: null })) }
      : {}),
  });
}
