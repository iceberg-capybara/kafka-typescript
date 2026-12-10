import { KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import {
  invalidReplicaAssignment,
  invalidConfig,
  invalidPartitions,
  invalidReplicationFactor,
  invalidRequest,
  invalidTopic,
  kafkaStorageError,
  leaderNotAvailable,
  notController,
  notLeaderOrFollower,
  offsetOutOfRange,
  policyViolation,
  requestTimedOut,
  throttlingQuotaExceeded,
  topicAuthorizationFailed,
  topicAlreadyExists,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import {
  decodeCreatePartitionsRequest,
  decodeCreateTopicsRequest,
  decodeDeleteTopicsRequest,
  decodeDeleteRecordsRequest,
  encodeCreatePartitionsResponse,
  encodeCreateTopicsResponse,
  encodeDeleteTopicsResponse,
  encodeDeleteRecordsResponse,
} from './protocol.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { validateTopicConfigs } from './config-api-handler.js';
import { maxPartitionsPerRequest } from './resource-limits.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaRaftController } from '../raft/controller.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';

interface KafkaTopicAdminResponseHandlerContext {
  readonly clusterResourceName: string;
  readonly defaultPartitions: () => number;
  readonly defaultReplicationFactor: () => number;
  readonly brokers: () => readonly { readonly nodeId: number }[];
  readonly nodeId: () => number;
  readonly isValidTopicName: (name: string) => boolean;
  readonly isInternalTopic: (name: string) => boolean;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireController: () => KafkaRaftController;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly logStartOffsetLowWatermark: (
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ) => bigint;
  readonly waitForLogStartOffset: (
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ) => Promise<boolean>;
}

export class KafkaTopicAdminResponseHandler {
  constructor(private readonly context: KafkaTopicAdminResponseHandlerContext) {}

  private get clusterResourceName(): string {
    return this.context.clusterResourceName;
  }

  private get defaultPartitions(): number {
    return this.context.defaultPartitions();
  }

  private get defaultReplicationFactor(): number {
    return this.context.defaultReplicationFactor();
  }

  private get brokers(): readonly { readonly nodeId: number }[] {
    return this.context.brokers();
  }

  private get nodeId(): number {
    return this.context.nodeId();
  }

  private isValidTopicName(name: string): boolean {
    return this.context.isValidTopicName(name);
  }

  private isInternalTopic(name: string): boolean {
    return this.context.isInternalTopic(name);
  }

  private get clientQuotaManager(): KafkaClientQuotaManager {
    return this.context.clientQuotaManager;
  }

  private requireLogManager(): KafkaLogManager {
    return this.context.requireLogManager();
  }

  private requireController(): KafkaRaftController {
    return this.context.requireController();
  }

  private isAuthorized(
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ): boolean {
    return this.context.isAuthorized(principal, clientHost, resourceType, resourceName, operation);
  }

  private logStartOffsetLowWatermark(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): bigint {
    return this.context.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager);
  }

  private waitForLogStartOffset(
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.context.waitForLogStartOffset(
      topic,
      partition,
      offset,
      metadata,
      partitionLog,
      logManager,
      deadline,
      signal,
    );
  }

  async createTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const request = decodeCreateTopicsRequest(apiVersion, body);
    if (!this.requireController().isLeader) {
      return encodeCreateTopicsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: notController,
        errorMessage: 'This node is not the active Kafka controller.',
        numPartitions: topic.numPartitions,
        replicationFactor: topic.replicationFactor,
      })));
    }
    const requestedPartitions = request.topics.reduce((total, topic) => {
      const partitionCount = topic.assignments.length > 0
        ? topic.assignments.length
        : topic.numPartitions === -1
          ? this.defaultPartitions
          : topic.numPartitions;
      if (!Number.isSafeInteger(partitionCount) || partitionCount < 1) {
        return total;
      }
      return Math.min(maxPartitionsPerRequest + 1, total + partitionCount);
    }, 0);
    if (requestedPartitions > maxPartitionsPerRequest) {
      return encodeCreateTopicsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: policyViolation,
        errorMessage: 'The request exceeds the maximum of 10,000 total partitions.',
        numPartitions: topic.numPartitions,
        replicationFactor: topic.replicationFactor,
      })), quotaContext.throttleTimeMs);
    }
    const deadline = Date.now() + request.timeoutMs;
    const topics = [];
    const seenNames = new Set<string>();
    for (const topic of request.topics) {
      let errorCode = 0;
      let errorMessage: string | null = null;
      let topicId: string | undefined;
      let partitionCount = -1;
      let replicationFactor = -1;
      let assignments: readonly (readonly number[])[] | undefined;
      let topicConfigs = new Map<string, string>();
      const fail = (code: number, message: string): void => {
        errorCode = code;
        errorMessage = message;
      };
      const configResult = validateTopicConfigs(topic.configs);
      const canCreateTopic = this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        this.clusterResourceName,
        kafkaAclOperations.create,
      ) || this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.name,
        kafkaAclOperations.create,
      );

      if (!this.isValidTopicName(topic.name)) {
        fail(invalidTopic, `Topic name '${topic.name}' is invalid.`);
      } else if (!canCreateTopic) {
        fail(topicAuthorizationFailed, 'The authenticated principal is not authorized to create topic ' +
          '\'' + topic.name + '\'.');
      } else if (seenNames.has(topic.name)) {
        fail(topicAlreadyExists, `Topic '${topic.name}' appears more than once in this request.`);
      } else if (logManager.getTopic(topic.name)) {
        fail(topicAlreadyExists, `Topic '${topic.name}' already exists.`);
      } else if (configResult.error) {
        fail(invalidConfig, configResult.error);
      } else {
        topicConfigs = configResult.values;
        if (topic.assignments.length > 0) {
          partitionCount = topic.assignments.length;
          const assignedPartitions = new Map<number, readonly number[]>();
          let assignmentIsValid = true;
          const assignmentReplicationFactor = topic.assignments[0]?.brokerIds.length ?? 0;
          replicationFactor = assignmentReplicationFactor;
          for (const assignment of topic.assignments) {
            if (!Number.isSafeInteger(assignment.partitionIndex) || assignment.partitionIndex < 0 ||
              assignment.partitionIndex >= partitionCount || assignedPartitions.has(assignment.partitionIndex) ||
              assignment.brokerIds.length !== assignmentReplicationFactor || assignmentReplicationFactor < 1 ||
              assignmentReplicationFactor > this.brokers.length ||
              new Set(assignment.brokerIds).size !== assignment.brokerIds.length ||
              assignment.brokerIds.some((brokerId) => !this.brokers.some((broker) => broker.nodeId === brokerId))) {
              assignmentIsValid = false;
              break;
            }
            assignedPartitions.set(assignment.partitionIndex, assignment.brokerIds);
          }
          for (let partition = 0; partition < partitionCount && assignmentIsValid; partition += 1) {
            assignmentIsValid = assignedPartitions.has(partition);
          }
          if (!assignmentIsValid || (topic.replicationFactor !== -1 &&
            topic.replicationFactor !== assignmentReplicationFactor) ||
            (topic.numPartitions !== -1 && topic.numPartitions !== partitionCount)) {
            fail(invalidReplicaAssignment, 'Partition assignments must be contiguous and use configured brokers.');
          } else {
            assignments = Array.from({ length: partitionCount }, (_, partition) =>
              assignedPartitions.get(partition) as readonly number[]);
          }
        } else {
          partitionCount = topic.numPartitions === -1 ? this.defaultPartitions : topic.numPartitions;
          if (!Number.isSafeInteger(partitionCount) || partitionCount < 1 || partitionCount > 0x7fff_ffff) {
            fail(invalidPartitions, 'Topic partition count must be a positive INT32.');
          }
          replicationFactor = topic.replicationFactor === -1
            ? this.defaultReplicationFactor
            : topic.replicationFactor;
          if (replicationFactor < 1 || replicationFactor > this.brokers.length) {
            fail(invalidReplicationFactor, 'Topic replication factor must fit the configured broker set.');
          }
        }
      }
      seenNames.add(topic.name);

      if (errorCode === 0 && !request.validateOnly) {
        const quotaResult = this.clientQuotaManager.recordControllerMutation(
          principal,
          clientId,
          partitionCount,
          apiVersion >= 6,
        );
        quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
        if (quotaResult.exceeded) {
          fail(throttlingQuotaExceeded, 'The controller mutation quota has been exceeded.');
        } else {
          try {
            const remainingTimeoutMs = Math.max(0, deadline - Date.now());
            const result = await logManager.createTopicIfAbsent(
              topic.name,
              partitionCount,
              remainingTimeoutMs,
              replicationFactor,
              assignments,
              topicConfigs,
            );
            if (!result.committed) {
              fail(requestTimedOut, `Timed out waiting for metadata for topic '${topic.name}' to commit.`);
            } else if (!result.created) {
              fail(topicAlreadyExists, `Topic '${topic.name}' already exists.`);
            } else {
              topicId = logManager.getTopicId(topic.name);
            }
          } catch (cause) {
            if (cause instanceof KafkaMetadataCommitTimeoutError) {
              fail(requestTimedOut, `Timed out waiting for metadata for topic '${topic.name}' to commit.`);
            } else if (cause instanceof KafkaProtocolError && cause.message.includes('topic name')) {
              fail(invalidTopic, cause.message);
            } else {
              fail(kafkaStorageError, cause instanceof Error ? cause.message : 'Kafka topic creation failed.');
            }
          }
        }
      }

      topics.push({
        name: topic.name,
        ...(topicId ? { topicId } : {}),
        errorCode,
        errorMessage,
        numPartitions: partitionCount,
        replicationFactor,
      });
    }
    return encodeCreateTopicsResponse(apiVersion, topics, quotaContext.throttleTimeMs);
  }

  async deleteTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const request = decodeDeleteTopicsRequest(apiVersion, body);
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeDeleteTopicsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        ...(topic.topicId ? { topicId: topic.topicId } : {}),
        errorCode: notController,
        errorMessage: 'This node is not the active Kafka controller.',
      })));
    }

    const deadline = Date.now() + request.timeoutMs;
    const results = [];
    const seen = new Set<string>();
    for (const topic of request.topics) {
      let name = topic.name;
      let errorCode = 0;
      let errorMessage: string | null = null;
      const fail = (code: number, message: string): void => {
        errorCode = code;
        errorMessage = message;
      };
      let duplicateKey: string | undefined;
      let expectedTopicId: string | undefined;

      if (apiVersion >= 6) {
        if (!topic.topicId || topic.topicId === Buffer.alloc(16).toString('base64url')) {
          if (name === null) {
            fail(invalidRequest, 'A topic name or non-zero topic ID is required in DeleteTopics v6.');
          } else if (!this.isValidTopicName(name)) {
            fail(invalidTopic, 'The topic name is invalid.');
          } else {
            duplicateKey = name;
          }
        } else {
          expectedTopicId = topic.topicId;
          duplicateKey = topic.topicId;
          name = logManager.getTopicName(topic.topicId) ?? name;
        }
      } else if (name === null || !this.isValidTopicName(name)) {
        fail(invalidTopic, 'The topic name is invalid.');
      } else {
        duplicateKey = name;
      }

      if (errorCode === 0 && duplicateKey !== undefined && seen.has(duplicateKey)) {
        fail(invalidRequest, 'A topic appears more than once in this request.');
      }
      if (duplicateKey !== undefined) {
        seen.add(duplicateKey);
      }

      if (errorCode === 0 && name !== null && !this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        name,
        kafkaAclOperations.delete,
      )) {
        fail(topicAuthorizationFailed, 'The authenticated principal is not authorized to delete topic ' +
          '\'' + name + '\'.');
      }

      if (errorCode === 0 && name !== null && expectedTopicId !== undefined &&
        logManager.getTopicId(name) !== expectedTopicId) {
        fail(unknownTopicId, `Topic ID '${topic.topicId ?? ''}' does not identify topic '${name}'.`);
      }
      if (errorCode === 0 && name !== null) {
        const partitionMutations = logManager.getTopicPartitionMetadata(name).length;
        if (partitionMutations > 0) {
          const quotaResult = this.clientQuotaManager.recordControllerMutation(
            principal,
            clientId,
            partitionMutations,
            apiVersion >= 5,
          );
          quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
          if (quotaResult.exceeded) {
            fail(throttlingQuotaExceeded, 'The controller mutation quota has been exceeded.');
          }
        }
      }

      if (errorCode === 0) {
        try {
          const result = await logManager.deleteTopic(
            name,
            Math.max(0, deadline - Date.now()),
            expectedTopicId,
          );
          switch (result.status) {
            case 'missing':
              fail(unknownTopicOrPartition, `Topic '${name ?? ''}' does not exist.`);
              break;
            case 'unknown-topic-id':
              fail(unknownTopicId, `Topic ID '${topic.topicId ?? ''}' does not exist.`);
              break;
            case 'timeout':
              fail(requestTimedOut, `Timed out waiting for topic '${name ?? ''}' to be deleted.`);
              break;
            case 'deleted':
              break;
          }
        } catch (cause) {
          if (cause instanceof KafkaProtocolError && cause.message.includes('topic name')) {
            fail(invalidTopic, cause.message);
          } else {
            fail(kafkaStorageError, cause instanceof Error ? cause.message : 'Kafka topic deletion failed.');
          }
        }
      }

      results.push({
        name,
        ...(topic.topicId ? { topicId: topic.topicId } : {}),
        errorCode,
        errorMessage,
      });
    }
    return encodeDeleteTopicsResponse(apiVersion, results, quotaContext.throttleTimeMs);
  }

  async deleteRecordsResponse(
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array | null> {
    const logManager = this.requireLogManager();
    const request = decodeDeleteRecordsRequest(apiVersion, body);
    const deadline = Date.now() + request.timeoutMs;
    const topics = await Promise.all(request.topics.map(async (topic) => ({
      name: topic.name,
      partitions: await Promise.all(topic.partitions.map(async (requested) => {
        const metadata = logManager.getTopicPartitionMetadata(topic.name)[requested.partition];
        const partitionLog = logManager.getTopic(topic.name)?.[requested.partition];
        if (!this.isValidTopicName(topic.name) || this.isInternalTopic(topic.name)) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: invalidTopic };
        }
        if (!this.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          topic.name,
          kafkaAclOperations.delete,
        )) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: topicAuthorizationFailed };
        }
        if (!metadata || !partitionLog) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: unknownTopicOrPartition };
        }
        if (metadata.leaderId < 0) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: leaderNotAvailable };
        }
        if (metadata.leaderId !== this.nodeId) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: notLeaderOrFollower };
        }
        const offset = requested.offset === -1n ? partitionLog.highWatermark : requested.offset;
        if (offset > partitionLog.highWatermark) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: offsetOutOfRange };
        }
        const targetOffset = offset > partitionLog.logStartOffset ? offset : partitionLog.logStartOffset;
        try {
          await partitionLog.advanceLogStartOffset(targetOffset);
        } catch {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: kafkaStorageError };
        }
        logManager.notifyRecordsAppended();
        const replicated = await this.waitForLogStartOffset(
          topic.name,
          requested.partition,
          offset,
          metadata,
          partitionLog,
          logManager,
          deadline,
          signal,
        );
        if (signal.aborted) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: requestTimedOut };
        }
        const currentMetadata = logManager.getTopicPartitionMetadata(topic.name)[requested.partition] ?? metadata;
        return {
          partition: requested.partition,
          lowWatermark: this.logStartOffsetLowWatermark(
            topic.name,
            requested.partition,
            currentMetadata,
            partitionLog,
            logManager,
          ),
          errorCode: replicated ? 0 : requestTimedOut,
        };
      })),
    })));
    if (signal.aborted) {
      return null;
    }
    return encodeDeleteRecordsResponse(apiVersion, topics);
  }

  async createPartitionsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const request = decodeCreatePartitionsRequest(apiVersion, body);
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeCreatePartitionsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: notController,
        errorMessage: 'This node is not the active Kafka controller.',
      })));
    }

    const totalAdditionalPartitions = request.topics.reduce((total, topic) => {
      const currentCount = logManager.getTopicPartitionMetadata(topic.name).length;
      return currentCount > 0 && topic.count > currentCount ? total + topic.count - currentCount : total;
    }, 0);
    if (totalAdditionalPartitions > maxPartitionsPerRequest) {
      return encodeCreatePartitionsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: policyViolation,
        errorMessage: 'The request exceeds the maximum of 10,000 additional partitions.',
      })));
    }

    const deadline = Date.now() + request.timeoutMs;
    const topics = [];
    const seenNames = new Set<string>();
    for (const topic of request.topics) {
      let errorCode = 0;
      let errorMessage: string | null = null;
      const fail = (code: number, message: string): void => {
        errorCode = code;
        errorMessage = message;
      };

      if (!this.isValidTopicName(topic.name)) {
        fail(invalidTopic, `Topic name '${topic.name}' is invalid.`);
      } else if (seenNames.has(topic.name)) {
        fail(invalidRequest, `Topic '${topic.name}' appears more than once in this request.`);
      } else if (!this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.name,
        kafkaAclOperations.alter,
      )) {
        fail(topicAuthorizationFailed, 'The authenticated principal is not authorized to alter topic ' +
          '\'' + topic.name + '\'.');
      } else {
        seenNames.add(topic.name);
        const currentCount = logManager.getTopicPartitionMetadata(topic.name).length;
        if (currentCount === 0) {
          fail(unknownTopicOrPartition, `Topic '${topic.name}' does not exist.`);
        } else if (!Number.isSafeInteger(topic.count) || topic.count < 1 || topic.count > 0x7fff_ffff ||
          topic.count <= currentCount) {
          fail(invalidPartitions, `The requested partition count must increase the current count of ${currentCount}.`);
        } else if (topic.assignments !== null && topic.assignments.length !== topic.count - currentCount) {
          fail(invalidReplicaAssignment,
            `Partition assignments must specify ${topic.count - currentCount} additional partitions.`);
        } else {
          const quotaResult = request.validateOnly
            ? { exceeded: false, throttleTimeMs: 0 }
            : this.clientQuotaManager.recordControllerMutation(
              principal,
              clientId,
              topic.count - currentCount,
              apiVersion >= 3,
            );
          quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
          if (quotaResult.exceeded) {
            fail(throttlingQuotaExceeded, 'The controller mutation quota has been exceeded.');
          } else {
            try {
              const result = await logManager.createPartitions(
                topic.name,
                topic.count,
                Math.max(0, deadline - Date.now()),
                topic.assignments?.map((assignment) => assignment.brokerIds) ?? null,
                request.validateOnly,
              );
              switch (result.status) {
                case 'missing':
                  fail(unknownTopicOrPartition, `Topic '${topic.name}' does not exist.`);
                  break;
                case 'invalid-count':
                  fail(invalidPartitions,
                    `The requested partition count must increase the current count of ${result.currentCount}.`);
                  break;
                case 'invalid-assignment':
                  fail(invalidReplicaAssignment, result.message);
                  break;
                case 'too-many':
                  fail(policyViolation, 'The request exceeds the maximum of 10,000 additional partitions.');
                  break;
                case 'timeout':
                  fail(requestTimedOut, `Timed out waiting for partitions for topic '${topic.name}' to commit.`);
                  break;
                case 'expanded':
                case 'validated':
                  break;
              }
            } catch (cause) {
              if (cause instanceof KafkaProtocolError && cause.message.includes('topic name')) {
                fail(invalidTopic, cause.message);
              } else {
                fail(kafkaStorageError, cause instanceof Error ? cause.message : 'Kafka partition creation failed.');
              }
            }
          }
        }
      }

      topics.push({ name: topic.name, errorCode, errorMessage });
    }
    return encodeCreatePartitionsResponse(apiVersion, topics, quotaContext.throttleTimeMs);
  }

}
