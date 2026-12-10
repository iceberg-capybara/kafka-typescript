
import {
  coordinatorNotAvailable,
  fencedInstanceId,
  fencedMemberEpoch,
  groupIdNotFound,
  groupSubscribedToTopic,
  illegalGeneration,
  invalidCommitOffsetSize,
  invalidGroupId,
  invalidRequest,
  invalidTopic,
  nonEmptyGroup,
  offsetMetadataTooLarge,
  rebalanceInProgress,
  unstableOffsetCommit,
  unknownMemberId,
  unknownTopicOrPartition,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { compileConsumerGroupRegex } from './consumer-group-assignor.js';
import { consumerGroupPartitionKey, flattenConsumerGroupPartitions } from './consumer-group-state.js';
import { KafkaEncoder } from '../protocol/codec.js';
import { decodeConsumerSubscription } from '../protocol/consumer.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import type { KafkaOffsetDeleteRequestOptions, KafkaOffsetDeleteResponse } from '../protocol/offset-admin.js';
import type { KafkaTxnOffsetCommitRequestV0 } from '../protocol/transaction.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type { ConsumerGroupState } from './consumer-group-state.js';

const defaultOffsetRetentionMs = 7 * 24 * 60 * 60 * 1000;
const maxOffsetMetadataBytes = 4096;
const maxInt64 = (1n << 63n) - 1n;
const zeroKafkaTopicId = Buffer.alloc(16).toString('base64url');
export const offsetsTopic = '__consumer_offsets';

export interface OffsetValue {
  readonly offset: bigint;
  readonly leaderEpoch: number;
  readonly metadata: string;
  readonly committedAt: bigint;
  readonly retentionMs: bigint;
  readonly expiresAt: bigint;
  readonly topicId?: string;
}

export interface PendingOffsetKey {
  readonly groupId: string;
  readonly topic: string;
  readonly partitionIndex: number;
}

export interface KafkaOffsetCommitPartitionRequest {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly committedMetadata: string | null;
}

export interface KafkaOffsetCommitTopicRequest {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetCommitPartitionRequest[];
}

export interface KafkaOffsetFetchTopicRequest {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly number[];
}

export interface OffsetCommitResponseTopic {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

function withTopicPartitionErrors<T extends {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}>(topics: readonly T[], errorCode: number): T[] {
  return topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => ({ ...partition, errorCode })),
  }));
}

function withPartitionErrors<T extends {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}>(
  topics: readonly T[],
  records: readonly { readonly topicName: string; readonly partitionIndex: number }[],
  errorCode: number,
): T[] {
  const failed = new Set(records.map((record) => `${record.topicName}\u0000${record.partitionIndex}`));
  return topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => failed.has(`${topic.name}\u0000${partition.partitionIndex}`)
      ? { ...partition, errorCode }
      : partition),
  }));
}

function subscribedTopicsForGroup(group: ConsumerGroup): Set<string> | null {
  if (group.members.size === 0 || group.protocolType !== 'consumer') {
    return new Set();
  }
  if (group.protocolName.length === 0) {
    return null;
  }
  const topics = new Set<string>();
  try {
    for (const member of group.members.values()) {
      const metadata = member.protocols.get(group.protocolName);
      if (!metadata) {
        return null;
      }
      for (const topic of decodeConsumerSubscription(metadata).topics) {
        topics.add(topic);
      }
    }
  } catch {
    return null;
  }
  return topics;
}

export function encodeOffsetCommitKey(groupId: string, topic: string, partition: number): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeString(groupId)
    .writeString(topic)
    .writeInt32(partition)
    .toUint8Array();
}

export function offsetKeyIdentity(groupId: string, topic: string, partitionIndex: number): string {
  return JSON.stringify([groupId, topic, partitionIndex]);
}

function encodeOffsetCommitValueV1(
  offset: bigint,
  metadata: string,
  commitTimestamp: bigint,
  expireTimestamp: bigint,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeInt64(offset)
    .writeString(metadata)
    .writeInt64(commitTimestamp)
    .writeInt64(expireTimestamp)
    .toUint8Array();
}

function encodeOffsetCommitValueV3(
  offset: bigint,
  leaderEpoch: number,
  metadata: string,
  commitTimestamp: bigint,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(3)
    .writeInt64(offset)
    .writeInt32(leaderEpoch)
    .writeString(metadata)
    .writeInt64(commitTimestamp)
    .toUint8Array();
}

function encodeOffsetCommitValueV4(
  offset: bigint,
  leaderEpoch: number,
  metadata: string,
  commitTimestamp: bigint,
  topicId: string,
): Uint8Array {
  const topicIdBytes = Buffer.from(topicId, 'base64url');
  if (topicIdBytes.byteLength !== 16 || topicIdBytes.toString('base64url') !== topicId) {
    throw new KafkaProtocolError('Kafka offset commit topic ID must be a 16-byte base64url UUID');
  }
  return new KafkaEncoder()
    .writeInt16(4)
    .writeInt64(offset)
    .writeInt32(leaderEpoch)
    .writeCompactString(metadata)
    .writeInt64(commitTimestamp)
    .writeTaggedFields(new Map([[0, topicIdBytes]]))
    .toUint8Array();
}

export interface KafkaOffsetCoordinatorContext {
  readonly offsetsTopic: string;
  readonly offsetsPartitions: () => readonly (KafkaPartitionLog | undefined)[];
  readonly offsets: Map<string, Map<string, Map<number, OffsetValue>>>;
  readonly offsetGroupEmptySince: Map<string, bigint>;
  readonly pendingTransactionalOffsets: Map<string, Map<string, PendingOffsetKey>>;
  readonly abortedOffsetTransactions: Map<number, Map<string, bigint[]>>;
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly logManager: KafkaLogManager;
  partitionFor(groupId: string): number;
  isCoordinatorAvailable(groupId: string): boolean;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  appendOffsetLogBatch(partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array): Promise<void>;
}

export class KafkaOffsetCoordinator {
  constructor(private readonly context: KafkaOffsetCoordinatorContext) {}

  private get offsetsTopic(): string { return this.context.offsetsTopic; }
  private get offsetsPartitions(): readonly (KafkaPartitionLog | undefined)[] { return this.context.offsetsPartitions(); }
  private get offsets(): Map<string, Map<string, Map<number, OffsetValue>>> { return this.context.offsets; }
  private get offsetGroupEmptySince(): Map<string, bigint> { return this.context.offsetGroupEmptySince; }
  private get pendingTransactionalOffsets(): Map<string, Map<string, PendingOffsetKey>> {
    return this.context.pendingTransactionalOffsets;
  }
  private get abortedOffsetTransactions(): Map<number, Map<string, bigint[]>> {
    return this.context.abortedOffsetTransactions;
  }
  private get groups(): ReadonlyMap<string, ConsumerGroup> { return this.context.groups; }
  private get consumerGroups(): ReadonlyMap<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get logManager(): KafkaLogManager { return this.context.logManager; }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private appendOffsetLogBatch(partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array): Promise<void> {
    return this.context.appendOffsetLogBatch(partition, offsetLog, batch);
  }

async commitOffsets(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, () => this.commitOffsetsWithPartitionLock(request));
  }

async commitOffsetsWithPartitionLock(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> {
    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        errorCode: 0,
      })),
    }));
    if (request.groupId.length === 0) {
      return withTopicPartitionErrors(responseTopics, invalidGroupId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return withTopicPartitionErrors(responseTopics, coordinatorNotAvailable);
    }
    const memberError = this.validateOffsetCommitMember(request);
    if (memberError !== 0) {
      return withTopicPartitionErrors(responseTopics, memberError);
    }

    const now = BigInt(Date.now());
    const requestedRetentionTimeMs = request.retentionTimeMs ?? -1n;
    if (requestedRetentionTimeMs < -1n ||
      (requestedRetentionTimeMs >= 0n && requestedRetentionTimeMs > maxInt64 - now)) {
      return withTopicPartitionErrors(responseTopics, invalidRequest);
    }
    const retentionMs = request.apiVersion >= 5 || requestedRetentionTimeMs === -1n
      ? BigInt(defaultOffsetRetentionMs)
      : requestedRetentionTimeMs;
    const validRecords: Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly expiresAt: bigint;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }> = [];

    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      if (topic.name === offsetsTopic) {
        for (let partitionIndex = 0; partitionIndex < responseTopic.partitions.length; partitionIndex += 1) {
          const partition = responseTopic.partitions[partitionIndex];
          if (partition) {
            responseTopic.partitions[partitionIndex] = { ...partition, errorCode: invalidTopic };
          }
        }
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requested = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (!requested || !responsePartition) {
          continue;
        }
        if (!metadata[requested.partitionIndex]) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: unknownTopicOrPartition };
          continue;
        }
        if (requested.committedOffset < 0n) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: invalidCommitOffsetSize };
          continue;
        }
        const memberPartitionError = this.validateModernOffsetCommitPartition(
          request,
          topic.name,
          requested.partitionIndex,
        );
        if (memberPartitionError !== 0) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: memberPartitionError };
          continue;
        }
        const leaderEpoch = request.apiVersion >= 6 ? requested.committedLeaderEpoch ?? -1 : -1;
        if (leaderEpoch < -1) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: invalidRequest };
          continue;
        }
        const committedMetadata = requested.committedMetadata ?? '';
        if (Buffer.byteLength(committedMetadata, 'utf8') > maxOffsetMetadataBytes) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: offsetMetadataTooLarge };
          continue;
        }
        validRecords.push({
          topicName: topic.name,
          partitionIndex: requested.partitionIndex,
          offset: requested.committedOffset,
          leaderEpoch,
          metadata: committedMetadata,
          expiresAt: now + retentionMs,
          ...(request.apiVersion >= 10 && topic.topicId !== undefined ? { topicId: topic.topicId } : {}),
          offsetLogPartition: this.partitionFor(request.groupId),
        });
      }
    }

    if (validRecords.length === 0) {
      return responseTopics;
    }
    const offsetLog = this.offsetsPartitions[validRecords[0]?.offsetLogPartition ?? -1];
    if (!offsetLog || validRecords.some((record) => record.offsetLogPartition !== validRecords[0]?.offsetLogPartition)) {
      return withPartitionErrors(responseTopics, validRecords, coordinatorNotAvailable);
    }
    const timestamp = Date.now();
    let batch: Uint8Array;
    try {
      batch = encodeRecordBatch(validRecords.map((record) => ({
        key: encodeOffsetCommitKey(request.groupId, record.topicName, record.partitionIndex),
        value: request.apiVersion <= 4 && requestedRetentionTimeMs !== -1n
          ? encodeOffsetCommitValueV1(record.offset, record.metadata, BigInt(timestamp), record.expiresAt)
          : request.apiVersion >= 10 && record.topicId !== undefined
            ? encodeOffsetCommitValueV4(
              record.offset,
              record.leaderEpoch,
              record.metadata,
              BigInt(timestamp),
              record.topicId,
            )
            : encodeOffsetCommitValueV3(record.offset, record.leaderEpoch, record.metadata, BigInt(timestamp)),
        timestamp,
      })), this.logManager.maxBatchBytes);
    } catch {
      return withPartitionErrors(responseTopics, validRecords, invalidRequest);
    }
    try {
      await this.appendOffsetLogBatch(validRecords[0]?.offsetLogPartition ?? -1, offsetLog, batch);
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return withPartitionErrors(responseTopics, validRecords, errorCode);
    }
    await this.refreshOffsetLogPartition(validRecords[0]?.offsetLogPartition ?? -1);
    return responseTopics;
  }

async commitTransactionalOffsets(
    request: KafkaTxnOffsetCommitRequestV0 & { readonly apiVersion: number },
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.commitTransactionalOffsetsWithPartitionLock(request, transactionManager),
    );
  }

async commitTransactionalOffsetsWithPartitionLock(
    request: KafkaTxnOffsetCommitRequestV0 & { readonly apiVersion: number },
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
    }));
    if (!request.groupId) {
      return responseTopics.map((topic) => ({
        ...topic,
        partitions: topic.partitions.map((partition) => ({ ...partition, errorCode: invalidGroupId })),
      }));
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return responseTopics.map((topic) => ({
        ...topic,
        partitions: topic.partitions.map((partition) => ({ ...partition, errorCode: coordinatorNotAvailable })),
      }));
    }
    const memberError = this.validateOffsetCommitMember({
      groupId: request.groupId,
      generationId: request.generationIdOrMemberEpoch ?? -1,
      memberId: request.memberId ?? '',
      groupInstanceId: request.groupInstanceId ?? null,
      apiVersion: request.apiVersion,
      isTransactional: true,
    });
    if (memberError !== 0) {
      return withTopicPartitionErrors(responseTopics, memberError);
    }
    const validRecords: Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly offsetLogPartition: number;
    }> = [];
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      if (topic.name === offsetsTopic) {
        for (let partitionIndex = 0; partitionIndex < responseTopic.partitions.length; partitionIndex += 1) {
          const partition = responseTopic.partitions[partitionIndex];
          if (partition) {
            responseTopic.partitions[partitionIndex] = { ...partition, errorCode: invalidTopic };
          }
        }
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requested = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (!requested || !responsePartition) {
          continue;
        }
        if (!metadata[requested.partitionIndex]) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: unknownTopicOrPartition };
          continue;
        }
        const partitionMemberError = this.validateModernOffsetCommitPartition({
          groupId: request.groupId,
          generationId: request.generationIdOrMemberEpoch ?? -1,
          memberId: request.memberId ?? '',
          apiVersion: request.apiVersion,
          isTransactional: true,
        }, topic.name, requested.partitionIndex);
        if (partitionMemberError !== 0) {
          responseTopic.partitions[partitionIndex] = {
            ...responsePartition,
            errorCode: partitionMemberError,
          };
          continue;
        }
        if (requested.committedOffset < 0n) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: invalidCommitOffsetSize };
          continue;
        }
        const committedMetadata = requested.committedMetadata ?? '';
        if (Buffer.byteLength(committedMetadata, 'utf8') > maxOffsetMetadataBytes) {
          responseTopic.partitions[partitionIndex] = { ...responsePartition, errorCode: offsetMetadataTooLarge };
          continue;
        }
        validRecords.push({
          topicName: topic.name,
          partitionIndex: requested.partitionIndex,
          offset: requested.committedOffset,
          leaderEpoch: requested.committedLeaderEpoch ?? -1,
          metadata: committedMetadata,
          offsetLogPartition: this.partitionFor(request.groupId),
        });
      }
    }
    if (validRecords.length === 0) {
      return responseTopics;
    }
    const offsetLog = this.offsetsPartitions[validRecords[0]?.offsetLogPartition ?? -1];
    if (!offsetLog || validRecords.some((record) => record.offsetLogPartition !== validRecords[0]?.offsetLogPartition)) {
      return withPartitionErrors(responseTopics, validRecords, coordinatorNotAvailable);
    }

    const timestamp = Date.now();
    const records = validRecords.map((record) => ({
      key: encodeOffsetCommitKey(request.groupId, record.topicName, record.partitionIndex),
      value: encodeOffsetCommitValueV3(record.offset, record.leaderEpoch, record.metadata, BigInt(timestamp)),
      timestamp,
    }));
    try {
      await transactionManager.appendCoordinatorGeneratedTransactionalBatch(
        request.transactionalId,
        request.producerId,
        request.producerEpoch,
        offsetsTopic,
        validRecords[0]?.offsetLogPartition ?? -1,
        records,
      );
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return withPartitionErrors(responseTopics, validRecords, errorCode);
    }

    for (const record of validRecords) {
      this.addPendingTransactionalOffset(request.producerId, {
        groupId: request.groupId,
        topic: record.topicName,
        partitionIndex: record.partitionIndex,
      });
    }

    return responseTopics;
  }

async deleteOffsets(request: KafkaOffsetDeleteRequestOptions): Promise<KafkaOffsetDeleteResponse> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.deleteOffsetsWithPartitionLock(request, partition),
    );
  }

async deleteOffsetsWithPartitionLock(
    request: KafkaOffsetDeleteRequestOptions,
    offsetLogPartition: number,
  ): Promise<KafkaOffsetDeleteResponse> {
    if (request.groupId.length === 0) {
      return { errorCode: invalidGroupId, throttleTimeMs: 0, topics: [] };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    try {
      await this.refreshOffsetLogPartition(offsetLogPartition);
    } catch {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    const group = this.groups.get(request.groupId);
    if (group && group.members.size > 0 && group.protocolType !== 'consumer') {
      return { errorCode: nonEmptyGroup, throttleTimeMs: 0, topics: [] };
    }
    if (!group && !this.hasCommittedOffsets(request.groupId) &&
      !this.hasPendingTransactionalOffsets(request.groupId)) {
      return { errorCode: groupIdNotFound, throttleTimeMs: 0, topics: [] };
    }
    const subscribedTopics = group ? subscribedTopicsForGroup(group) : new Set<string>();

    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
    }));
    const tombstones = new Map<string, Uint8Array>();
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requestedPartition = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (requestedPartition === undefined || !responsePartition) {
          continue;
        }
        if (!metadata.some((partition) => partition.partition === requestedPartition)) {
          responseTopic.partitions[partitionIndex] = {
            ...responsePartition,
            errorCode: unknownTopicOrPartition,
          };
          continue;
        }
        if (group?.members.size && group.protocolType === 'consumer' &&
          (subscribedTopics === null || subscribedTopics.has(topic.name))) {
          responseTopic.partitions[partitionIndex] = {
            ...responsePartition,
            errorCode: groupSubscribedToTopic,
          };
          continue;
        }
        const hasCommittedOffset = this.getOffset(request.groupId, topic.name, requestedPartition) !== undefined;
        const hasPendingOffset = this.hasPendingTransactionalOffset(
          request.groupId,
          topic.name,
          requestedPartition,
        );
        if (hasCommittedOffset || hasPendingOffset) {
          tombstones.set(
            offsetKeyIdentity(request.groupId, topic.name, requestedPartition),
            encodeOffsetCommitKey(request.groupId, topic.name, requestedPartition),
          );
        }
      }
    }
    if (tombstones.size === 0) {
      return { errorCode: 0, throttleTimeMs: 0, topics: responseTopics };
    }
    const offsetLog = this.offsetsPartitions[offsetLogPartition];
    if (!offsetLog) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    const timestamp = Date.now();
    let batch: Uint8Array;
    try {
      batch = encodeRecordBatch([...tombstones.values()].map((key) => ({
        key,
        value: null,
        timestamp,
      })), this.logManager.maxBatchBytes);
    } catch {
      return { errorCode: invalidRequest, throttleTimeMs: 0, topics: [] };
    }
    try {
      await this.appendOffsetLogBatch(offsetLogPartition, offsetLog, batch);
      await this.refreshOffsetLogPartition(offsetLogPartition);
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return { errorCode, throttleTimeMs: 0, topics: [] };
    }
    return { errorCode: 0, throttleTimeMs: 0, topics: responseTopics };
  }

async fetchOffsets(groupId: string, topics: readonly KafkaOffsetFetchTopicRequest[]): Promise<readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly committedOffset: bigint;
      readonly committedLeaderEpoch: number;
      readonly metadata: string | null;
      readonly errorCode: number;
    }[];
  }[]> {
    return (await this.fetchOffsetsResult(groupId, topics)).topics;
  }

async fetchOffsetsResult(
    groupId: string,
    topics: readonly KafkaOffsetFetchTopicRequest[] | null,
    options: {
      readonly apiVersion?: number;
      readonly memberId?: string | null;
      readonly memberEpoch?: number;
      readonly requireStable?: boolean;
    } = {},
  ): Promise<{
    readonly errorCode: number;
    readonly topics: readonly {
      readonly name: string;
      readonly partitions: readonly {
        readonly partitionIndex: number;
        readonly committedOffset: bigint;
        readonly committedLeaderEpoch: number;
        readonly metadata: string | null;
        readonly errorCode: number;
      }[];
    }[];
  }> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      const baseErrorCode = groupId.length === 0
        ? invalidGroupId
        : this.isCoordinatorAvailable(groupId) ? 0 : coordinatorNotAvailable;
      if (baseErrorCode === 0) {
        await this.refreshOffsetLogPartition(partition);
      }
      const memberErrorCode = baseErrorCode === 0 && (options.apiVersion ?? 0) >= 9
        ? this.validateOffsetFetchMember({
          groupId,
          memberId: options.memberId ?? null,
          memberEpoch: options.memberEpoch ?? -1,
        })
        : 0;
      const errorCode = baseErrorCode || memberErrorCode;
      const groupOffsets = this.offsets.get(groupId);
      const requestedTopics: readonly KafkaOffsetFetchTopicRequest[] = topics ?? [...(groupOffsets?.entries() ?? [])]
        .map(([name, partitions]) => ({
          name,
          partitions: [...partitions.keys()].filter((partitionIndex) =>
            this.getOffset(groupId, name, partitionIndex) !== undefined),
        }))
        .filter((topic) => topic.partitions.length > 0);
      const responseTopics = requestedTopics.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.map((partitionIndex) => {
          const partitionErrorCode = errorCode || (
            options.requireStable && this.hasPendingTransactionalOffset(groupId, topic.name, partitionIndex)
              ? unstableOffsetCommit
              : 0
          );
          const storedValue = partitionErrorCode === 0 ? this.getOffset(groupId, topic.name, partitionIndex) : undefined;
          const mismatchedTopicId = topic.topicId !== undefined && topic.topicId !== zeroKafkaTopicId &&
            storedValue?.topicId !== undefined && storedValue.topicId !== zeroKafkaTopicId &&
            storedValue.topicId !== topic.topicId;
          const value = mismatchedTopicId ? undefined : storedValue;
          return {
            partitionIndex,
            committedOffset: value?.offset ?? -1n,
            committedLeaderEpoch: value?.leaderEpoch ?? -1,
            metadata: value?.metadata ?? '',
            errorCode: partitionErrorCode,
          };
        }),
      }));
      return { errorCode, topics: responseTopics };
    });
  }

validateOffsetCommitMember(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion?: number;
    readonly isTransactional?: boolean;
  }): number {
    if (request.isTransactional && request.generationId < 0 && request.memberId.length === 0 &&
      (request.groupInstanceId === undefined || request.groupInstanceId === null)) {
      return 0;
    }
    const consumerGroup = this.consumerGroups.get(request.groupId);
    if (consumerGroup) {
      if (request.generationId < 0 && consumerGroup.members.size === 0) {
        return 0;
      }
      const member = consumerGroup.members.get(request.memberId);
      if (!member) {
        return unknownMemberId;
      }
      if (request.groupInstanceId !== undefined && request.groupInstanceId !== null &&
        member.metadata.instanceId !== request.groupInstanceId) {
        return fencedInstanceId;
      }
      if (!request.isTransactional && member.metadata.classicMemberMetadata === null && (request.apiVersion ?? 0) < 9) {
        return unsupportedVersion;
      }
      const memberEpoch = member.currentAssignment.memberEpoch;
      if (request.generationId > memberEpoch) {
        return member.metadata.classicMemberMetadata === null ? fencedMemberEpoch : illegalGeneration;
      }
      return 0;
    }
    if (request.generationId === -1 && request.memberId.length === 0) return 0;
    const group = this.groups.get(request.groupId);
    if (!group) {
      return unknownMemberId;
    }
    if (group.state === 'completing') {
      return rebalanceInProgress;
    }
    if (request.generationId !== group.generationId) {
      return illegalGeneration;
    }
    const member = group.members.get(request.memberId);
    if (!member) {
      return unknownMemberId;
    }
    return request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId
      ? fencedInstanceId
      : 0;
  }

validateModernOffsetCommitPartition(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly memberId: string;
      readonly apiVersion: number;
      readonly isTransactional?: boolean;
    },
    topicName: string,
    partitionIndex: number,
  ): number {
    if (request.apiVersion < 9 && !request.isTransactional) {
      return 0;
    }
    const group = this.consumerGroups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member || request.generationId >= member.currentAssignment.memberEpoch) {
      return 0;
    }
    const topicId = this.logManager.getTopicId(topicName);
    if (topicId === undefined) {
      return 0;
    }
    const key = consumerGroupPartitionKey(topicId, partitionIndex);
    const assignedEpoch = flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions)
      .find((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition) === key)?.assignmentEpoch;
    const pendingRevocationEpoch = assignedEpoch === undefined
      ? flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation)
        .find((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition) === key)?.assignmentEpoch
      : undefined;
    const assignmentEpoch = assignedEpoch ?? pendingRevocationEpoch;
    if (assignmentEpoch === undefined || request.generationId < assignmentEpoch) {
      return member.metadata.classicMemberMetadata === null ? fencedMemberEpoch : illegalGeneration;
    }
    return 0;
  }

validateOffsetFetchMember(request: {
    readonly groupId: string;
    readonly memberId: string | null;
    readonly memberEpoch: number;
  }): number {
    if (request.memberId === null && request.memberEpoch < 0) {
      return 0;
    }
    const consumerGroup = this.consumerGroups.get(request.groupId);
    if (consumerGroup) {
      const member = request.memberId === null ? undefined : consumerGroup.members.get(request.memberId);
      if (!member) {
        return unknownMemberId;
      }
      return request.memberEpoch === member.currentAssignment.memberEpoch
        ? 0
        : member.metadata.classicMemberMetadata === null ? fencedMemberEpoch : illegalGeneration;
    }
    const group = this.groups.get(request.groupId);
    if (!group || request.memberId === null || !group.members.has(request.memberId)) {
      return unknownMemberId;
    }
    return request.memberEpoch === group.generationId ? 0 : illegalGeneration;
  }

setOffset(groupId: string, topic: string, partition: number, value: OffsetValue): void {
    let groupOffsets = this.offsets.get(groupId);
    if (!groupOffsets) {
      groupOffsets = new Map();
      this.offsets.set(groupId, groupOffsets);
    }
    let topicOffsets = groupOffsets.get(topic);
    if (!topicOffsets) {
      topicOffsets = new Map();
      groupOffsets.set(topic, topicOffsets);
    }
    topicOffsets.set(partition, value);
  }

deleteOffset(groupId: string, topic: string, partition: number): void {
    const groupOffsets = this.offsets.get(groupId);
    const topicOffsets = groupOffsets?.get(topic);
    topicOffsets?.delete(partition);
    if (topicOffsets?.size === 0) {
      groupOffsets?.delete(topic);
    }
    if (groupOffsets?.size === 0) {
      this.offsets.delete(groupId);
      this.offsetGroupEmptySince.delete(groupId);
    }
  }

getOffset(groupId: string, topic: string, partition: number): OffsetValue | undefined {
    const value = this.offsets.get(groupId)?.get(topic)?.get(partition);
    if (!value) {
      return undefined;
    }
    const groupActive = this.isOffsetGroupActive(groupId);
    if (groupActive && this.shouldRetainActiveGroupOffset(groupId, topic)) {
      return value;
    }
    const emptySince = groupActive ? undefined : this.offsetGroupEmptySince.get(groupId);
    const expirationTime = emptySince === undefined
      ? value.expiresAt
      : (value.committedAt > emptySince ? value.committedAt : emptySince) + value.retentionMs;
    if (expirationTime >= 0n && expirationTime <= BigInt(Date.now())) {
      this.deleteOffset(groupId, topic, partition);
      return undefined;
    }
    return value;
  }

isOffsetGroupActive(groupId: string): boolean {
    return (this.groups.get(groupId)?.members.size ?? 0) > 0 ||
      [...(this.consumerGroups.get(groupId)?.members.values() ?? [])]
        .some((member) => member.currentAssignment.memberEpoch !== -2);
  }

shouldRetainActiveGroupOffset(groupId: string, topic: string): boolean {
    const classicGroup = this.groups.get(groupId);
    if (classicGroup && classicGroup.members.size > 0) {
      if (classicGroup.protocolType !== 'consumer' || classicGroup.state !== 'stable') {
        return true;
      }
      const subscribedTopics = subscribedTopicsForGroup(classicGroup);
      return subscribedTopics === null || subscribedTopics.has(topic);
    }

    const consumerGroup = this.consumerGroups.get(groupId);
    for (const member of consumerGroup?.members.values() ?? []) {
      if (member.currentAssignment.memberEpoch === -2) {
        continue;
      }
      if (member.metadata.subscribedTopicNames.includes(topic)) {
        return true;
      }
      if (member.metadata.subscribedTopicRegex !== null) {
        const expression = compileConsumerGroupRegex(member.metadata.subscribedTopicRegex);
        if (expression === null || expression.matches(topic)) {
          return true;
        }
      }
    }
    return false;
  }

updateOffsetGroupEmptySince(
    groupId: string,
    wasActive: boolean,
    timestamp: bigint,
    memberRemoved: boolean,
  ): void {
    if (this.isOffsetGroupActive(groupId)) {
      this.offsetGroupEmptySince.delete(groupId);
    } else if (wasActive || memberRemoved) {
      this.offsetGroupEmptySince.set(groupId, timestamp);
    }
  }

hasCommittedOffsets(groupId: string): boolean {
    const topics = this.offsets.get(groupId);
    if (!topics) {
      return false;
    }
    for (const [topic, partitions] of topics) {
      for (const partition of partitions.keys()) {
        if (this.getOffset(groupId, topic, partition) !== undefined) {
          return true;
        }
      }
    }
    return false;
  }

hasPendingTransactionalOffsets(groupId: string): boolean {
    return this.pendingOffsetKeysForGroup(groupId).length > 0;
  }

hasPendingTransactionalOffset(groupId: string, topic: string, partitionIndex: number): boolean {
    const identity = offsetKeyIdentity(groupId, topic, partitionIndex);
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      if (pendingOffsets.has(identity)) {
        return true;
      }
    }
    return false;
  }

pendingOffsetKeysForGroup(groupId: string): PendingOffsetKey[] {
    const pending: PendingOffsetKey[] = [];
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      for (const offset of pendingOffsets.values()) {
        if (offset.groupId === groupId) {
          pending.push(offset);
        }
      }
    }
    return pending;
  }

pendingOffsetGroupIds(): Set<string> {
    const groupIds = new Set<string>();
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      for (const offset of pendingOffsets.values()) {
        groupIds.add(offset.groupId);
      }
    }
    return groupIds;
  }

addPendingTransactionalOffset(producerId: bigint, offset: PendingOffsetKey): void {
    const producerKey = producerId.toString();
    let pendingOffsets = this.pendingTransactionalOffsets.get(producerKey);
    if (!pendingOffsets) {
      pendingOffsets = new Map();
      this.pendingTransactionalOffsets.set(producerKey, pendingOffsets);
    }
    pendingOffsets.set(
      offsetKeyIdentity(offset.groupId, offset.topic, offset.partitionIndex),
      offset,
    );
  }

clearPendingTransactionalOffsets(producerId: bigint): void {
    this.pendingTransactionalOffsets.delete(producerId.toString());
  }
}
