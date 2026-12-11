import { coordinatorLoadInProgress, coordinatorNotAvailable, fencedLeaderEpoch, leaderNotAvailable, networkException, notCoordinator, notLeaderOrFollower, unknownLeaderEpoch, unknownTopicId } from '../protocol/error-codes.js';
import { KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaMetadata } from '../protocol/metadata.js';
import { type KafkaConsumerGroupTopicPartitions } from '../protocol/consumer-group.js';
import { type decodeFetchResponse, type KafkaTopicPartitions } from '../protocol/consumer.js';
import { type decodeRecordSetWithPosition } from '../protocol/record-batch.js';

export const protocolName = 'range';

export const defaultSessionTimeoutMs = 30_000;

export const defaultHeartbeatIntervalMs = 3_000;

export const defaultConsumerRebalanceTimeoutMs = 300_000;

export const defaultFetchMaxWaitMs = 1_000;

export const defaultFetchMinBytes = 1;

export const defaultFetchMaxBytes = 50 * 1024 * 1024;

export const defaultPartitionFetchMaxBytes = 1024 * 1024;

export const retriableFetchErrorCodes = new Set([
  leaderNotAvailable,
  notLeaderOrFollower,
  networkException,
  fencedLeaderEpoch,
  unknownLeaderEpoch,
  unknownTopicId,
]);

export const coordinatorErrorCodes = new Set([
  coordinatorLoadInProgress,
  coordinatorNotAvailable,
  notCoordinator,
]);

export function isKafkaTransportFailure(cause: unknown): boolean {
  if (cause instanceof KafkaTransportError) {
    return true;
  }
  return cause instanceof AggregateError && cause.errors.length > 0 &&
    cause.errors.every(isKafkaTransportFailure);
}

export interface KafkaConsumerOptions {
  readonly groupId: string;
  readonly groupProtocol?: 'classic' | 'consumer';
  readonly rebalanceListener?: KafkaConsumerRebalanceListener;
  readonly groupInstanceId?: string;
  readonly rackId?: string;
  readonly groupRemoteAssignor?: string;
  readonly sessionTimeoutMs?: number;
  readonly rebalanceTimeoutMs?: number;
  readonly heartbeatIntervalMs?: number;
  readonly fetchMaxWaitMs?: number;
  readonly fetchMinBytes?: number;
  readonly fetchMaxBytes?: number;
  readonly partitionFetchMaxBytes?: number;
  readonly autoOffsetReset?: 'earliest' | 'latest';
  readonly isolationLevel?: 'read_uncommitted' | 'read_committed';
  readonly autoCommitIntervalMs?: number;
}

export interface KafkaConsumerPollOptions {
  readonly signal?: AbortSignal;
}

export type KafkaConsumerRebalanceCallback = (
  partitions: readonly KafkaConsumerPartition[],
) => void | Promise<void>;

export interface KafkaConsumerRebalanceListener {
  readonly onPartitionsRevoked?: KafkaConsumerRebalanceCallback;
  readonly onPartitionsAssigned?: KafkaConsumerRebalanceCallback;
  readonly onPartitionsLost?: KafkaConsumerRebalanceCallback;
}

export interface KafkaConsumerPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface KafkaConsumerOffsetCommit extends KafkaConsumerPartition {
  readonly offset: bigint;
  readonly leaderEpoch?: number;
  readonly metadata?: string | null;
}

export interface KafkaConsumerHeader {
  readonly key: string;
  readonly value: Uint8Array | null;
}

export interface KafkaConsumerRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly leaderEpoch: number;
  readonly timestamp: bigint;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly KafkaConsumerHeader[];
}

export interface AssignedFetchPartition {
  readonly topic: string;
  readonly partition: number;
  readonly fetchOffset: bigint;
  readonly currentLeaderEpoch: number;
  readonly lastFetchedEpoch: number;
}

export type NamedKafkaMetadataTopic = KafkaMetadata['topics'][number] & { readonly name: string };

export interface KafkaConsumerBrokerFetchResult {
  readonly records: KafkaConsumerRecord[];
  readonly nextOffsets: Map<string, bigint>;
  readonly nextLeaderEpochs: Map<string, number>;
  readonly resetPartitions: KafkaConsumerPartition[];
}

export type KafkaDecodedFetchResponse = ReturnType<typeof decodeFetchResponse>;

export type KafkaDecodedFetchPartitionResponse = KafkaDecodedFetchResponse['topics'][number]['partitions'][number];

export type KafkaDecodedRecordSet = ReturnType<typeof decodeRecordSetWithPosition>;

export type KafkaAbortedFetchTransaction = NonNullable<KafkaDecodedFetchPartitionResponse['abortedTransactions']>[number];

export interface KafkaConsumerFetchRecordCursor {
  nextAborted: number;
  nextRecord: number;
}

export function appendFetchedBatchRecords(
  requested: AssignedFetchPartition,
  batch: KafkaDecodedRecordSet['batches'][number],
  records: KafkaDecodedRecordSet['records'],
  pendingAborted: readonly KafkaAbortedFetchTransaction[],
  abortedProducerOffsets: Map<bigint, bigint>,
  cursor: KafkaConsumerFetchRecordCursor,
  isolationLevel: 'read_uncommitted' | 'read_committed',
  responseRecords: KafkaConsumerRecord[],
): void {
  while (cursor.nextAborted < pendingAborted.length) {
    const aborted = pendingAborted[cursor.nextAborted];
    if (!aborted || aborted.firstOffset > batch.baseOffset) {
      break;
    }
    abortedProducerOffsets.set(aborted.producerId, aborted.firstOffset);
    cursor.nextAborted += 1;
  }
  const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n;
  const abortedFirstOffset = abortedProducerOffsets.get(batch.producerId);
  const isAborted = batch.isTransactional && abortedFirstOffset !== undefined &&
    batch.baseOffset >= abortedFirstOffset;
  if (batch.isControlBatch) {
    if (batch.controlRecordType === 0) {
      const firstOffset = abortedProducerOffsets.get(batch.producerId);
      if (firstOffset !== undefined && batch.baseOffset >= firstOffset) {
        abortedProducerOffsets.delete(batch.producerId);
      }
    }
    return;
  }
  if (isolationLevel === 'read_committed' && isAborted) {
    while (cursor.nextRecord < records.length) {
      const record = records[cursor.nextRecord];
      if (!record || record.offset >= batchEndOffset) {
        break;
      }
      cursor.nextRecord += 1;
    }
    return;
  }
  while (cursor.nextRecord < records.length) {
    const record = records[cursor.nextRecord];
    if (!record) {
      cursor.nextRecord += 1;
      continue;
    }
    if (record.offset < batch.baseOffset) {
      cursor.nextRecord += 1;
      continue;
    }
    if (record.offset >= batchEndOffset) {
      break;
    }
    cursor.nextRecord += 1;
    if (record.offset < requested.fetchOffset) {
      continue;
    }
    responseRecords.push({
      topic: requested.topic,
      partition: requested.partition,
      offset: record.offset,
      leaderEpoch: batch.leaderEpoch,
      timestamp: record.timestamp,
      key: record.key,
      value: record.value,
      headers: record.headers,
    });
  }
}

export function compareKafkaConsumerRecords(left: KafkaConsumerRecord, right: KafkaConsumerRecord): number {
  const topicOrder = left.topic.localeCompare(right.topic);
  if (topicOrder !== 0) {
    return topicOrder;
  }
  if (left.partition !== right.partition) {
    return left.partition - right.partition;
  }
  if (left.offset < right.offset) {
    return -1;
  }
  return left.offset > right.offset ? 1 : 0;
}

export function validateRebalanceListener(listener: KafkaConsumerRebalanceListener | undefined): void {
  if (listener !== undefined && (typeof listener !== 'object' || listener === null || Array.isArray(listener))) {
    throw new KafkaProtocolError('rebalanceListener must be an object');
  }
  if (listener === undefined) {
    return;
  }
  for (const event of ['onPartitionsRevoked', 'onPartitionsAssigned', 'onPartitionsLost'] as const) {
    const callback = listener[event];
    if (callback !== undefined && typeof callback !== 'function') {
      throw new KafkaProtocolError(`rebalanceListener.${event} must be a function`);
    }
  }
}

export function validateGroupProtocolOptions(options: KafkaConsumerOptions): 'classic' | 'consumer' {
  const groupProtocol = options.groupProtocol ?? 'classic';
  if (groupProtocol !== 'classic' && groupProtocol !== 'consumer') {
    throw new KafkaProtocolError('groupProtocol must be classic or consumer');
  }
  if (groupProtocol === 'consumer' &&
    (options.sessionTimeoutMs !== undefined || options.heartbeatIntervalMs !== undefined)) {
    throw new KafkaProtocolError(
      'sessionTimeoutMs and heartbeatIntervalMs are broker-controlled with groupProtocol consumer',
    );
  }
  return groupProtocol;
}

export function validateConsumerGroupIdentityOptions(
  options: KafkaConsumerOptions,
  groupProtocol: 'classic' | 'consumer',
): { readonly groupInstanceId: string | null; readonly rackId: string | null; readonly groupRemoteAssignor: string | null } {
  const groupInstanceId = optionalNonEmptyString(options.groupInstanceId, 'groupInstanceId');
  const rackId = optionalNonEmptyString(options.rackId, 'rackId');
  const groupRemoteAssignor = optionalNonEmptyString(options.groupRemoteAssignor, 'groupRemoteAssignor');
  if (groupProtocol === 'classic' && groupRemoteAssignor !== null) {
    throw new KafkaProtocolError('groupRemoteAssignor requires groupProtocol consumer');
  }
  if (groupProtocol === 'classic' && rackId !== null) {
    throw new KafkaProtocolError('rackId requires groupProtocol consumer');
  }
  return { groupInstanceId, rackId, groupRemoteAssignor };
}

export function validateConsumerTimingOptions(options: KafkaConsumerOptions, groupProtocol: 'classic' | 'consumer') {
  const sessionTimeoutMs = positiveOption(options.sessionTimeoutMs ?? defaultSessionTimeoutMs, 'sessionTimeoutMs');
  const rebalanceTimeoutMs = positiveOption(
    options.rebalanceTimeoutMs ?? (groupProtocol === 'consumer'
      ? defaultConsumerRebalanceTimeoutMs
      : options.sessionTimeoutMs ?? defaultSessionTimeoutMs),
    'rebalanceTimeoutMs',
  );
  const heartbeatIntervalMs = positiveOption(options.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs,
    'heartbeatIntervalMs');
  if (heartbeatIntervalMs >= sessionTimeoutMs) {
    throw new KafkaProtocolError('heartbeatIntervalMs must be less than sessionTimeoutMs');
  }
  return {
    sessionTimeoutMs,
    rebalanceTimeoutMs,
    heartbeatIntervalMs,
    joinGroupMinimumTimeoutMs: Math.min(0x7fff_ffff, rebalanceTimeoutMs + 5_000),
  };
}

export function validateConsumerFetchOptions(options: KafkaConsumerOptions) {
  return {
    fetchMaxWaitMs: nonNegativeOption(options.fetchMaxWaitMs ?? defaultFetchMaxWaitMs, 'fetchMaxWaitMs'),
    fetchMinBytes: nonNegativeOption(options.fetchMinBytes ?? defaultFetchMinBytes, 'fetchMinBytes'),
    fetchMaxBytes: nonNegativeOption(options.fetchMaxBytes ?? defaultFetchMaxBytes, 'fetchMaxBytes'),
    partitionFetchMaxBytes: nonNegativeOption(
      options.partitionFetchMaxBytes ?? defaultPartitionFetchMaxBytes,
      'partitionFetchMaxBytes',
    ),
  };
}

export function validateConsumerReadOptions(options: KafkaConsumerOptions) {
  const autoOffsetReset = options.autoOffsetReset ?? 'latest';
  if (autoOffsetReset !== 'earliest' && autoOffsetReset !== 'latest') {
    throw new KafkaProtocolError('autoOffsetReset must be earliest or latest');
  }
  const isolationLevel = options.isolationLevel ?? 'read_uncommitted';
  if (isolationLevel !== 'read_uncommitted' && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('isolationLevel must be read_uncommitted or read_committed');
  }
  return {
    autoOffsetReset,
    isolationLevel,
    autoCommitIntervalMs: options.autoCommitIntervalMs === undefined
      ? undefined
      : positiveOption(options.autoCommitIntervalMs, 'autoCommitIntervalMs'),
  };
}

export function validateKafkaConsumerOptions(options: KafkaConsumerOptions) {
  if (!options.groupId) {
    throw new KafkaProtocolError('Kafka consumer group ID must not be empty');
  }
  validateRebalanceListener(options.rebalanceListener);
  const groupProtocol = validateGroupProtocolOptions(options);
  return {
    groupId: options.groupId,
    groupProtocol,
    rebalanceListener: options.rebalanceListener,
    ...validateConsumerGroupIdentityOptions(options, groupProtocol),
    ...validateConsumerTimingOptions(options, groupProtocol),
    ...validateConsumerFetchOptions(options),
    ...validateConsumerReadOptions(options),
  };
}

export function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted');
  }
}

export function waitForAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return operation;
  }
  if (signal.aborted) {
    void operation.catch(() => undefined);
    return Promise.reject(signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted'));
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then((value) => {
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, (cause: unknown) => {
      signal.removeEventListener('abort', onAbort);
      reject(cause);
    });
  });
}

export function positiveOption(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a positive INT32`);
  }
  return value;
}

export function optionalNonEmptyString(value: string | undefined, name: string): string | null {
  if (value === undefined) {
    return null;
  }
  if (value.length === 0) {
    throw new KafkaProtocolError(`${name} must not be empty`);
  }
  return value;
}

export function nonNegativeOption(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a non-negative INT32`);
  }
  return value;
}

export function partitionKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

export function validateConsumerPartitionKey(partition: KafkaConsumerPartition): string {
  if (typeof partition !== 'object' || partition === null || Array.isArray(partition) ||
    typeof partition.topic !== 'string' || partition.topic.length === 0) {
    throw new KafkaProtocolError('Kafka consumer partition topic must be a non-empty string');
  }
  if (!Number.isSafeInteger(partition.partition) || partition.partition < 0 ||
    partition.partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka consumer partition index must be a non-negative INT32');
  }
  return partitionKey(partition.topic, partition.partition);
}

export function partitionDifference(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): KafkaConsumerPartition[] {
  const rightKeys = new Set(right.map(({ topic, partition }) => partitionKey(topic, partition)));
  return left.filter(({ topic, partition }) => !rightKeys.has(partitionKey(topic, partition)));
}

export function groupAssignment(assignment: readonly KafkaConsumerPartition[]): KafkaTopicPartitions[] {
  const groups = new Map<string, number[]>();
  for (const partition of assignment) {
    const partitions = groups.get(partition.topic) ?? [];
    partitions.push(partition.partition);
    groups.set(partition.topic, partitions);
  }
  return [...groups.entries()].map(([topic, partitions]) => ({
    topic,
    partitions: partitions.sort((left, right) => left - right),
  }));
}

export function consumerGroupAssignmentsEqual(
  left: readonly KafkaConsumerGroupTopicPartitions[],
  right: readonly KafkaConsumerGroupTopicPartitions[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const normalize = (assignment: readonly KafkaConsumerGroupTopicPartitions[]) => assignment
    .map(({ topicId, partitions }) => ({
      topicId,
      partitions: [...partitions].sort((a, b) => a - b),
    }))
    .sort((a, b) => a.topicId.localeCompare(b.topicId));
  const normalizedLeft = normalize(left);
  const normalizedRight = normalize(right);
  return normalizedLeft.every((topic, index) => {
    const other = normalizedRight[index];
    return other !== undefined && topic.topicId === other.topicId &&
      topic.partitions.length === other.partitions.length &&
      topic.partitions.every((partition, partitionIndex) => partition === other.partitions[partitionIndex]);
  });
}

export function mergeConsumerGroupAssignments(
  assignments: readonly KafkaConsumerGroupTopicPartitions[],
): KafkaConsumerGroupTopicPartitions[] {
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const { topicId, partitions } of assignments) {
    const topicPartitions = partitionsByTopic.get(topicId) ?? new Set<number>();
    for (const partition of partitions) {
      topicPartitions.add(partition);
    }
    partitionsByTopic.set(topicId, topicPartitions);
  }
  return [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([topicId, partitions]) => ({
      topicId,
      partitions: [...partitions].sort((left, right) => left - right),
    }));
}

export function deduplicateConsumerAssignments(
  assignments: readonly KafkaConsumerPartition[],
): KafkaConsumerPartition[] {
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const { topic, partition } of assignments) {
    const topicPartitions = partitionsByTopic.get(topic) ?? new Set<number>();
    topicPartitions.add(partition);
    partitionsByTopic.set(topic, topicPartitions);
  }
  return [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .flatMap(([topic, partitions]) => [...partitions]
      .sort((left, right) => left - right)
      .map((partition) => ({ topic, partition })));
}

export function consumerAssignmentsEqual(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const normalize = (assignment: readonly KafkaConsumerPartition[]) => assignment
    .map(({ topic, partition }) => ({ topic, partition }))
    .sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
  const normalizedLeft = normalize(left);
  const normalizedRight = normalize(right);
  return normalizedLeft.every((partition, index) => {
    const other = normalizedRight[index];
    return other !== undefined && partition.topic === other.topic && partition.partition === other.partition;
  });
}

export function groupAssignedFetchPartitions(
  partitions: readonly AssignedFetchPartition[],
): Array<{ topic: string; partitions: AssignedFetchPartition[] }> {
  const groups = new Map<string, AssignedFetchPartition[]>();
  for (const partition of partitions) {
    const entries = groups.get(partition.topic) ?? [];
    entries.push(partition);
    groups.set(partition.topic, entries);
  }
  return [...groups.entries()].map(([topic, topicPartitions]) => ({
    topic,
    partitions: topicPartitions.sort((left, right) => left.partition - right.partition),
  }));
}

export function assignRangePartitions(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
): Map<string, KafkaTopicPartitions[]> {
  const assignments = new Map<string, Map<string, number[]>>();
  for (const memberId of subscriptions.keys()) {
    assignments.set(memberId, new Map());
  }
  const subscribedTopics = [...new Set([...subscriptions.values()].flat())].sort();
  for (const topicName of subscribedTopics) {
    const consumers = [...subscriptions.entries()]
      .filter(([, topics]) => topics.includes(topicName))
      .map(([memberId]) => memberId)
      .sort();
    const topic = metadata.topics.find((candidate) =>
      candidate.name === topicName && candidate.errorCode === 0);
    if (!topic || topic.partitions.length === 0 || consumers.length === 0) {
      continue;
    }
    const partitions = topic.partitions
      .map(({ partitionIndex }) => partitionIndex)
      .sort((left, right) => left - right);
    const perConsumer = Math.floor(partitions.length / consumers.length);
    const remainder = partitions.length % consumers.length;
    let start = 0;
    consumers.forEach((memberId, index) => {
      const count = perConsumer + (index < remainder ? 1 : 0);
      const assigned = partitions.slice(start, start + count);
      start += count;
      if (assigned.length > 0) {
        assignments.get(memberId)?.set(topicName, assigned);
      }
    });
  }
  return new Map([...assignments.entries()].map(([memberId, topics]) => [
    memberId,
    [...topics.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([topic, partitions]) => ({
      topic,
      partitions,
    })),
  ]));
}
