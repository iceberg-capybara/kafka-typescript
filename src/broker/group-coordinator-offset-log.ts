import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { coordinatorNotAvailable, requestTimedOut } from '../protocol/error-codes.js';
import { KafkaDecoder } from '../protocol/codec.js';
import {
  decodeKafkaClassicGroupMetadataKey,
  decodeKafkaClassicGroupMetadataValue,
  type KafkaClassicGroupMetadata,
} from '../protocol/classic-group-record.js';
import {
  decodeConsumerGroupRecordKey,
  type KafkaConsumerGroupRecordKey,
} from '../protocol/consumer-group-record.js';
import {
  decodeRecordSetWithPosition,
  type KafkaDecodedRecord,
} from '../protocol/record-batch.js';
import {
  decodeShareGroupRecordKey,
  type KafkaShareGroupRecordKey,
} from '../protocol/share-group-record.js';
import {
  decodeStreamsGroupRecordKey,
  type KafkaStreamsGroupRecordKey,
} from '../protocol/streams-group-record.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { offsetsTopic, type OffsetValue, type PendingOffsetKey } from './offset-coordinator.js';
import type { KafkaCoordinatorAddress } from './group-coordinator-types.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';

const defaultOffsetRetentionMs = 7 * 24 * 60 * 60 * 1000;

export async function appendCoordinatorOffsetLogBatch(
  logManager: Pick<KafkaLogManager,
    'getTopicPartitionMetadata' | 'notifyRecordsAppended' | 'waitForHighWatermark'>,
  broker: KafkaCoordinatorAddress,
  partition: number,
  offsetLog: KafkaPartitionLog,
  batch: Uint8Array,
): Promise<void> {
  const metadata = logManager.getTopicPartitionMetadata(offsetsTopic)[partition];
  if (!metadata || metadata.leaderId !== broker.nodeId) {
    throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka consumer group coordinator is not available');
  }
  const decoded = decodeRecordSetWithPosition(batch);
  const firstBatch = decoded.batches[0];
  if (!firstBatch || decoded.nextOffset === null || decoded.nextOffset <= firstBatch.baseOffset) {
    throw new KafkaProtocolError('Kafka coordinator record batch has an invalid offset range');
  }
  const offsetDelta = decoded.nextOffset - firstBatch.baseOffset;
  const appendOffset = await offsetLog.append(batch, metadata.leaderEpoch);
  logManager.notifyRecordsAppended();
  const replicated = await logManager.waitForHighWatermark(offsetLog, appendOffset + offsetDelta, 30_000);
  if (!replicated) {
    throw new KafkaProduceError(requestTimedOut, 'Kafka coordinator records were not replicated before the timeout');
  }
  const currentMetadata = logManager.getTopicPartitionMetadata(offsetsTopic)[partition];
  if (currentMetadata?.leaderId !== broker.nodeId || currentMetadata.leaderEpoch !== metadata.leaderEpoch) {
    throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka consumer group coordinator changed during replication');
  }
}

type CoordinatorRecordKey =
  | { readonly kind: 'other'; readonly recordType: number }
  | { readonly kind: 'classic-group'; readonly groupId: string }
  | {
    readonly kind: 'offset-commit';
    readonly groupId: string;
    readonly topic: string;
    readonly partitionIndex: number;
  }
  | { readonly kind: 'consumer-group'; readonly recordKey: KafkaConsumerGroupRecordKey }
  | { readonly kind: 'share-group'; readonly recordKey: KafkaShareGroupRecordKey }
  | { readonly kind: 'streams-group'; readonly recordKey: KafkaStreamsGroupRecordKey };

interface KafkaGroupOffsetLogRecoveryContext {
  readonly logManager: Pick<KafkaLogManager, 'maxBatchBytes'>;
  readonly offsetsPartitions: () => readonly (KafkaPartitionLog | undefined)[];
  readonly offsetLogCursors: Map<number, bigint>;
  readonly pendingOffsetLogCursors: Map<number, bigint>;
  readonly offsetRecoveryTails: Map<number, Promise<void>>;
  readonly abortedOffsetTransactions: Map<number, Map<string, bigint[]>>;
  readonly groups: Map<string, ConsumerGroup>;
  readonly clearPendingTransactionalOffsets: (producerId: bigint, partition: number) => string[];
  readonly hasCommittedOffsets: (groupId: string) => boolean;
  readonly hasPendingTransactionalOffsets: (groupId: string) => boolean;
  readonly createSimpleClassicGroup: (groupId: string) => void;
  readonly addPendingTransactionalOffset: (producerId: bigint, partition: number, offset: PendingOffsetKey) => void;
  readonly applyClassicGroupMetadata: (groupId: string, value: KafkaClassicGroupMetadata | null) => void;
  readonly applyConsumerGroupRecord: (key: KafkaConsumerGroupRecordKey, bytes: Uint8Array | null) => void;
  readonly applyShareGroupRecord: (key: KafkaShareGroupRecordKey, bytes: Uint8Array | null) => void;
  readonly applyStreamsGroupRecord: (key: KafkaStreamsGroupRecordKey, bytes: Uint8Array | null) => void;
  readonly updateOffsetGroupEmptySince: (
    groupId: string,
    wasActive: boolean,
    timestamp: bigint,
    memberRemoved: boolean,
  ) => void;
  readonly isOffsetGroupActive: (groupId: string) => boolean;
  readonly deleteOffset: (groupId: string, topic: string, partition: number) => void;
  readonly setOffset: (groupId: string, topic: string, partition: number, value: OffsetValue) => void;
}

export class KafkaGroupOffsetLogRecovery {
  constructor(private readonly context: KafkaGroupOffsetLogRecoveryContext) {}

  async recoverOffsets(): Promise<void> {
    const partitions = this.context.offsetsPartitions();
    for (let partition = 0; partition < partitions.length; partition += 1) {
      if (!partitions[partition]) {
        continue;
      }
      await this.refreshOffsetLogPartition(partition);
    }
  }

  async refreshOffsetLogPartition(partition: number): Promise<void> {
    const offsetLog = this.context.offsetsPartitions()[partition];
    if (!offsetLog) {
      return;
    }
    const prior = this.context.offsetRecoveryTails.get(partition) ?? Promise.resolve();
    const operation = prior.then(async () => {
      await this.readPendingOffsetLogPartition(partition, offsetLog);
      await this.readCommittedOffsetLog(partition, offsetLog);
    });
    this.context.offsetRecoveryTails.set(partition, operation.then(() => undefined, () => undefined));
    await operation;
  }

  offsetLogNeedsRecovery(partition: number): boolean {
    const offsetLog = this.context.offsetsPartitions()[partition];
    if (!offsetLog) {
      return false;
    }
    const committedCursor = this.context.offsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    const pendingCursor = this.context.pendingOffsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    return committedCursor < offsetLog.logEndOffset || pendingCursor < offsetLog.logEndOffset;
  }

  private async readPendingOffsetLogPartition(partition: number, offsetLog: KafkaPartitionLog): Promise<void> {
    let offset = this.context.pendingOffsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    if (offset < offsetLog.logStartOffset) {
      offset = offsetLog.logStartOffset;
    }
    this.context.pendingOffsetLogCursors.set(partition, offset);
    while (offset < offsetLog.logEndOffset) {
      const fetched = await offsetLog.fetch(offset, this.context.logManager.maxBatchBytes, false, 0);
      if (!fetched.records) {
        if (offset >= offsetLog.logEndOffset) {
          break;
        }
        throw new KafkaProtocolError('Kafka consumer offset log ended before its log end offset');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > offsetLog.logEndOffset) {
        throw new KafkaProtocolError('Kafka consumer offset log has an invalid pending offset sequence');
      }
      const controlMarkers = controlMarkersByOffset(decoded.batches);
      applyPendingOffsetRecords(this.context, partition, decoded.records, controlMarkers);
      offset = decoded.nextOffset;
      this.context.pendingOffsetLogCursors.set(partition, offset);
    }
  }

  private async readCommittedOffsetLog(partition: number, offsetLog: KafkaPartitionLog): Promise<void> {
    let offset = this.context.offsetLogCursors.get(partition) ?? offsetLog.logStartOffset;
    if (offset < offsetLog.logStartOffset) {
      offset = offsetLog.logStartOffset;
    }
    const abortedOffsets = this.context.abortedOffsetTransactions.get(partition) ?? new Map<string, bigint[]>();
    this.context.abortedOffsetTransactions.set(partition, abortedOffsets);
    while (offset < offsetLog.logEndOffset) {
      const fetched = await offsetLog.fetch(offset, this.context.logManager.maxBatchBytes, true, 1);
      if (!fetched.records) {
        if (offset >= fetched.lastStableOffset) {
          break;
        }
        throw new KafkaProtocolError('Kafka consumer offset log ended before its last stable offset');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset ||
        decoded.nextOffset > fetched.lastStableOffset) {
        throw new KafkaProtocolError('Kafka consumer offset log has an invalid stable offset sequence');
      }
      addAbortedOffsetStarts(abortedOffsets, fetched.abortedTransactions ?? []);
      const controlMarkers = controlMarkersByOffset(decoded.batches);
      applyCommittedOffsetRecords(this.context, partition, abortedOffsets, decoded.records, controlMarkers);
      offset = decoded.nextOffset;
      this.context.offsetLogCursors.set(partition, offset);
    }
  }
}

function controlMarkersByOffset(batches: readonly {
  readonly isControlBatch: boolean;
  readonly controlRecordType?: number;
  readonly producerId: bigint;
  readonly baseOffset: bigint;
}[]): ReadonlyMap<string, number> {
  const controlMarkers = new Map<string, number>();
  for (const batch of batches) {
    if (batch.isControlBatch && batch.controlRecordType !== undefined) {
      controlMarkers.set(`${batch.producerId}:${batch.baseOffset}`, batch.controlRecordType);
    }
  }
  return controlMarkers;
}

function addAbortedOffsetStarts(
  abortedOffsets: Map<string, bigint[]>,
  abortedTransactions: readonly { readonly producerId: bigint; readonly firstOffset: bigint }[],
): void {
  for (const aborted of abortedTransactions) {
    const key = aborted.producerId.toString();
    const firstOffsets = abortedOffsets.get(key) ?? [];
    if (firstOffsets.includes(aborted.firstOffset)) {
      continue;
    }
    firstOffsets.push(aborted.firstOffset);
    firstOffsets.sort(compareOrderedScalars);
    abortedOffsets.set(key, firstOffsets);
  }
}

function applyPendingOffsetRecords(
  context: KafkaGroupOffsetLogRecoveryContext,
  partition: number,
  records: readonly KafkaDecodedRecord[],
  controlMarkers: ReadonlyMap<string, number>,
): void {
  for (const record of records) {
    applyPendingOffsetRecord(context, partition, record, controlMarkers);
  }
}

function applyPendingOffsetRecord(
  context: KafkaGroupOffsetLogRecoveryContext,
  partition: number,
  record: KafkaDecodedRecord,
  controlMarkers: ReadonlyMap<string, number>,
): void {
  if (record.isControlBatch) {
    const groupIds = context.clearPendingTransactionalOffsets(record.producerId, partition);
    if (controlMarkers.get(`${record.producerId}:${record.offset}`) === 0) {
      removeAbortedOffsetOnlyGroups(context, groupIds);
    }
    return;
  }
  if (!record.isTransactional || !record.key) {
    return;
  }
  const key = decodeCoordinatorRecordKey(record.key);
  if (key.kind !== 'offset-commit') {
    return;
  }
  if (record.value !== null) {
    context.createSimpleClassicGroup(key.groupId);
  }
  context.addPendingTransactionalOffset(record.producerId, partition, {
    groupId: key.groupId,
    topic: key.topic,
    partitionIndex: key.partitionIndex,
  });
}

function removeAbortedOffsetOnlyGroups(
  context: KafkaGroupOffsetLogRecoveryContext,
  groupIds: readonly string[],
): void {
  for (const groupId of groupIds) {
    if (context.hasCommittedOffsets(groupId) || context.hasPendingTransactionalOffsets(groupId)) {
      continue;
    }
    const group = context.groups.get(groupId);
    if (group?.simple && group.persisted === false && group.members.size === 0) {
      context.groups.delete(groupId);
    }
  }
}

function applyCommittedOffsetRecords(
  context: KafkaGroupOffsetLogRecoveryContext,
  partition: number,
  abortedOffsets: Map<string, bigint[]>,
  records: readonly KafkaDecodedRecord[],
  controlMarkers: ReadonlyMap<string, number>,
): void {
  for (const record of records) {
    applyCommittedOffsetRecord(context, partition, abortedOffsets, record, controlMarkers);
  }
}

function applyCommittedOffsetRecord(
  context: KafkaGroupOffsetLogRecoveryContext,
  partition: number,
  abortedOffsets: Map<string, bigint[]>,
  record: KafkaDecodedRecord,
  controlMarkers: ReadonlyMap<string, number>,
): void {
  if (record.isControlBatch) {
    context.clearPendingTransactionalOffsets(record.producerId, partition);
    if (controlMarkers.get(`${record.producerId}:${record.offset}`) === 0) {
      removeAbortedOffsetStart(abortedOffsets, record.producerId, record.offset);
    }
    return;
  }
  if (isAbortedTransactionalOffsetRecord(abortedOffsets, record)) {
    return;
  }
  if (!record.key) {
    throw new KafkaProtocolError('Kafka consumer offset record has a null key');
  }
  const key = decodeCoordinatorRecordKey(record.key);
  applyCommittedCoordinatorRecord(context, key, record);
}

function removeAbortedOffsetStart(
  abortedOffsets: Map<string, bigint[]>,
  producerId: bigint,
  offset: bigint,
): void {
  const key = producerId.toString();
  const firstOffsets = abortedOffsets.get(key);
  const abortedIndex = firstOffsets?.findIndex((firstOffset) => firstOffset <= offset) ?? -1;
  if (!firstOffsets || abortedIndex < 0) {
    return;
  }
  firstOffsets.splice(abortedIndex, 1);
  if (firstOffsets.length === 0) {
    abortedOffsets.delete(key);
  }
}

function isAbortedTransactionalOffsetRecord(
  abortedOffsets: Map<string, bigint[]>,
  record: KafkaDecodedRecord,
): boolean {
  return record.isTransactional && (abortedOffsets.get(record.producerId.toString()) ?? [])
    .some((firstOffset) => firstOffset <= record.offset);
}

function applyCommittedCoordinatorRecord(
  context: KafkaGroupOffsetLogRecoveryContext,
  key: CoordinatorRecordKey,
  record: KafkaDecodedRecord,
): void {
  switch (key.kind) {
    case 'classic-group':
      applyClassicGroupMetadataRecord(context, key.groupId, record);
      return;
    case 'consumer-group':
      applyConsumerGroupRecord(context, key.recordKey, record);
      return;
    case 'share-group':
      context.applyShareGroupRecord(key.recordKey, record.value);
      return;
    case 'streams-group':
      context.applyStreamsGroupRecord(key.recordKey, record.value);
      return;
    case 'offset-commit':
      applyOffsetCommitRecord(context, key, record.value);
      return;
    case 'other':
      return;
  }
}

function applyClassicGroupMetadataRecord(
  context: KafkaGroupOffsetLogRecoveryContext,
  groupId: string,
  record: KafkaDecodedRecord,
): void {
  const wasActive = context.isOffsetGroupActive(groupId);
  const metadata = record.value === null ? null : decodeKafkaClassicGroupMetadataValue(record.value);
  context.applyClassicGroupMetadata(groupId, metadata);
  context.updateOffsetGroupEmptySince(groupId, wasActive, record.timestamp, record.value === null);
}

function applyConsumerGroupRecord(
  context: KafkaGroupOffsetLogRecoveryContext,
  key: KafkaConsumerGroupRecordKey,
  record: KafkaDecodedRecord,
): void {
  const wasActive = context.isOffsetGroupActive(key.groupId);
  context.applyConsumerGroupRecord(key, record.value);
  context.updateOffsetGroupEmptySince(
    key.groupId,
    wasActive,
    record.timestamp,
    key.type === 'member-metadata' && record.value === null,
  );
}

function applyOffsetCommitRecord(
  context: KafkaGroupOffsetLogRecoveryContext,
  key: Extract<CoordinatorRecordKey, { readonly kind: 'offset-commit' }>,
  value: Uint8Array | null,
): void {
  if (value === null) {
    context.deleteOffset(key.groupId, key.topic, key.partitionIndex);
    return;
  }
  const offset = decodeOffsetCommitValue(value);
  context.createSimpleClassicGroup(key.groupId);
  context.setOffset(key.groupId, key.topic, key.partitionIndex, offset);
}

function decodeCoordinatorRecordKey(bytes: Uint8Array): CoordinatorRecordKey {
  const decoder = new KafkaDecoder(bytes);
  const recordType = decoder.readInt16();
  if (recordType !== 1) {
    return decodeNonOffsetCoordinatorRecordKey(decoder, recordType);
  }
  return decodeOffsetCoordinatorRecordKey(decoder);
}

function decodeNonOffsetCoordinatorRecordKey(decoder: KafkaDecoder, recordType: number): CoordinatorRecordKey {
  const recordBody = decoder.readRawBytes(decoder.remaining);
  const classicGroupRecordKey = decodeKafkaClassicGroupMetadataKey(recordType, recordBody);
  if (classicGroupRecordKey !== null) {
    return { kind: 'classic-group', groupId: classicGroupRecordKey.groupId };
  }
  const consumerGroupRecordKey = decodeConsumerGroupRecordKey(recordType, recordBody);
  if (consumerGroupRecordKey !== null) {
    return { kind: 'consumer-group', recordKey: consumerGroupRecordKey };
  }
  const shareGroupRecordKey = decodeShareGroupRecordKey(recordType, recordBody);
  if (shareGroupRecordKey !== null) {
    return { kind: 'share-group', recordKey: shareGroupRecordKey };
  }
  const streamsGroupRecordKey = decodeStreamsGroupRecordKey(recordType, recordBody);
  return streamsGroupRecordKey === null
    ? { kind: 'other', recordType }
    : { kind: 'streams-group', recordKey: streamsGroupRecordKey };
}

function decodeOffsetCoordinatorRecordKey(decoder: KafkaDecoder): CoordinatorRecordKey {
  const key = {
    kind: 'offset-commit' as const,
    groupId: decoder.readString(),
    topic: decoder.readString(),
    partitionIndex: decoder.readInt32(),
  };
  decoder.expectEnd('Kafka OffsetCommitKey record');
  if (key.groupId.length === 0 || key.topic.length === 0 || key.partitionIndex < 0) {
    throw new KafkaProtocolError('Kafka consumer offset log contains an invalid OffsetCommitKey');
  }
  return key;
}

function decodeOffsetCommitValue(bytes: Uint8Array): OffsetValue {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version < 0 || version > 4) {
    throw new KafkaProtocolError(`Kafka consumer offset log contains unsupported value version ${version}`);
  }
  const offset = decoder.readInt64();
  const leaderEpoch = version >= 3 ? decoder.readInt32() : -1;
  const metadata = version >= 4 ? decoder.readCompactString() : decoder.readString();
  const commitTimestamp = decoder.readInt64();
  const expiresAt = offsetExpirationTimestamp(decoder, version, commitTimestamp);
  const topicId = version >= 4 ? decodeTopicIdTag(decoder.readTaggedFields()) : undefined;
  decoder.expectEnd('Kafka OffsetCommitValue record');
  return {
    offset,
    leaderEpoch,
    metadata,
    committedAt: commitTimestamp,
    retentionMs: expiresAt - commitTimestamp,
    expiresAt,
    ...(topicId === undefined ? {} : { topicId }),
  };
}

function offsetExpirationTimestamp(decoder: KafkaDecoder, version: number, commitTimestamp: bigint): bigint {
  let expiresAt = commitTimestamp + BigInt(defaultOffsetRetentionMs);
  if (version !== 1) {
    return expiresAt;
  }
  const explicitExpiration = decoder.readInt64();
  if (explicitExpiration !== -1n) {
    expiresAt = explicitExpiration;
  }
  return expiresAt;
}

function decodeTopicIdTag(fields: ReadonlyMap<number, Uint8Array>): string | undefined {
  const topicIdBytes = fields.get(0);
  if (topicIdBytes === undefined) {
    return undefined;
  }
  if (topicIdBytes.byteLength !== 16) {
    throw new KafkaProtocolError('Kafka OffsetCommitValue topic ID tag must contain 16 bytes');
  }
  return Buffer.from(topicIdBytes).toString('base64url');
}
