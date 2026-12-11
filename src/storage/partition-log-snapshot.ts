import { KafkaProtocolError } from '../errors.js';
import { crc32c } from '../protocol/crc32c.js';
import {
  indexChecksumBytes,
  leaderEpochEntryBytes,
  legacyPartitionStateMagic,
  legacyProducerStateEntryBytes,
  maxProducerSequence,
  maxRecentProducerBatches,
  partitionStateHeaderBytes,
  partitionStateMagic,
  producerStateEntryBytes,
  producerStateEntryHeaderBytes,
} from './partition-log-format.js';
import type { LeaderEpochEndOffset, ProducerState, RecentProducerBatch } from './partition-log-internal.js';

interface SnapshotHeader {
  readonly legacyFormat: boolean;
  readonly snapshotOffset: bigint;
  readonly producerCount: number;
  readonly leaderEpochCount: number;
  readonly producerEntryBytes: number;
  readonly producerEntryHeaderBytes: number;
}

export interface ParsedPartitionStateSnapshot {
  readonly snapshotOffset: bigint;
  readonly producers: ReadonlyMap<bigint, ProducerState>;
  readonly leaderEpochs: readonly LeaderEpochEndOffset[];
}

function snapshotError(topic: string, partition: number, message: string): KafkaProtocolError {
  return new KafkaProtocolError(`Kafka producer state for ${topic}-${partition} ${message}`);
}

function readSnapshotHeader(checkpoint: Buffer, topic: string, partition: number): SnapshotHeader {
  const magic = checkpoint.subarray(0, partitionStateMagic.byteLength);
  const version = checkpoint.byteLength >= 6 ? checkpoint.readUInt16BE(4) : -1;
  const legacyFormat = magic.equals(legacyPartitionStateMagic) && version === 1;
  const currentFormat = magic.equals(partitionStateMagic) && version === 2;
  if (checkpoint.byteLength < partitionStateHeaderBytes + indexChecksumBytes ||
    (!legacyFormat && !currentFormat)) {
    throw snapshotError(topic, partition, 'has an invalid format');
  }

  const producerEntryBytes = legacyFormat ? legacyProducerStateEntryBytes : producerStateEntryBytes;
  const producerCount = checkpoint.readUInt32BE(16);
  const leaderEpochCount = checkpoint.readUInt32BE(20);
  const contentLength = partitionStateHeaderBytes + producerCount * producerEntryBytes +
    leaderEpochCount * leaderEpochEntryBytes;
  if (!Number.isSafeInteger(contentLength) || contentLength + indexChecksumBytes !== checkpoint.byteLength ||
    checkpoint.readUInt32BE(contentLength) !== crc32c(checkpoint.subarray(0, contentLength))) {
    throw snapshotError(topic, partition, 'has an invalid checksum or length');
  }

  const snapshotOffset = checkpoint.readBigInt64BE(8);
  if (snapshotOffset < 0n) {
    throw snapshotError(topic, partition, 'has an invalid offset');
  }
  return {
    legacyFormat,
    snapshotOffset,
    producerCount,
    leaderEpochCount,
    producerEntryBytes,
    producerEntryHeaderBytes: legacyFormat ? 20 : producerStateEntryHeaderBytes,
  };
}

function readRecentBatchHistory(
  checkpoint: Buffer,
  position: number,
  recentBatchCount: number,
  entryHeaderBytes: number,
  snapshotOffset: bigint,
  topic: string,
  partition: number,
): RecentProducerBatch[] {
  const recentBatches: RecentProducerBatch[] = [];
  for (let batchIndex = 0; batchIndex < recentBatchCount; batchIndex += 1) {
    const batchPosition = position + entryHeaderBytes + batchIndex * 16;
    const firstSequence = checkpoint.readInt32BE(batchPosition);
    const lastSequence = checkpoint.readInt32BE(batchPosition + 4);
    const baseOffset = checkpoint.readBigInt64BE(batchPosition + 8);
    const previousBatch = recentBatches[recentBatches.length - 1];
    if (firstSequence < 0 || firstSequence >= maxProducerSequence || lastSequence < 0 ||
      lastSequence >= maxProducerSequence || baseOffset < 0n || baseOffset >= snapshotOffset ||
      (previousBatch && (baseOffset <= previousBatch.baseOffset ||
        (previousBatch.lastSequence + 1) % maxProducerSequence !== firstSequence))) {
      throw snapshotError(topic, partition, 'contains invalid batch history');
    }
    recentBatches.push({ firstSequence, lastSequence, baseOffset });
  }
  return recentBatches;
}

function readProducerStateEntry(
  checkpoint: Buffer,
  position: number,
  header: SnapshotHeader,
  topic: string,
  partition: number,
): readonly [bigint, ProducerState] {
  const producerId = checkpoint.readBigInt64BE(position);
  const epoch = checkpoint.readInt32BE(position + 8);
  const lastSequence = checkpoint.readInt32BE(position + 12);
  const coordinatorEpoch = header.legacyFormat ? -1 : checkpoint.readInt32BE(position + 16);
  const lastTimestamp = header.legacyFormat ? -1n : checkpoint.readBigInt64BE(position + 20);
  const recentBatchCount = checkpoint.readUInt8(position + (header.legacyFormat ? 16 : 28));
  if (producerId < 0n || epoch < 0 || lastSequence < (header.legacyFormat ? 0 : -1) ||
    lastSequence >= maxProducerSequence || coordinatorEpoch < -1 || lastTimestamp < -1n ||
    recentBatchCount > maxRecentProducerBatches || (header.legacyFormat && recentBatchCount < 1) ||
    (recentBatchCount === 0 && lastSequence !== -1)) {
    throw snapshotError(topic, partition, 'contains an invalid producer entry');
  }

  const recentBatches = readRecentBatchHistory(
    checkpoint,
    position,
    recentBatchCount,
    header.producerEntryHeaderBytes,
    header.snapshotOffset,
    topic,
    partition,
  );
  const lastBatch = recentBatches.at(-1);
  if ((lastBatch !== undefined && lastBatch.lastSequence !== lastSequence)) {
    throw snapshotError(topic, partition, 'contains inconsistent producer history');
  }
  return [producerId, { epoch, lastSequence, lastTimestamp, coordinatorEpoch, recentBatches }];
}

function readProducerStates(
  checkpoint: Buffer,
  header: SnapshotHeader,
  topic: string,
  partition: number,
): Map<bigint, ProducerState> {
  const producers = new Map<bigint, ProducerState>();
  let position = partitionStateHeaderBytes;
  for (let producerIndex = 0; producerIndex < header.producerCount; producerIndex += 1) {
    const [producerId, state] = readProducerStateEntry(checkpoint, position, header, topic, partition);
    if (producers.has(producerId)) {
      throw snapshotError(topic, partition, 'contains inconsistent producer history');
    }
    producers.set(producerId, state);
    position += header.producerEntryBytes;
  }
  return producers;
}

function readLeaderEpochs(
  checkpoint: Buffer,
  header: SnapshotHeader,
  topic: string,
  partition: number,
): LeaderEpochEndOffset[] {
  const leaderEpochs: LeaderEpochEndOffset[] = [];
  let position = partitionStateHeaderBytes + header.producerCount * header.producerEntryBytes;
  for (let epochIndex = 0; epochIndex < header.leaderEpochCount; epochIndex += 1) {
    const epoch = checkpoint.readInt32BE(position);
    const endOffset = checkpoint.readBigInt64BE(position + 4);
    const previous = leaderEpochs.at(-1);
    if (epoch < 0 || endOffset < 0n || endOffset > header.snapshotOffset ||
      (previous !== undefined && (epoch <= previous.epoch || endOffset <= previous.endOffset))) {
      throw snapshotError(topic, partition, 'contains invalid leader epoch history');
    }
    leaderEpochs.push({ epoch, endOffset });
    position += leaderEpochEntryBytes;
  }
  return leaderEpochs;
}

export function parsePartitionStateSnapshot(
  checkpoint: Buffer,
  topic: string,
  partition: number,
): ParsedPartitionStateSnapshot {
  const header = readSnapshotHeader(checkpoint, topic, partition);
  return {
    snapshotOffset: header.snapshotOffset,
    producers: readProducerStates(checkpoint, header, topic, partition),
    leaderEpochs: readLeaderEpochs(checkpoint, header, topic, partition),
  };
}
