import {
  duplicateSequenceNumber,
  invalidProducerEpoch,
  invalidRecord,
  invalidTransactionState,
  messageTooLarge,
  outOfOrderSequenceNumber,
  transactionCoordinatorFenced,
} from '../protocol/error-codes.js';
import { randomBytes } from 'node:crypto';
import { mkdir, open, readFile, readdir, rename, stat, unlink, type FileHandle } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { crc32c } from '../protocol/crc32c.js';
import {
  decodeRecordSetWithPosition,
  filterRecordBatchByRemovedOffsets,
  filterRecordBatchFromOffset,
} from '../protocol/record-batch.js';
import { StoredBatchIndex, type StoredBatch } from './stored-batch-index.js';

const batchHeaderBytes = 12;
const minimumBatchLength = 49;
const maxProducerSequence = 0x8000_0000;
const maxRecentProducerBatches = 5;
const defaultSegmentBytes = 1024 * 1024 * 1024;
const defaultSegmentMs = 604_800_000n;
const defaultMinCleanableDirtyRatio = 0.5;
const defaultMinCompactionLagMs = 0n;
const defaultMaxCompactionLagMs = 0x7fff_ffff_ffff_ffffn;
const defaultProducerIdExpirationMs = 86_400_000;
const defaultIndexIntervalBytes = 4096;
const maxBatchedAppendBytes = 4 * 1024 * 1024;
const maxBatchedAppendRequests = 256;



const maxBuffersPerWrite = 64;
const recoveryReadBufferBytes = 1024 * 1024;
const legacyHighWatermarkMagic = Buffer.from('KHW1', 'ascii');
const legacyHighWatermarkBytes = 12;
const highWatermarkMagic = Buffer.from('KHW2', 'ascii');
const highWatermarkBytes = 16;
const logStartOffsetMagic = Buffer.from('KLS1', 'ascii');
const logStartOffsetBytes = 16;
const cleanerOffsetMagic = Buffer.from('KCC1', 'ascii');
const cleanerOffsetBytes = 16;
const offsetIndexMagic = Buffer.from('KOF1', 'ascii');
const timeIndexMagic = Buffer.from('KTI1', 'ascii');
const transactionIndexMagic = Buffer.from('KTN1', 'ascii');
const batchIndexMagic = Buffer.from('KBI1', 'ascii');
const cleanShutdownMagic = Buffer.from('KCL1', 'ascii');
const indexHeaderBytes = 20;
const indexChecksumBytes = 4;
const batchIndexHeaderBytes = 28;
const batchIndexEntryBytes = 48;
const cleanShutdownHeaderBytes = 12;
const cleanShutdownEntryBytes = 40;
const cleanShutdownMaximumBytes = 64 * 1024 * 1024;
const minimumBatchBytes = batchHeaderBytes + minimumBatchLength;
const legacyPartitionStateMagic = Buffer.from('KPS1', 'ascii');
const partitionStateMagic = Buffer.from('KPS2', 'ascii');
const snapshotInstallMagic = Buffer.from('KSI1', 'ascii');
const snapshotInstallMarkerBytes = 22;
const logTruncationMagic = Buffer.from('KTR1', 'ascii');
const logTruncationMarkerBytes = 35;
const partitionStateHeaderBytes = 24;
const legacyProducerStateEntryBytes = 20 + maxRecentProducerBatches * 16;
const producerStateEntryHeaderBytes = 32;
const producerStateEntryBytes = producerStateEntryHeaderBytes + maxRecentProducerBatches * 16;
const leaderEpochEntryBytes = 12;

interface OffsetIndexEntry {
  readonly offset: bigint;
  readonly position: number;
}

interface TimeIndexEntry {
  readonly timestamp: bigint;
  readonly offset: bigint;
  readonly position: number;
}

interface LogSegment {
  readonly baseOffset: bigint;
  readonly path: string;
  file: FileHandle;
  readonly createdAtMs: number;
  readonly offsetIndexEntries: OffsetIndexEntry[];
  readonly timeIndexEntries: TimeIndexEntry[];
  readonly transactionIndexEntries: AbortedTransaction[];
  size: number;
  firstBatchTimestamp: bigint | null | undefined;
  bytesSinceLastIndexEntry: number;
  indexDirty: boolean;
  indexFailed: boolean;
  maxTimestampSoFar: bigint;
  maxTimestampOffset: bigint;
  maxTimestampPosition: number;
  batchIndexChecksum: number | undefined;
}

interface CleanShutdownSegment {
  readonly baseOffset: bigint;
  readonly dataSize: number;
  readonly mtimeNs: bigint;
  readonly ctimeNs: bigint;
  readonly batchCount: number;
  readonly batchIndexChecksum: number;
}

interface LogTruncationPlan {
  readonly offset: bigint;
  readonly targetSegment: LogSegment;
  readonly keepBatchCount: number;
  readonly keepSegmentCount: number;
  readonly truncatePosition: number;
}

interface PendingAppendRequest {
  readonly recordSet: Uint8Array;
  readonly offsetSpan: bigint;
  readonly resolve: (baseOffset: bigint) => void;
  readonly reject: (cause: unknown) => void;
}

interface PendingAppendGroup {
  readonly leaderEpoch: number | undefined;
  readonly requests: PendingAppendRequest[];
  byteLength: number;
  sealed: boolean;
}

interface LogTruncationMarker {
  readonly offset: bigint;
  readonly segmentBaseOffset: bigint;
  readonly truncatePosition: number;
  readonly legacySegment: boolean;
}

interface RecentProducerBatch {
  readonly firstSequence: number;
  readonly lastSequence: number;
  readonly baseOffset: bigint;
}

interface ProducerState {
  readonly epoch: number;
  readonly lastSequence: number;
  readonly lastTimestamp: bigint;
  readonly coordinatorEpoch: number;
  readonly recentBatches: readonly RecentProducerBatch[];
}

interface LeaderEpochEndOffset {
  readonly epoch: number;
  readonly endOffset: bigint;
}

function createLogSegment(
  baseOffset: bigint,
  path: string,
  file: FileHandle,
  size: number,
  createdAtMs = Date.now(),
): LogSegment {
  return {
    baseOffset,
    path,
    file,
    createdAtMs,
    size,
    offsetIndexEntries: [],
    timeIndexEntries: [],
    transactionIndexEntries: [],
    bytesSinceLastIndexEntry: 0,
    indexDirty: false,
    indexFailed: false,
    firstBatchTimestamp: undefined,
    maxTimestampSoFar: -1n,
    maxTimestampOffset: -1n,
    maxTimestampPosition: 0,
    batchIndexChecksum: undefined,
  };
}

function cleanShutdownPath(path: string): string {
  return path + '.clean';
}

function encodeBatchIndexEntry(batch: StoredBatch): Buffer {
  const entry = Buffer.alloc(batchIndexEntryBytes);
  let flags = 0;
  if (batch.isTransactional) {
    flags |= 1;
  }
  if (batch.isControlBatch) {
    flags |= 2;
  }
  if (batch.controlRecordType !== undefined) {
    flags |= 4;
  }
  if (batch.coordinatorEpoch !== undefined) {
    flags |= 8;
  }
  entry.writeBigInt64BE(batch.baseOffset, 0);
  entry.writeInt32BE(batch.leaderEpoch, 8);
  entry.writeBigInt64BE(batch.maxTimestamp, 12);
  entry.writeBigInt64BE(batch.producerId, 20);
  entry.writeInt16BE(batch.producerEpoch, 28);
  entry.writeInt32BE(batch.baseSequence, 30);
  entry.writeInt32BE(batch.lastOffsetDelta, 34);
  entry.writeUInt8(flags, 38);
  entry.writeUInt8(batch.controlRecordType ?? 0, 39);
  entry.writeInt32BE(batch.coordinatorEpoch ?? 0, 40);
  entry.writeUInt32BE(batch.byteLength, 44);
  return entry;
}

function decodeBatchIndexEntry(
  entry: Buffer,
  expectedSegmentBaseOffset: bigint,
  expectedPosition: number,
): StoredBatch {
  const flags = entry.readUInt8(38);
  const baseOffset = entry.readBigInt64BE(0);
  const lastOffsetDelta = entry.readInt32BE(34);
  const batch: StoredBatch = {
    baseOffset,
    endOffset: baseOffset + BigInt(lastOffsetDelta) + 1n,
    leaderEpoch: entry.readInt32BE(8),
    maxTimestamp: entry.readBigInt64BE(12),
    producerId: entry.readBigInt64BE(20),
    producerEpoch: entry.readInt16BE(28),
    baseSequence: entry.readInt32BE(30),
    lastOffsetDelta,
    isTransactional: (flags & 1) !== 0,
    isControlBatch: (flags & 2) !== 0,
    ...((flags & 4) === 0 ? {} : { controlRecordType: entry.readUInt8(39) }),
    ...((flags & 8) === 0 ? {} : { coordinatorEpoch: entry.readInt32BE(40) }),
    segmentBaseOffset: expectedSegmentBaseOffset,
    position: expectedPosition,
    byteLength: entry.readUInt32BE(44),
  };
  if ((flags & 0xf0) !== 0 || batch.baseOffset < 0n || batch.endOffset <= batch.baseOffset ||
    batch.endOffset > 0x7fff_ffff_ffff_ffffn ||
    batch.leaderEpoch < -1 || batch.maxTimestamp < -1n || batch.producerId < -1n ||
    batch.producerEpoch < -1 || batch.baseSequence < -1 || batch.lastOffsetDelta < 0 ||
    (batch.coordinatorEpoch !== undefined && batch.coordinatorEpoch < -1) ||
    (batch.isTransactional && batch.producerId < 0n) ||
    batch.endOffset !== batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n ||
    batch.segmentBaseOffset !== expectedSegmentBaseOffset || batch.byteLength < minimumBatchBytes ||
    (batch.controlRecordType !== undefined && (!batch.isControlBatch ||
      (batch.controlRecordType !== 0 && batch.controlRecordType !== 1)))) {
    throw new KafkaProtocolError('Kafka partition batch index contains invalid batch metadata');
  }
  return batch;
}

function encodeCleanShutdownMarker(segments: readonly CleanShutdownSegment[]): Buffer {
  const contentLength = cleanShutdownHeaderBytes + segments.length * cleanShutdownEntryBytes;
  const marker = Buffer.alloc(contentLength + indexChecksumBytes);
  cleanShutdownMagic.copy(marker);
  marker.writeUInt16BE(1, 4);
  marker.writeUInt32BE(segments.length, 8);
  let position = cleanShutdownHeaderBytes;
  for (const segment of segments) {
    marker.writeBigInt64BE(segment.baseOffset, position);
    marker.writeBigUInt64BE(BigInt(segment.dataSize), position + 8);
    marker.writeBigUInt64BE(segment.mtimeNs, position + 16);
    marker.writeBigUInt64BE(segment.ctimeNs, position + 24);
    marker.writeUInt32BE(segment.batchCount, position + 32);
    marker.writeUInt32BE(segment.batchIndexChecksum, position + 36);
    position += cleanShutdownEntryBytes;
  }
  marker.writeUInt32BE(crc32c(marker.subarray(0, contentLength)), contentLength);
  return marker;
}

function decodeCleanShutdownMarker(bytes: Buffer): CleanShutdownSegment[] {
  if (bytes.byteLength < cleanShutdownHeaderBytes + indexChecksumBytes ||
    !bytes.subarray(0, cleanShutdownMagic.byteLength).equals(cleanShutdownMagic) ||
    bytes.readUInt16BE(4) !== 1 || bytes.readUInt16BE(6) !== 0) {
    throw new KafkaProtocolError('Kafka clean shutdown marker has an invalid format');
  }
  const segmentCount = bytes.readUInt32BE(8);
  const contentLength = cleanShutdownHeaderBytes + segmentCount * cleanShutdownEntryBytes;
  if (!Number.isSafeInteger(contentLength) || contentLength + indexChecksumBytes !== bytes.byteLength ||
    bytes.readUInt32BE(contentLength) !== crc32c(bytes.subarray(0, contentLength))) {
    throw new KafkaProtocolError('Kafka clean shutdown marker has an invalid checksum or length');
  }
  const segments: CleanShutdownSegment[] = [];
  let position = cleanShutdownHeaderBytes;
  for (let index = 0; index < segmentCount; index += 1) {
    const baseOffset = bytes.readBigInt64BE(position);
    const dataSize = bytes.readBigUInt64BE(position + 8);
    const mtimeNs = bytes.readBigUInt64BE(position + 16);
    const ctimeNs = bytes.readBigUInt64BE(position + 24);
    const batchCount = bytes.readUInt32BE(position + 32);
    const batchIndexChecksum = bytes.readUInt32BE(position + 36);
    const previous = segments[index - 1];
    if (baseOffset < 0n || (previous && baseOffset <= previous.baseOffset) ||
      dataSize > BigInt(Number.MAX_SAFE_INTEGER) || batchCount > Number(dataSize / BigInt(minimumBatchBytes))) {
      throw new KafkaProtocolError('Kafka clean shutdown marker contains invalid segment metadata');
    }
    segments.push({
      baseOffset,
      dataSize: Number(dataSize),
      mtimeNs,
      ctimeNs,
      batchCount,
      batchIndexChecksum,
    });
    position += cleanShutdownEntryBytes;
  }
  return segments;
}

function replaceArrayContents<Value>(target: Value[], source: readonly Value[]): void {
  target.length = 0;
  for (const value of source) {
    target.push(value);
  }
}

function encodeOffsetIndex(segment: LogSegment): Buffer {
  const entries = segment.offsetIndexEntries;
  const entryBytes = 12;
  const checksumPosition = indexHeaderBytes + entries.length * entryBytes;
  const index = Buffer.alloc(checksumPosition + indexChecksumBytes);
  offsetIndexMagic.copy(index, 0);
  index.writeUInt16BE(1, 4);
  index.writeUInt32BE(entries.length, 8);
  index.writeBigInt64BE(segment.baseOffset, 12);
  for (let indexEntry = 0; indexEntry < entries.length; indexEntry += 1) {
    const entry = entries[indexEntry];
    if (!entry || entry.position < 0 || entry.position > 0xffff_ffff) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid offset index entry`);
    }
    const position = indexHeaderBytes + indexEntry * entryBytes;
    index.writeBigInt64BE(entry.offset, position);
    index.writeUInt32BE(entry.position, position + 8);
  }
  index.writeUInt32BE(crc32c(index.subarray(0, checksumPosition)), checksumPosition);
  return index;
}

function encodeTimeIndex(segment: LogSegment): Buffer {
  const entries = segment.timeIndexEntries;
  const entryBytes = 20;
  const checksumPosition = indexHeaderBytes + entries.length * entryBytes;
  const index = Buffer.alloc(checksumPosition + indexChecksumBytes);
  timeIndexMagic.copy(index, 0);
  index.writeUInt16BE(1, 4);
  index.writeUInt32BE(entries.length, 8);
  index.writeBigInt64BE(segment.baseOffset, 12);
  for (let indexEntry = 0; indexEntry < entries.length; indexEntry += 1) {
    const entry = entries[indexEntry];
    if (!entry || entry.position < 0 || entry.position > 0xffff_ffff) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid time index entry`);
    }
    const position = indexHeaderBytes + indexEntry * entryBytes;
    index.writeBigInt64BE(entry.timestamp, position);
    index.writeBigInt64BE(entry.offset, position + 8);
    index.writeUInt32BE(entry.position, position + 16);
  }
  index.writeUInt32BE(crc32c(index.subarray(0, checksumPosition)), checksumPosition);
  return index;
}

function encodeTransactionIndex(segment: LogSegment): Buffer {
  const entries = segment.transactionIndexEntries;
  const entryBytes = 24;
  const checksumPosition = indexHeaderBytes + entries.length * entryBytes;
  const index = Buffer.alloc(checksumPosition + indexChecksumBytes);
  transactionIndexMagic.copy(index, 0);
  index.writeUInt16BE(1, 4);
  index.writeUInt32BE(entries.length, 8);
  index.writeBigInt64BE(segment.baseOffset, 12);
  for (let indexEntry = 0; indexEntry < entries.length; indexEntry += 1) {
    const entry = entries[indexEntry];
    if (!entry) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid transaction index entry`);
    }
    const position = indexHeaderBytes + indexEntry * entryBytes;
    index.writeBigInt64BE(entry.producerId, position);
    index.writeBigInt64BE(entry.firstOffset, position + 8);
    index.writeBigInt64BE(entry.markerOffset, position + 16);
  }
  index.writeUInt32BE(crc32c(index.subarray(0, checksumPosition)), checksumPosition);
  return index;
}

function encodePartitionStateSnapshot(
  offset: bigint,
  producers: ReadonlyMap<bigint, ProducerState>,
  leaderEpochs: readonly LeaderEpochEndOffset[],
): Buffer {
  const contentLength = partitionStateHeaderBytes + producers.size * producerStateEntryBytes +
    leaderEpochs.length * leaderEpochEntryBytes;
  const checkpoint = Buffer.alloc(contentLength + indexChecksumBytes);
  partitionStateMagic.copy(checkpoint, 0);
  checkpoint.writeUInt16BE(2, 4);
  checkpoint.writeBigInt64BE(offset, 8);
  checkpoint.writeUInt32BE(producers.size, 16);
  checkpoint.writeUInt32BE(leaderEpochs.length, 20);
  let position = partitionStateHeaderBytes;
  for (const [producerId, state] of producers) {
    const lastBatch = state.recentBatches[state.recentBatches.length - 1];
    if (producerId < 0n || state.epoch < 0 || state.lastSequence < -1 ||
      state.lastSequence >= maxProducerSequence || state.lastTimestamp < -1n || state.coordinatorEpoch < -1 ||
      state.recentBatches.length > maxRecentProducerBatches ||
      (state.recentBatches.length === 0 ? state.lastSequence !== -1 : lastBatch?.lastSequence !== state.lastSequence)) {
      throw new KafkaProtocolError('Kafka producer state snapshot contains invalid producer state');
    }
    checkpoint.writeBigInt64BE(producerId, position);
    checkpoint.writeInt32BE(state.epoch, position + 8);
    checkpoint.writeInt32BE(state.lastSequence, position + 12);
    checkpoint.writeInt32BE(state.coordinatorEpoch, position + 16);
    checkpoint.writeBigInt64BE(state.lastTimestamp, position + 20);
    checkpoint.writeUInt8(state.recentBatches.length, position + 28);
    for (let batchIndex = 0; batchIndex < state.recentBatches.length; batchIndex += 1) {
      const batch = state.recentBatches[batchIndex];
      if (!batch) {
        throw new KafkaProtocolError('Kafka producer state snapshot contains an incomplete batch history');
      }
      const batchPosition = position + producerStateEntryHeaderBytes + batchIndex * 16;
      checkpoint.writeInt32BE(batch.firstSequence, batchPosition);
      checkpoint.writeInt32BE(batch.lastSequence, batchPosition + 4);
      checkpoint.writeBigInt64BE(batch.baseOffset, batchPosition + 8);
    }
    position += producerStateEntryBytes;
  }
  for (const entry of leaderEpochs) {
    checkpoint.writeInt32BE(entry.epoch, position);
    checkpoint.writeBigInt64BE(entry.endOffset, position + 4);
    position += leaderEpochEntryBytes;
  }
  checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, contentLength)), contentLength);
  return checkpoint;
}

function metadataSnapshotInstallMarkerPath(path: string): string {
  return `${path}.snapshot-install`;
}

function metadataSnapshotInstallStagingPath(path: string, offset: bigint): string {
  return `${path}.snapshot-install.${offset.toString().padStart(20, '0')}`;
}

function metadataSnapshotInstallSegmentPath(path: string, offset: bigint): string {
  return `${path}.segment.${offset.toString().padStart(20, '0')}`;
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, 'r');
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function writeBufferVectors(file: FileHandle, buffers: readonly Buffer[]): Promise<number> {
  let bufferIndex = 0;
  let bufferOffset = 0;
  let totalBytesWritten = 0;
  while (bufferIndex < buffers.length) {
    while (bufferIndex < buffers.length && bufferOffset === buffers[bufferIndex]?.byteLength) {
      bufferIndex += 1;
      bufferOffset = 0;
    }
    if (bufferIndex >= buffers.length) {
      break;
    }
    const pending: Buffer[] = [];
    const endIndex = Math.min(bufferIndex + maxBuffersPerWrite, buffers.length);
    for (let index = bufferIndex; index < endIndex; index += 1) {
      const buffer = buffers[index];
      if (buffer) {
        pending.push(index === bufferIndex && bufferOffset > 0 ? buffer.subarray(bufferOffset) : buffer);
      }
    }
    const requestedBytes = pending.reduce((total, buffer) => total + buffer.byteLength, 0);
    const { bytesWritten } = await file.writev(pending);
    if (bytesWritten <= 0 || bytesWritten > requestedBytes) {
      throw new Error('Kafka log append write did not make valid progress');
    }
    totalBytesWritten += bytesWritten;
    let unconsumedWriteBytes = bytesWritten;
    while (unconsumedWriteBytes > 0) {
      const buffer = buffers[bufferIndex];
      if (!buffer) {
        throw new Error('Kafka log append write exceeded its batch buffers');
      }
      const remainingBufferBytes = buffer.byteLength - bufferOffset;
      if (unconsumedWriteBytes >= remainingBufferBytes) {
        unconsumedWriteBytes -= remainingBufferBytes;
        bufferIndex += 1;
        bufferOffset = 0;
      } else {
        bufferOffset += unconsumedWriteBytes;
        unconsumedWriteBytes = 0;
      }
    }
  }
  return totalBytesWritten;
}

async function writeDurableFile(path: string, contents: Uint8Array): Promise<void> {
  const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
  let file: FileHandle | undefined;
  try {
    file = await open(temporaryPath, 'wx', 0o600);
    await file.writeFile(contents);
    await file.sync();
    await file.close();
    file = undefined;
    await rename(temporaryPath, path);
    await syncDirectory(dirname(path));
  } catch (cause) {
    await file?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    throw cause;
  }
}

function encodeMetadataSnapshotInstallMarker(offset: bigint, epoch: number): Buffer {
  const marker = Buffer.alloc(snapshotInstallMarkerBytes);
  snapshotInstallMagic.copy(marker);
  marker.writeUInt16BE(1, 4);
  marker.writeBigInt64BE(offset, 6);
  marker.writeInt32BE(epoch, 14);
  marker.writeUInt32BE(crc32c(marker.subarray(0, 18)), 18);
  return marker;
}

function decodeMetadataSnapshotInstallMarker(bytes: Buffer): { readonly offset: bigint; readonly epoch: number } {
  if (bytes.byteLength !== snapshotInstallMarkerBytes ||
    !bytes.subarray(0, snapshotInstallMagic.byteLength).equals(snapshotInstallMagic) ||
    bytes.readUInt16BE(4) !== 1 || bytes.readUInt32BE(18) !== crc32c(bytes.subarray(0, 18))) {
    throw new KafkaProtocolError('Kafka metadata snapshot install marker has an invalid format');
  }
  const offset = bytes.readBigInt64BE(6);
  const epoch = bytes.readInt32BE(14);
  if (offset < 0n || epoch < -1) {
    throw new KafkaProtocolError('Kafka metadata snapshot install marker has an invalid snapshot ID');
  }
  return { offset, epoch };
}

function segmentOwnerName(entry: string, legacyName: string): string | undefined {
  const segmentPrefix = `${legacyName}.segment.`;
  const isSegmentName = (name: string): boolean => name === legacyName ||
    (name.startsWith(segmentPrefix) && /^\d{20}(?:\.deleted\.[0-9a-f]{16}|\.cleaning\.[0-9a-f]{16})?$/u
      .test(name.slice(segmentPrefix.length)));
  if (isSegmentName(entry)) {
    return entry;
  }
  for (const suffix of ['.offset-index', '.time-index', '.transaction-index', '.batch-index']) {
    const suffixPosition = entry.indexOf(suffix);
    if (suffixPosition < 0) {
      continue;
    }
    const owner = entry.slice(0, suffixPosition);
    const tail = entry.slice(suffixPosition + suffix.length);
    if (isSegmentName(owner) && (tail.length === 0 || tail.startsWith('.tmp.'))) {
      return owner;
    }
  }
  return undefined;
}

function segmentOwnerBaseOffset(owner: string, legacyName: string): bigint | undefined {
  if (owner === legacyName) {
    return 0n;
  }
  const segmentPrefix = `${legacyName}.segment.`;
  if (!owner.startsWith(segmentPrefix)) {
    return undefined;
  }
  const match = /^(\d{20})(?:\.(?:deleted|cleaning)\.[0-9a-f]{16})?$/u.exec(owner.slice(segmentPrefix.length));
  return match?.[1] === undefined ? undefined : BigInt(match[1]);
}

function logTruncationMarkerPath(path: string): string {
  return `${path}.truncate`;
}

function encodeLogTruncationMarker(marker: LogTruncationMarker): Buffer {
  if (marker.offset < 0n || marker.offset > 0x7fff_ffff_ffff_ffffn || marker.segmentBaseOffset < 0n ||
    marker.segmentBaseOffset > marker.offset || !Number.isSafeInteger(marker.truncatePosition) ||
    marker.truncatePosition < 0) {
    throw new KafkaProtocolError('Kafka log truncation marker contains an invalid boundary');
  }
  const bytes = Buffer.alloc(logTruncationMarkerBytes);
  logTruncationMagic.copy(bytes);
  bytes.writeUInt16BE(1, 4);
  bytes.writeBigInt64BE(marker.segmentBaseOffset, 6);
  bytes.writeBigInt64BE(marker.offset, 14);
  bytes.writeBigUInt64BE(BigInt(marker.truncatePosition), 22);
  bytes.writeUInt8(marker.legacySegment ? 1 : 0, 30);
  bytes.writeUInt32BE(crc32c(bytes.subarray(0, 31)), 31);
  return bytes;
}

function decodeLogTruncationMarker(bytes: Buffer): LogTruncationMarker {
  if (bytes.byteLength !== logTruncationMarkerBytes ||
    !bytes.subarray(0, logTruncationMagic.byteLength).equals(logTruncationMagic) ||
    bytes.readUInt16BE(4) !== 1 || bytes.readUInt32BE(31) !== crc32c(bytes.subarray(0, 31)) ||
    bytes.readUInt8(30) > 1) {
    throw new KafkaProtocolError('Kafka log truncation marker has an invalid format');
  }
  const segmentBaseOffset = bytes.readBigInt64BE(6);
  const offset = bytes.readBigInt64BE(14);
  const truncatePosition = bytes.readBigUInt64BE(22);
  if (segmentBaseOffset < 0n || offset < segmentBaseOffset || truncatePosition > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new KafkaProtocolError('Kafka log truncation marker contains an invalid boundary');
  }
  return {
    segmentBaseOffset,
    offset,
    truncatePosition: Number(truncatePosition),
    legacySegment: bytes.readUInt8(30) === 1,
  };
}

async function completeLogTruncation(options: KafkaPartitionLogOptions): Promise<void> {
  const markerPath = logTruncationMarkerPath(options.path);
  let markerBytes: Buffer;
  try {
    markerBytes = await readFile(markerPath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return;
    }
    throw new KafkaProtocolError('Kafka log truncation marker could not be read', { cause });
  }

  const marker = decodeLogTruncationMarker(markerBytes);
  const directory = dirname(options.path);
  const legacyName = basename(options.path);
  const targetName = marker.legacySegment
    ? legacyName
    : `${legacyName}.segment.${marker.segmentBaseOffset.toString().padStart(20, '0')}`;
  const targetPath = join(directory, targetName);
  let targetFile: FileHandle | undefined;
  try {
    targetFile = await open(targetPath, 'r+');
    const stat = await targetFile.stat({ bigint: true });
    if (stat.size < BigInt(marker.truncatePosition)) {
      throw new KafkaProtocolError('Kafka log truncation marker is beyond the target segment end');
    }
    await targetFile.truncate(marker.truncatePosition);
    await targetFile.sync();
  } catch (cause) {
    if (cause instanceof KafkaProtocolError) {
      throw cause;
    }
    throw new KafkaProtocolError('Kafka log truncation target segment could not be recovered', { cause });
  } finally {
    await targetFile?.close();
  }

  for (const entry of await readdir(directory)) {
    const owner = segmentOwnerName(entry, legacyName);
    if (owner === undefined) {
      continue;
    }
    const baseOffset = segmentOwnerBaseOffset(owner, legacyName);
    if (baseOffset === undefined || baseOffset < marker.segmentBaseOffset) {
      continue;
    }
    const keepTargetData = baseOffset === marker.segmentBaseOffset && owner === targetName && entry === owner;
    if (keepTargetData) {
      continue;
    }
    await unlink(join(directory, entry)).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
  }
  await syncDirectory(directory);
  await unlink(markerPath);
  await syncDirectory(directory);
}

async function completeMetadataSnapshotInstall(options: KafkaPartitionLogOptions): Promise<void> {
  const markerPath = metadataSnapshotInstallMarkerPath(options.path);
  let marker: Buffer;
  try {
    marker = await readFile(markerPath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw new KafkaProtocolError('Kafka metadata snapshot install marker could not be read', { cause });
    }
    const legacyName = basename(options.path);
    for (const entry of await readdir(dirname(options.path))) {
      if (entry.startsWith(`${legacyName}.snapshot-install.`)) {
        await unlink(join(dirname(options.path), entry)).catch((cleanupCause: unknown) => {
          if ((cleanupCause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cleanupCause;
          }
        });
      }
    }
    return;
  }

  const { offset, epoch } = decodeMetadataSnapshotInstallMarker(marker);
  const directory = dirname(options.path);
  const legacyName = basename(options.path);
  const stagingPath = metadataSnapshotInstallStagingPath(options.path, offset);
  const segmentPath = metadataSnapshotInstallSegmentPath(options.path, offset);
  let stagingExists = true;
  try {
    await readFile(stagingPath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw new KafkaProtocolError('Kafka metadata snapshot install segment could not be read', { cause });
    }
    stagingExists = false;
  }
  if (stagingExists) {
    await unlink(segmentPath).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
    await rename(stagingPath, segmentPath);
  } else {
    let segment: FileHandle | undefined;
    try {
      segment = await open(segmentPath, 'r');
      const stat = await segment.stat();
      if (stat.size !== 0) {
        throw new KafkaProtocolError('Kafka installed snapshot segment contains unexpected data');
      }
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new KafkaProtocolError('Kafka metadata snapshot install has no staged segment', { cause });
      }
      throw cause;
    } finally {
      await segment?.close();
    }
  }

  const highWatermark = Buffer.alloc(highWatermarkBytes);
  highWatermarkMagic.copy(highWatermark);
  highWatermark.writeBigInt64BE(offset, highWatermarkMagic.byteLength);
  highWatermark.writeUInt32BE(crc32c(highWatermark.subarray(0, 12)), 12);
  const logStartOffset = Buffer.alloc(logStartOffsetBytes);
  logStartOffsetMagic.copy(logStartOffset);
  logStartOffset.writeBigInt64BE(offset, logStartOffsetMagic.byteLength);
  logStartOffset.writeUInt32BE(crc32c(logStartOffset.subarray(0, 12)), 12);
  const cleanerOffset = Buffer.alloc(cleanerOffsetBytes);
  cleanerOffsetMagic.copy(cleanerOffset);
  cleanerOffset.writeBigInt64BE(offset, cleanerOffsetMagic.byteLength);
  cleanerOffset.writeUInt32BE(crc32c(cleanerOffset.subarray(0, 12)), 12);
  const producerState = encodePartitionStateSnapshot(
    offset,
    new Map(),
    epoch < 0 ? [] : [{ epoch, endOffset: offset }],
  );
  await writeDurableFile(`${options.path}.highwatermark`, highWatermark);
  await writeDurableFile(`${options.path}.logstart`, logStartOffset);
  await writeDurableFile(`${options.path}.cleaner-offset-checkpoint`, cleanerOffset);
  await writeDurableFile(`${options.path}.producer-state`, producerState);

  const segmentName = basename(segmentPath);
  for (const entry of await readdir(directory)) {
    const owner = segmentOwnerName(entry, legacyName);
    if (owner !== undefined && entry !== segmentName) {
      await unlink(join(directory, entry));
    }
  }
  await syncDirectory(directory);
  await unlink(markerPath);
  await syncDirectory(directory);
}

export interface KafkaPartitionLogOptions {
  readonly path: string;
  readonly topic: string;
  readonly partition: number;
  readonly maxBatchBytes: number;
  readonly producerIdExpirationMs?: number;
  readonly logSegmentBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly retentionMs?: bigint;
  readonly retentionBytes?: bigint;
  readonly compactionEnabled?: boolean;
  readonly minCleanableDirtyRatio?: number;
  readonly minCompactionLagMs?: bigint;
  readonly maxCompactionLagMs?: bigint;
  readonly singleReplica?: boolean;
  readonly initialLogStartOffset?: bigint;
  readonly appendBatchWindowMs?: number;
}

export interface KafkaPartitionLogRuntimeConfig {
  readonly logSegmentBytes: number;
  readonly logSegmentMs: bigint;
  readonly retentionMs: bigint;
  readonly retentionBytes: bigint;
  readonly compactionEnabled: boolean;
  readonly minCleanableDirtyRatio: number;
  readonly minCompactionLagMs: bigint;
  readonly maxCompactionLagMs: bigint;
}

export interface KafkaFetchedBatches {
  readonly records: Uint8Array | null;
  readonly oversizedBatch?: boolean;
  readonly highWatermark: bigint;
  readonly lastStableOffset: bigint;
  readonly logStartOffset: bigint;
  readonly abortedTransactions: readonly {
    readonly producerId: bigint;
    readonly firstOffset: bigint;
    readonly markerOffset: bigint;
  }[] | null;
}

export interface KafkaActiveProducerState {
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly lastSequence: number;
  readonly lastTimestamp: bigint;
  readonly coordinatorEpoch: number;
  readonly currentTxnStartOffset: bigint;
}

interface OngoingTransaction {
  readonly firstOffset: bigint;
  readonly producerEpoch: number;
}

function compareBigIntOffsets(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function firstBigIntOffsetAtOrAfter(offsets: readonly bigint[], startIndex: number, offset: bigint): number {
  let index = startIndex;
  while (index < offsets.length) {
    const currentOffset = offsets[index];
    if (currentOffset === undefined || currentOffset >= offset) {
      break;
    }
    index += 1;
  }
  return index;
}

interface AbortedTransaction {
  readonly producerId: bigint;
  readonly firstOffset: bigint;
  readonly markerOffset: bigint;
}

export class KafkaPartitionLog {
  private readonly batches = new StoredBatchIndex();
  private readonly producerStates = new Map<bigint, ProducerState>();
  private readonly producerStateBase = new Map<bigint, ProducerState>();
  private producerStateExpirationIndexInitialized = false;
  private nextProducerStateExpirationAt: bigint | undefined;
  private readonly leaderEpochBaseEntries: LeaderEpochEndOffset[] = [];
  private readonly leaderEpochEndOffsets: LeaderEpochEndOffset[] = [];
  private readonly ongoingTransactions = new Map<bigint, OngoingTransaction>();
  private readonly segments: LogSegment[] = [];
  private activeSegment: LogSegment | undefined;
  private nextOffsetValue = 0n;
  private highWatermarkValue = 0n;
  private highWatermarkCheckpointDirty = false;
  private logStartOffsetValue = 0n;
  private cleanerOffsetValue = 0n;
  private stateSnapshotOffset = 0n;
  private highWatermarkTail: Promise<void> = Promise.resolve();
  private appendTail: Promise<void> = Promise.resolve();
  private pendingAppendGroup: PendingAppendGroup | undefined;
  private readonly readOperations = new Set<Promise<unknown>>();
  private indexPersistenceFailed = false;
  private recoveredDamagedTail = false;
  private isClosed = false;
  private closeRequested = false;
  private runtimeConfig: KafkaPartitionLogRuntimeConfig;
  private redirectTransition: Promise<KafkaPartitionLog> | undefined;
  private completeRedirectTransition: ((log: KafkaPartitionLog) => void) | undefined;
  private redirectTarget: KafkaPartitionLog | undefined;

  private constructor(
    private readonly options: KafkaPartitionLogOptions,
    private readonly syncAppendFiles: (
      files: readonly FileHandle[],
      appendWindowElapsed?: boolean,
    ) => Promise<void>,
  ) {
    this.runtimeConfig = {
      logSegmentBytes: options.logSegmentBytes ?? defaultSegmentBytes,
      logSegmentMs: options.logSegmentMs ?? defaultSegmentMs,
      retentionMs: options.retentionMs ?? -1n,
      retentionBytes: options.retentionBytes ?? -1n,
      compactionEnabled: options.compactionEnabled ?? false,
      minCleanableDirtyRatio: options.minCleanableDirtyRatio ?? defaultMinCleanableDirtyRatio,
      minCompactionLagMs: options.minCompactionLagMs ?? defaultMinCompactionLagMs,
      maxCompactionLagMs: options.maxCompactionLagMs ?? defaultMaxCompactionLagMs,
    };
  }

  static async open(
    options: KafkaPartitionLogOptions,
    syncAppendFiles: (
      files: readonly FileHandle[],
      appendWindowElapsed?: boolean,
    ) => Promise<void> = async (files) => {
      for (const file of files) {
        await file.datasync();
      }
    },
  ): Promise<KafkaPartitionLog> {
    const logSegmentBytes = options.logSegmentBytes ?? defaultSegmentBytes;
    const producerIdExpirationMs = options.producerIdExpirationMs ?? defaultProducerIdExpirationMs;
    if (!Number.isSafeInteger(logSegmentBytes) || logSegmentBytes < 1 || logSegmentBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka log segment size must be a positive INT32');
    }
    if (!Number.isSafeInteger(producerIdExpirationMs) || producerIdExpirationMs < 1 ||
      producerIdExpirationMs > 0x7fff_ffff ||
      (options.logSegmentMs !== undefined && options.logSegmentMs < 1n) ||
      (options.retentionMs !== undefined && options.retentionMs < -1n) ||
      (options.retentionBytes !== undefined && options.retentionBytes < -1n) ||
      (options.logSegmentMs !== undefined && options.logSegmentMs > 0x7fff_ffff_ffff_ffffn) ||
      (options.retentionMs !== undefined && options.retentionMs > 0x7fff_ffff_ffff_ffffn) ||
      (options.retentionBytes !== undefined && options.retentionBytes > 0x7fff_ffff_ffff_ffffn) ||
      (options.minCleanableDirtyRatio !== undefined &&
        (!Number.isFinite(options.minCleanableDirtyRatio) || options.minCleanableDirtyRatio < 0 ||
          options.minCleanableDirtyRatio > 1)) ||
      (options.minCompactionLagMs !== undefined &&
        (options.minCompactionLagMs < 0n || options.minCompactionLagMs > 0x7fff_ffff_ffff_ffffn)) ||
      (options.maxCompactionLagMs !== undefined &&
        (options.maxCompactionLagMs < 1n || options.maxCompactionLagMs > 0x7fff_ffff_ffff_ffffn)) ||
      (options.initialLogStartOffset !== undefined &&
        (options.initialLogStartOffset < 0n || options.initialLogStartOffset > 0x7fff_ffff_ffff_ffffn)) ||
      (options.appendBatchWindowMs !== undefined &&
        (!Number.isSafeInteger(options.appendBatchWindowMs) || options.appendBatchWindowMs < 0 ||
          options.appendBatchWindowMs > 1000))) {
      throw new KafkaProtocolError('Kafka log segment, retention, and compaction limits are invalid');
    }
    await mkdir(dirname(options.path), { recursive: true });
    await completeMetadataSnapshotInstall(options);
    await completeLogTruncation(options);
    const log = new KafkaPartitionLog(options, syncAppendFiles);
    try {
      await log.openSegments();
      await log.loadPartitionStateSnapshot();
      const recoveredFromCleanIndex = await log.loadCleanShutdownBatchIndex();
      await log.invalidateCleanShutdownMarker();
      if (recoveredFromCleanIndex) {
        log.rebuildSegmentIndexes();
        log.rebuildProducerStates();
      } else {
        await log.recover();
      }
      await log.loadHighWatermark();
      if (options.initialLogStartOffset !== undefined &&
        options.initialLogStartOffset > log.stateSnapshotOffset &&
        options.initialLogStartOffset === log.nextOffsetValue && log.batches.length === 0) {
        await log.advanceStateSnapshot(options.initialLogStartOffset);
      }
      await log.loadLogStartOffset();
      await log.loadCleanerOffset();
      await log.advanceStateSnapshot(log.logStartOffsetValue);
      if (log.logStartOffsetValue === log.nextOffsetValue && (log.activeSegment?.size ?? 0) > 0) {
        await log.rollActiveSegmentForCompaction();
      }
      await log.expireProducerStates(Date.now());
      await log.pruneSegmentsBeforeLogStart(log.logStartOffsetValue);
    } catch (cause) {
      await log.closeSegments().catch(() => undefined);
      throw cause;
    }
    return log;
  }

  private async openSegments(): Promise<void> {
    const directory = dirname(this.options.path);
    const legacyName = basename(this.options.path);
    const segmentPrefix = `${legacyName}.segment.`;
    let entries = await readdir(directory);
    const deletedEntries = entries.filter((entry) => this.isDeletedSegmentFile(entry, legacyName));
    if (deletedEntries.length > 0) {
      for (const entry of deletedEntries) {
        await unlink(join(directory, entry)).catch((cause: unknown) => {
          if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cause;
          }
        });
      }
      const directoryFile = await open(directory, 'r');
      try {
        await directoryFile.sync();
      } finally {
        await directoryFile.close();
      }
      entries = await readdir(directory);
    }
    const cleaningEntries = entries.filter((entry) => this.isCleaningSegmentFile(entry, legacyName));
    if (cleaningEntries.length > 0) {
      for (const entry of cleaningEntries) {
        await unlink(join(directory, entry)).catch((cause: unknown) => {
          if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cause;
          }
        });
      }
      const directoryFile = await open(directory, 'r');
      try {
        await directoryFile.sync();
      } finally {
        await directoryFile.close();
      }
      entries = await readdir(directory);
    }
    const descriptors: Array<{ readonly baseOffset: bigint; readonly path: string }> = [];
    if (entries.includes(legacyName)) {
      descriptors.push({ baseOffset: 0n, path: this.options.path });
    }
    for (const entry of entries) {
      if (!entry.startsWith(segmentPrefix)) {
        continue;
      }
      const suffix = entry.slice(segmentPrefix.length);
      if (!/^\d{20}$/u.test(suffix)) {
        continue;
      }
      descriptors.push({
        baseOffset: BigInt(suffix),
        path: `${this.options.path}.segment.${suffix}`,
      });
    }
    if (descriptors.length === 0) {
      descriptors.push({ baseOffset: 0n, path: this.options.path });
    }
    descriptors.sort((left, right) => left.baseOffset < right.baseOffset ? -1 :
      left.baseOffset > right.baseOffset ? 1 : 0);
    for (let index = 1; index < descriptors.length; index += 1) {
      if (descriptors[index - 1]?.baseOffset === descriptors[index]?.baseOffset) {
        throw new KafkaProtocolError(`Kafka log ${this.options.path} repeats a segment base offset`);
      }
    }
    try {
      for (const descriptor of descriptors) {
        const file = await open(descriptor.path, 'a+');
        const stat = await file.stat({ bigint: true });
        if (stat.size > BigInt(Number.MAX_SAFE_INTEGER)) {
          await file.close();
          throw new KafkaProtocolError(`Kafka log segment ${descriptor.path} exceeds the supported file size`);
        }
        const createdAtMs = Number(stat.birthtimeMs > 0n ? stat.birthtimeMs : stat.mtimeMs);
        this.segments.push(createLogSegment(
          descriptor.baseOffset,
          descriptor.path,
          file,
          Number(stat.size),
          Number.isSafeInteger(createdAtMs) ? createdAtMs : Date.now(),
        ));
      }
    } catch (cause) {
      await this.closeSegments();
      throw cause;
    }
    this.activeSegment = this.segments[this.segments.length - 1];
    this.nextOffsetValue = this.segments[0]?.baseOffset ?? 0n;
  }

  private isDeletedSegmentFile(entry: string, legacyName: string): boolean {
    const deletedLegacyPrefix = `${legacyName}.deleted.`;
    if (entry.startsWith(deletedLegacyPrefix)) {
      return /^[0-9a-f]{16}$/u.test(entry.slice(deletedLegacyPrefix.length));
    }
    const segmentPrefix = `${legacyName}.segment.`;
    if (!entry.startsWith(segmentPrefix)) {
      return false;
    }
    return /^\d{20}\.deleted\.[0-9a-f]{16}$/u.test(entry.slice(segmentPrefix.length));
  }

  private isCleaningSegmentFile(entry: string, legacyName: string): boolean {
    const legacyPrefix = `${legacyName}.cleaning.`;
    if (entry.startsWith(legacyPrefix)) {
      return /^[0-9a-f]{16}$/u.test(entry.slice(legacyPrefix.length));
    }
    const segmentPrefix = `${legacyName}.segment.`;
    if (!entry.startsWith(segmentPrefix)) {
      return false;
    }
    return /^\d{20}\.cleaning\.[0-9a-f]{16}$/u.test(entry.slice(segmentPrefix.length));
  }

  get topic(): string {
    return this.options.topic;
  }

  get partition(): number {
    return this.options.partition;
  }

  beginRedirect(): void {
    if (this.isClosed || this.redirectTarget || this.redirectTransition) {
      throw new KafkaProtocolError('Kafka partition log cannot start another redirect');
    }
    this.redirectTransition = new Promise((resolve) => {
      this.completeRedirectTransition = resolve;
    });
  }

  finishRedirect(log: KafkaPartitionLog): void {
    if (!this.redirectTransition || log.topic !== this.topic || log.partition !== this.partition) {
      throw new KafkaProtocolError('Kafka partition log redirect target does not match');
    }
    this.redirectTarget = log;
    this.completeRedirectTransition?.(log);
    this.completeRedirectTransition = undefined;
  }

  cancelRedirect(): void {
    if (!this.redirectTransition) {
      return;
    }
    const complete = this.completeRedirectTransition;
    this.redirectTransition = undefined;
    this.completeRedirectTransition = undefined;
    complete?.(this);
  }

  async waitForPendingOperations(): Promise<void> {
    this.sealPendingAppendGroup();
    await Promise.all([this.appendTail, this.highWatermarkTail]);
  }

  private redirectTargetOrWait(): Promise<KafkaPartitionLog> | undefined {
    if (this.redirectTarget) {
      return Promise.resolve(this.redirectTarget);
    }
    return this.redirectTransition;
  }

  async updateRuntimeConfig(config: KafkaPartitionLogRuntimeConfig): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      await redirect.then((log) => log.updateRuntimeConfig(config));
      return;
    }
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (!Number.isSafeInteger(config.logSegmentBytes) || config.logSegmentBytes < 1 ||
      config.logSegmentBytes > 0x7fff_ffff || config.logSegmentMs < 1n || config.retentionMs < -1n ||
      config.retentionBytes < -1n || config.logSegmentMs > 0x7fff_ffff_ffff_ffffn ||
      config.retentionMs > 0x7fff_ffff_ffff_ffffn || config.retentionBytes > 0x7fff_ffff_ffff_ffffn ||
      !Number.isFinite(config.minCleanableDirtyRatio) || config.minCleanableDirtyRatio < 0 ||
      config.minCleanableDirtyRatio > 1 || config.minCompactionLagMs < 0n ||
      config.minCompactionLagMs > 0x7fff_ffff_ffff_ffffn || config.maxCompactionLagMs < 1n ||
      config.maxCompactionLagMs > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka log segment and retention limits are invalid');
    }
    this.sealPendingAppendGroup();
    await this.appendTail;
    const changed = config.logSegmentBytes !== this.runtimeConfig.logSegmentBytes ||
      config.logSegmentMs !== this.runtimeConfig.logSegmentMs || config.retentionMs !== this.runtimeConfig.retentionMs ||
      config.retentionBytes !== this.runtimeConfig.retentionBytes ||
      config.compactionEnabled !== this.runtimeConfig.compactionEnabled ||
      config.minCleanableDirtyRatio !== this.runtimeConfig.minCleanableDirtyRatio ||
      config.minCompactionLagMs !== this.runtimeConfig.minCompactionLagMs ||
      config.maxCompactionLagMs !== this.runtimeConfig.maxCompactionLagMs;
    this.runtimeConfig = { ...config };
    if (changed) {
      await this.cleanupExpiredSegments();
    }
  }

  get logEndOffset(): bigint {
    return this.redirectTarget?.logEndOffset ?? this.nextOffsetValue;
  }

  get closed(): boolean {
    return this.isClosed;
  }

  async installSnapshotBase(offset: bigint, epoch: number): Promise<KafkaPartitionLog> {
    if (this.isClosed || offset <= this.nextOffsetValue || offset > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(epoch) || epoch < 0 || epoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka metadata snapshot ID cannot replace this log');
    }
    return this.replaceLogBase(offset, epoch);
  }

  async truncateFullyAndStartAt(offset: bigint): Promise<KafkaPartitionLog> {
    if (this.isClosed || offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka follower reset offset is outside the supported range');
    }
    return this.replaceLogBase(offset, -1);
  }

  private async replaceLogBase(offset: bigint, epoch: number): Promise<KafkaPartitionLog> {
    await this.waitForPendingOperations();
    await Promise.allSettled([...this.readOperations]);
    const directory = dirname(this.options.path);
    const stagingPath = metadataSnapshotInstallStagingPath(this.options.path, offset);
    await unlink(stagingPath).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
    let stagingFile: FileHandle | undefined;
    try {
      stagingFile = await open(stagingPath, 'wx', 0o600);
      await stagingFile.sync();
      await stagingFile.close();
      stagingFile = undefined;
      await syncDirectory(directory);
    } catch (cause) {
      await stagingFile?.close().catch(() => undefined);
      await unlink(stagingPath).catch(() => undefined);
      throw new KafkaProtocolError('Kafka metadata snapshot staging segment could not be written', { cause });
    }
    await writeDurableFile(
      metadataSnapshotInstallMarkerPath(this.options.path),
      encodeMetadataSnapshotInstallMarker(offset, epoch),
    );
    let closeFailure: unknown;
    await this.close().catch((cause: unknown) => {
      closeFailure = cause;
    });
    try {
      return await KafkaPartitionLog.open(this.options, this.syncAppendFiles);
    } catch (cause) {
      if (closeFailure !== undefined) {
        throw new AggregateError(
          [closeFailure, cause],
          `Kafka log ${this.options.path} could not reopen after replacing its base`,
          { cause },
        );
      }
      throw cause;
    }
  }

  get lastContainedLogTimestamp(): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.lastContainedLogTimestamp;
    }
    return this.batches.at(-1)?.maxTimestamp ?? 0n;
  }

  get sizeBytes(): bigint {
    return this.redirectTarget?.sizeBytes ??
      this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n);
  }

  get highWatermark(): bigint {
    return this.redirectTarget?.highWatermark ?? this.highWatermarkValue;
  }

  async resetHighWatermark(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      await redirect.then((log) => log.resetHighWatermark(offset));
      return;
    }
    if (offset < this.logStartOffset || offset > this.nextOffsetValue) {
      throw new KafkaProtocolError('Kafka partition log high watermark must be within the log bounds');
    }
    await this.persistHighWatermark(offset, true);
  }

  advanceHighWatermark(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.advanceHighWatermark(offset));
    }
    if (offset < this.logStartOffsetValue || offset > this.nextOffsetValue) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log high watermark must be within the log bounds'));
    }
    if (this.options.singleReplica) {
      return this.advanceSingleReplicaHighWatermark(offset);
    }
    return this.persistHighWatermark(offset);
  }

  get lastStableOffset(): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.lastStableOffset;
    }
    let lastStableOffset = this.highWatermarkValue < this.nextOffsetValue
      ? this.highWatermarkValue
      : this.nextOffsetValue;
    for (const transaction of this.ongoingTransactions.values()) {
      if (transaction.firstOffset < lastStableOffset) {
        lastStableOffset = transaction.firstOffset;
      }
    }
    return lastStableOffset < this.logStartOffsetValue ? this.logStartOffsetValue : lastStableOffset;
  }

  get logStartOffset(): bigint {
    return this.redirectTarget?.logStartOffset ?? this.logStartOffsetValue;
  }

  getActiveProducerStates(): readonly KafkaActiveProducerState[] {
    if (this.redirectTarget) {
      return this.redirectTarget.getActiveProducerStates();
    }
    const now = BigInt(Date.now());
    const expirationMs = BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    return [...this.producerStates.entries()]
      .filter(([producerId, state]) => !this.isProducerStateExpired(producerId, state, now, expirationMs))
      .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)
      .map(([producerId, state]) => ({
        producerId,
        producerEpoch: state.epoch,
        lastSequence: state.lastSequence,
        lastTimestamp: state.lastTimestamp,
        coordinatorEpoch: state.coordinatorEpoch,
        currentTxnStartOffset: this.ongoingTransactions.get(producerId)?.firstOffset ?? -1n,
      }));
  }

  advanceLogStartOffset(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.advanceLogStartOffset(offset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (offset < 0n) {
      return Promise.reject(new KafkaProtocolError('Kafka log start offset must be non-negative'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.advanceLogStartOffsetInOrder(offset));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  cleanupExpiredSegments(nowMs = Date.now()): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.cleanupExpiredSegments(nowMs));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (!Number.isSafeInteger(nowMs) || nowMs < 0) {
      return Promise.reject(new KafkaProtocolError('Kafka retention check time must be a non-negative safe integer'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      await this.highWatermarkTail;
      const inactiveSegments = this.segments.slice(0, -1);
      if (inactiveSegments.length === 0) {
        return;
      }
      const candidates: Array<{ readonly segment: LogSegment; readonly endOffset: bigint }> = [];
      const openTransactionOffsets = Array.from(
        this.ongoingTransactions.values(),
        ({ firstOffset }) => firstOffset,
      ).sort(compareBigIntOffsets);
      let nextOpenTransactionIndex = 0;
      const batchIterator = this.batches[Symbol.iterator]();
      let nextBatch = batchIterator.next();
      for (let segmentIndex = 0; segmentIndex < inactiveSegments.length; segmentIndex += 1) {
        const segment = inactiveSegments[segmentIndex];
        if (!segment) {
          continue;
        }
        if (segmentIndex > 0 && segmentIndex % 64 === 0) {
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
        let lastBatch: StoredBatch | undefined;
        while (!nextBatch.done && nextBatch.value.segmentBaseOffset < segment.baseOffset) {
          nextBatch = batchIterator.next();
        }
        while (!nextBatch.done && nextBatch.value.segmentBaseOffset === segment.baseOffset) {
          lastBatch = nextBatch.value;
          nextBatch = batchIterator.next();
        }
        if (!lastBatch || lastBatch.endOffset > this.highWatermarkValue) {
          break;
        }
        nextOpenTransactionIndex = firstBigIntOffsetAtOrAfter(
          openTransactionOffsets,
          nextOpenTransactionIndex,
          segment.baseOffset,
        );
        const nextOpenTransactionOffset = openTransactionOffsets[nextOpenTransactionIndex];
        if (nextOpenTransactionOffset !== undefined && nextOpenTransactionOffset < lastBatch.endOffset) {
          break;
        }
        candidates.push({ segment, endOffset: lastBatch.endOffset });
      }
      if (candidates.length === 0) {
        return;
      }

      let timeExpiredCount = 0;
      const retentionMs = this.runtimeConfig.retentionMs;
      if (retentionMs >= 0n) {
        const timeThreshold = BigInt(nowMs) - retentionMs;
        for (const { segment } of candidates) {
          const segmentTimestamp = segment.maxTimestampSoFar >= 0n
            ? segment.maxTimestampSoFar
            : BigInt(segment.createdAtMs);
          if (segmentTimestamp >= timeThreshold) {
            break;
          }
          timeExpiredCount += 1;
        }
      }

      let sizeExpiredCount = 0;
      const retentionBytes = this.runtimeConfig.retentionBytes;
      if (retentionBytes >= 0n) {
        let excessBytes = this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n) -
          retentionBytes;
        for (const { segment } of candidates) {
          if (excessBytes < BigInt(segment.size)) {
            break;
          }
          excessBytes -= BigInt(segment.size);
          sizeExpiredCount += 1;
        }
      }

      const deleteCount = Math.max(timeExpiredCount, sizeExpiredCount);
      if (deleteCount === 0) {
        return;
      }
      const targetOffset = candidates[deleteCount - 1]?.endOffset;
      if (targetOffset !== undefined && targetOffset >= this.logStartOffsetValue) {
        await this.advanceLogStartOffsetInOrder(targetOffset);
      }
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  compactSegments(deleteRetentionMs: bigint, nowMs = Date.now()): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.compactSegments(deleteRetentionMs, nowMs));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (deleteRetentionMs < 0n || deleteRetentionMs > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(nowMs) || nowMs < 0) {
      return Promise.reject(new KafkaProtocolError('Kafka compaction limits must be non-negative and within range'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      await this.highWatermarkTail;
      const activeSegment = this.activeSegment;
      if (this.runtimeConfig.compactionEnabled && activeSegment && activeSegment.size > 0 &&
        BigInt(nowMs) - (activeSegment.firstBatchTimestamp !== undefined &&
            activeSegment.firstBatchTimestamp !== null
          ? activeSegment.firstBatchTimestamp
          : BigInt(activeSegment.createdAtMs)) >= this.runtimeConfig.maxCompactionLagMs) {
        await this.rollActiveSegmentForCompaction();
      }
      const stableOffset = this.lastStableOffset < this.highWatermarkValue
        ? this.lastStableOffset
        : this.highWatermarkValue;
      const inactiveSegments = this.segments.slice(0, -1);
      const batchesBySegment = new Map<bigint, StoredBatch[]>();
      for (const batch of this.batches) {
        const segmentBatches = batchesBySegment.get(batch.segmentBaseOffset) ?? [];
        segmentBatches.push(batch);
        batchesBySegment.set(batch.segmentBaseOffset, segmentBatches);
      }
      const completedSegments: Array<{
        readonly segment: LogSegment;
        readonly batches: readonly StoredBatch[];
        readonly endOffset: bigint;
      }> = [];
      for (const segment of inactiveSegments) {
        const batches = batchesBySegment.get(segment.baseOffset) ?? [];
        const lastBatch = batches[batches.length - 1];
        if (!lastBatch || lastBatch.endOffset > stableOffset) {
          break;
        }
        completedSegments.push({ segment, batches, endOffset: lastBatch.endOffset });
      }
      if (completedSegments.length === 0) {
        return;
      }

      if (this.cleanerOffsetValue < this.logStartOffsetValue || this.cleanerOffsetValue > this.nextOffsetValue) {
        await this.writeCleanerOffset(this.logStartOffsetValue);
        this.cleanerOffsetValue = this.logStartOffsetValue;
      }
      const cleanableSegments: Array<{ readonly segment: LogSegment; readonly batches: readonly StoredBatch[] }> = [];
      let cleanBytes = 0n;
      let cleanableBytes = 0n;
      const minimumLagCutoff = BigInt(nowMs) - this.runtimeConfig.minCompactionLagMs;
      for (const completed of completedSegments) {
        if (completed.endOffset <= this.cleanerOffsetValue) {
          cleanBytes += BigInt(completed.segment.size);
          continue;
        }
        const segmentTimestamp = completed.segment.maxTimestampSoFar >= 0n
          ? completed.segment.maxTimestampSoFar
          : BigInt(completed.segment.createdAtMs);
        if (segmentTimestamp > minimumLagCutoff) {
          break;
        }
        cleanableSegments.push({ segment: completed.segment, batches: completed.batches });
        cleanableBytes += BigInt(completed.segment.size);
      }
      if (cleanableSegments.length === 0 || cleanableBytes === 0n) {
        return;
      }
      const oldestDirty = completedSegments.find((completed) => completed.endOffset > this.cleanerOffsetValue);
      const oldestDirtyTimestamp = oldestDirty
        ? oldestDirty.segment.firstBatchTimestamp === null || oldestDirty.segment.firstBatchTimestamp === undefined
          ? BigInt(oldestDirty.segment.createdAtMs)
          : oldestDirty.segment.firstBatchTimestamp
        : null;
      const maxLagExpired = oldestDirtyTimestamp !== null &&
        BigInt(nowMs) - oldestDirtyTimestamp >= this.runtimeConfig.maxCompactionLagMs;
      const totalLogBytes = this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n);
      const dirtyLogBytes = totalLogBytes > cleanBytes ? totalLogBytes - cleanBytes : 0n;
      const cleanableRatio = totalLogBytes === 0n ? 0 : Number(dirtyLogBytes) / Number(totalLogBytes);
      if (!maxLagExpired && cleanableRatio <= this.runtimeConfig.minCleanableDirtyRatio) {
        return;
      }

      await Promise.allSettled([...this.readOperations]);
      const latestByKey = new Map<string, {
        readonly offset: bigint;
        readonly value: Uint8Array | null;
        readonly deleteHorizonMs: bigint | null;
      }>();
      const abortedByProducer = new Map<bigint, AbortedTransaction[]>();
      const segmentsByOffset = new Map(this.segments.map((segment) => [segment.baseOffset, segment]));
      for (const segment of this.segments) {
        for (const aborted of segment.transactionIndexEntries) {
          const transactions = abortedByProducer.get(aborted.producerId) ?? [];
          transactions.push(aborted);
          abortedByProducer.set(aborted.producerId, transactions);
        }
      }
      const isAborted = (producerId: bigint, offset: bigint): boolean =>
        abortedByProducer.get(producerId)?.some((transaction) =>
          transaction.firstOffset <= offset && offset < transaction.markerOffset) ?? false;

      for (const batch of this.batches) {
        if (batch.baseOffset >= stableOffset) {
          break;
        }
        if (batch.endOffset <= this.logStartOffsetValue) {
          continue;
        }
        const segment = segmentsByOffset.get(batch.segmentBaseOffset);
        if (!segment) {
          throw new KafkaProtocolError(`Kafka log ${this.options.path} has no segment at offset ${batch.segmentBaseOffset}`);
        }
        const bytes = await this.readAt(segment, batch.position, batch.byteLength);
        const decoded = decodeRecordSetWithPosition(bytes);
        const decodedBatch = decoded.batches[0];
        if (!decodedBatch) {
          throw new KafkaProtocolError(`Kafka log ${this.options.path} has an invalid indexed batch`);
        }
        for (const record of decoded.records) {
          if (record.offset < this.logStartOffsetValue || record.offset >= stableOffset || record.key === null ||
            (record.isTransactional && isAborted(record.producerId, record.offset))) {
            continue;
          }
          latestByKey.set(Buffer.from(record.key).toString('hex'), {
            offset: record.offset,
            value: record.value,
            deleteHorizonMs: decodedBatch.deleteHorizonMs,
          });
        }
      }

      const now = BigInt(nowMs);
      const requestedDeleteHorizonMs = now + deleteRetentionMs;
      const maximumDeleteHorizonMs = 0x7fff_ffff_ffff_ffffn;
      const deleteHorizonMs = requestedDeleteHorizonMs > maximumDeleteHorizonMs
        ? maximumDeleteHorizonMs
        : requestedDeleteHorizonMs;
      const changedSegments: LogSegment[] = [];
      for (const { segment, batches } of cleanableSegments) {
        const removedOffsets = new Set<bigint>();
        let needsDeleteHorizon = false;
        for (const batch of batches) {
          const bytes = await this.readAt(segment, batch.position, batch.byteLength);
          const decoded = decodeRecordSetWithPosition(bytes);
          const decodedBatch = decoded.batches[0];
          if (!decodedBatch) {
            throw new KafkaProtocolError(`Kafka compacted log segment ${segment.path} has an invalid batch`);
          }
          for (const record of decoded.records) {
            if (record.offset < this.logStartOffsetValue) {
              continue;
            }
            if (record.key === null || (record.isTransactional && isAborted(record.producerId, record.offset))) {
              removedOffsets.add(record.offset);
              continue;
            }
            const latest = latestByKey.get(Buffer.from(record.key).toString('hex'));
            if (!latest) {
              continue;
            }
            const expiredTombstone = record.offset === latest.offset && latest.value === null &&
              latest.deleteHorizonMs !== null && now >= latest.deleteHorizonMs;
            if (record.offset < latest.offset || expiredTombstone) {
              removedOffsets.add(record.offset);
            }
          }
          if (decodedBatch.deleteHorizonMs === null && decoded.records.some((record) =>
            record.key !== null && record.value === null && !removedOffsets.has(record.offset))) {
            needsDeleteHorizon = true;
          }
        }
        if (removedOffsets.size === 0 && !needsDeleteHorizon) {
          continue;
        }
        await this.rewriteCompactedSegment(segment, batches, removedOffsets, deleteHorizonMs);
        changedSegments.push(segment);
      }
      if (changedSegments.length > 0) {
        this.rebuildSegmentIndexes();
        await this.persistIndexesBestEffort(changedSegments);
      }
      const lastCleanedSegment = cleanableSegments[cleanableSegments.length - 1];
      if (lastCleanedSegment) {
        const cleanedThroughOffset = lastCleanedSegment.batches[lastCleanedSegment.batches.length - 1]?.endOffset;
        if (cleanedThroughOffset !== undefined && cleanedThroughOffset > this.cleanerOffsetValue) {
          await this.writeCleanerOffset(cleanedThroughOffset);
          this.cleanerOffsetValue = cleanedThroughOffset;
        }
      }
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async rollActiveSegmentForCompaction(): Promise<void> {
    const previousActiveSegment = this.activeSegment;
    const baseOffset = this.nextOffsetValue;
    const path = `${this.options.path}.segment.${baseOffset.toString().padStart(20, '0')}`;
    const file = await open(path, 'ax+');
    const segment = createLogSegment(baseOffset, path, file, 0);
    this.segments.push(segment);
    this.activeSegment = segment;
    const directory = await open(dirname(this.options.path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
    if (previousActiveSegment?.indexDirty) {
      this.finalizeTimeIndex(previousActiveSegment);
      await this.persistIndexesBestEffort([previousActiveSegment]);
    }
  }

  private async advanceLogStartOffsetInOrder(offset: bigint): Promise<void> {
    await this.highWatermarkTail;
    if (offset < this.logStartOffsetValue) {
      return;
    }
    if (offset === this.logStartOffsetValue) {
      await this.advanceStateSnapshot(offset);
      if (offset === this.nextOffsetValue && (this.activeSegment?.size ?? 0) > 0) {
        await this.rollActiveSegmentForCompaction();
      }
      await Promise.allSettled([...this.readOperations]);
      await this.pruneSegmentsBeforeLogStart(offset);
      return;
    }
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    if (offset < firstStoredOffset || offset > this.highWatermarkValue || offset > this.nextOffsetValue) {
      throw new KafkaProtocolError('Kafka partition log start offset must be monotonic and within the stable log bounds');
    }
    await this.writeLogStartOffset(offset);
    this.logStartOffsetValue = offset;
    await this.advanceStateSnapshot(offset);
    if (offset === this.nextOffsetValue && (this.activeSegment?.size ?? 0) > 0) {
      await this.rollActiveSegmentForCompaction();
    }
    await Promise.allSettled([...this.readOperations]);
    await this.pruneSegmentsBeforeLogStart(offset);
  }

  get lastFetchedEpoch(): number {
    if (this.redirectTarget) {
      return this.redirectTarget.lastFetchedEpoch;
    }
    return this.leaderEpochEndOffsets.reduce((epoch, entry) => Math.max(epoch, entry.epoch), 0);
  }

  get latestLeaderEpoch(): number | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.latestLeaderEpoch;
    }
    return this.leaderEpochEndOffsets.at(-1)?.epoch;
  }

  hasLeaderEpoch(epoch: number): boolean {
    if (this.redirectTarget) {
      return this.redirectTarget.hasLeaderEpoch(epoch);
    }
    return this.leaderEpochEndOffsets.some((entry) => entry.epoch === epoch);
  }

  endOffsetForEpoch(epoch: number): { readonly epoch: number; readonly endOffset: bigint } {
    if (this.redirectTarget) {
      return this.redirectTarget.endOffsetForEpoch(epoch);
    }
    for (let index = this.leaderEpochEndOffsets.length - 1; index >= 0; index -= 1) {
      const entry = this.leaderEpochEndOffsets[index];
      if (entry && entry.epoch <= epoch) {
        return { epoch: entry.epoch, endOffset: entry.endOffset };
      }
    }
    return { epoch: 0, endOffset: 0n };
  }

  endOffsetForLeaderEpoch(
    epoch: number,
    currentLeaderEpoch: number,
  ): { readonly epoch: number; readonly endOffset: bigint } | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.endOffsetForLeaderEpoch(epoch, currentLeaderEpoch);
    }
    if (epoch === -1 || epoch > currentLeaderEpoch) {
      return undefined;
    }
    if (epoch === currentLeaderEpoch) {
      return { epoch, endOffset: this.logEndOffset };
    }
    const firstEntry = this.leaderEpochEndOffsets[0];
    if (!firstEntry || epoch < firstEntry.epoch) {
      return { epoch, endOffset: this.logStartOffset };
    }
    return this.endOffsetForEpoch(epoch);
  }

  validateOffsetAndEpoch(
    offset: bigint,
    epoch: number,
  ): { readonly epoch: number; readonly endOffset: bigint } | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.validateOffsetAndEpoch(offset, epoch);
    }
    if (this.logStartOffset === 0n && offset === 0n) {
      return undefined;
    }
    const endOffsetAndEpoch = this.endOffsetForEpoch(epoch);
    if (endOffsetAndEpoch.epoch !== epoch || endOffsetAndEpoch.endOffset < offset) {
      return endOffsetAndEpoch;
    }
    return undefined;
  }

  append(recordSet: Uint8Array, leaderEpoch?: number): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.append(recordSet, leaderEpoch));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    const offsetSpan = this.batchableAppendOffsetSpan(recordSet, leaderEpoch);
    if (offsetSpan !== undefined) {
      return this.enqueueBatchedAppend(recordSet, leaderEpoch, offsetSpan);
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.appendBatches(recordSet, true, leaderEpoch));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private batchableAppendOffsetSpan(recordSet: Uint8Array, leaderEpoch: number | undefined): bigint | undefined {
    if (recordSet.byteLength === 0 || recordSet.byteLength > maxBatchedAppendBytes ||
      (leaderEpoch !== undefined && (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 ||
        leaderEpoch > 0x7fff_ffff))) {
      return undefined;
    }
    let position = 0;
    let offsetSpan = 0n;
    let batchCount = 0;
    try {
      while (position < recordSet.byteLength) {
        if (recordSet.byteLength - position < batchHeaderBytes) {
          return undefined;
        }
        const view = new DataView(
          recordSet.buffer,
          recordSet.byteOffset + position,
          recordSet.byteLength - position,
        );
        const batchLength = view.getInt32(8, false);
        if (batchLength < minimumBatchLength || batchLength > this.options.maxBatchBytes - batchHeaderBytes) {
          return undefined;
        }
        const batchBytesLength = batchHeaderBytes + batchLength;
        if (batchBytesLength > recordSet.byteLength - position) {
          return undefined;
        }
        const attributes = view.getInt16(21, false);
        const producerId = view.getBigInt64(43, false);
        const lastOffsetDelta = view.getInt32(23, false);
        if (producerId !== -1n || (attributes & 0x10) !== 0 || (attributes & 0x20) !== 0 ||
          lastOffsetDelta < 0) {
          return undefined;
        }
        offsetSpan += BigInt(lastOffsetDelta) + 1n;
        batchCount += 1;
        position += batchBytesLength;
      }
    } catch {
      return undefined;
    }
    return batchCount > 0 && position === recordSet.byteLength ? offsetSpan : undefined;
  }

  private enqueueBatchedAppend(
    recordSet: Uint8Array,
    leaderEpoch: number | undefined,
    offsetSpan: bigint,
  ): Promise<bigint> {
    let group = this.pendingAppendGroup;
    if (!group || group.sealed || group.leaderEpoch !== leaderEpoch ||
      group.requests.length >= maxBatchedAppendRequests ||
      group.byteLength + recordSet.byteLength > maxBatchedAppendBytes) {
      this.sealPendingAppendGroup();
      group = {
        leaderEpoch,
        requests: [],
        byteLength: 0,
        sealed: false,
      };
      const createdGroup = group;
      this.pendingAppendGroup = createdGroup;
      const operation = this.appendTail.then(async () => {
        const windowMs = this.options.appendBatchWindowMs ?? 0;
        await new Promise<void>((resolve) => {
          if (windowMs === 0) {
            setImmediate(resolve);
          } else {
            setTimeout(resolve, windowMs);
          }
        });
        createdGroup.sealed = true;
        if (this.pendingAppendGroup === createdGroup) {
          this.pendingAppendGroup = undefined;
        }
        await this.flushBatchedAppends(createdGroup);
      });
      this.appendTail = operation.then(() => undefined, () => undefined);
    }

    const activeGroup = group;
    if (!activeGroup) {
      throw new KafkaProtocolError('Kafka append batch could not be queued');
    }
    return new Promise<bigint>((resolve, reject) => {
      activeGroup.requests.push({ recordSet, offsetSpan, resolve, reject });
      activeGroup.byteLength += recordSet.byteLength;
    });
  }

  private sealPendingAppendGroup(): void {
    const group = this.pendingAppendGroup;
    if (group) {
      group.sealed = true;
      this.pendingAppendGroup = undefined;
    }
  }

  private async flushBatchedAppends(group: PendingAppendGroup): Promise<void> {
    if (group.requests.length === 0) {
      return;
    }
    if (group.requests.length > 1 && group.requests.some(({ recordSet }) =>
      !this.isValidBatchedAppendRequest(recordSet))) {
      for (const request of group.requests) {
        try {
          request.resolve(await this.appendBatches(request.recordSet, true, group.leaderEpoch,
            false, true));
        } catch (cause) {
          request.reject(cause);
        }
      }
      return;
    }
    try {
      const firstRequest = group.requests[0];
      const recordSet = group.requests.length === 1 && firstRequest
        ? firstRequest.recordSet
        : Buffer.concat(group.requests.map(({ recordSet: bytes }) => Buffer.from(bytes)), group.byteLength);
      let nextOffset = await this.appendBatches(recordSet, true, group.leaderEpoch, false, true);
      for (const request of group.requests) {
        request.resolve(nextOffset);
        nextOffset += request.offsetSpan;
      }
    } catch (cause) {
      for (const request of group.requests) {
        request.reject(cause);
      }
    }
  }

  private isValidBatchedAppendRequest(recordSet: Uint8Array): boolean {
    try {
      const decoded = decodeRecordSetWithPosition(recordSet, { includeControlRecords: true });
      return decoded.batches.length > 0 && decoded.nextOffset !== null && decoded.batches.every((batch) =>
        batch.producerId === -1n && !batch.isTransactional && !batch.isControlBatch);
    } catch {
      return false;
    }
  }

  appendInternalControlBatch(recordSet: Uint8Array, leaderEpoch?: number): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendInternalControlBatch(recordSet, leaderEpoch));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const { batches } = decodeRecordSetWithPosition(recordSet, { includeControlRecords: true });
      if (batches.length === 0 || batches.some((batch) =>
        !batch.isControlBatch || batch.isTransactional || batch.producerId !== -1n)) {
        throw new KafkaProtocolError('Kafka internal append requires non-transactional control batches');
      }
      return this.appendBatches(recordSet, false, leaderEpoch);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendTransactional(
    recordSet: Uint8Array,
    producerId: bigint,
    producerEpoch: number,
    leaderEpoch?: number,
    ensureTransactionPartition?: (producerId: bigint, producerEpoch: number) => Promise<void>,
  ): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendTransactional(
        recordSet,
        producerId,
        producerEpoch,
        leaderEpoch,
        ensureTransactionPartition,
      ));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const decoded = decodeRecordSetWithPosition(recordSet);
      if (decoded.batches.length === 0 || decoded.batches.some((batch) =>
        !batch.isTransactional || batch.isControlBatch || batch.producerId !== producerId ||
        batch.producerEpoch !== producerEpoch)) {
        throw new KafkaProduceError(invalidTransactionState, 'Kafka transactional Produce batch metadata is invalid');
      }
      const ongoingTransaction = this.ongoingTransactions.get(producerId);
      if (ensureTransactionPartition && ongoingTransaction?.producerEpoch !== producerEpoch) {
        await ensureTransactionPartition(producerId, producerEpoch);
      }
      return this.appendBatches(recordSet, false, leaderEpoch);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendCoordinatorGeneratedTransactionalBatch(
    recordSet: Uint8Array,
    producerId: bigint,
    producerEpoch: number,
    leaderEpoch?: number,
  ): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendCoordinatorGeneratedTransactionalBatch(
        recordSet,
        producerId,
        producerEpoch,
        leaderEpoch,
      ));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const decoded = decodeRecordSetWithPosition(recordSet);
      if (decoded.batches.length === 0 || decoded.batches.some((batch) =>
        !batch.isTransactional || batch.isControlBatch || batch.baseSequence !== -1 ||
        batch.producerId !== producerId || batch.producerEpoch !== producerEpoch)) {
        throw new KafkaProduceError(invalidTransactionState,
          'Kafka coordinator-generated transaction batch metadata is invalid');
      }
      return this.appendBatches(recordSet, false, leaderEpoch, true);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendTransactionMarker(
    recordSet: Uint8Array,
    producerId: bigint,
    producerEpoch: number,
    committed: boolean,
    leaderEpoch?: number,
    transactionVersion = 0,
  ): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendTransactionMarker(
        recordSet,
        producerId,
        producerEpoch,
        committed,
        leaderEpoch,
        transactionVersion,
      ));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const decoded = decodeRecordSetWithPosition(recordSet, { includeControlRecords: true });
      const marker = decoded.batches[0];
      const expectedControlType = committed ? 1 : 0;
      if (decoded.batches.length !== 1 || !marker?.isTransactional || !marker.isControlBatch ||
        marker.producerId !== producerId || marker.producerEpoch !== producerEpoch ||
        marker.controlRecordType !== expectedControlType) {
        throw new KafkaProtocolError('Kafka transaction marker batch metadata is invalid');
      }
      if (transactionVersion < 0 || !Number.isSafeInteger(transactionVersion)) {
        throw new KafkaProtocolError('Kafka transaction marker version is invalid');
      }
      if (marker.coordinatorEpoch === undefined) {
        throw new KafkaProtocolError('Kafka transaction marker coordinator epoch is missing');
      }
      const producerState = this.producerStates.get(producerId);
      const currentProducerEpoch = producerState?.epoch ?? -1;
      const currentCoordinatorEpoch = producerState?.coordinatorEpoch ?? -1;
      const isTv2MarkerRetry = transactionVersion >= 2 && producerEpoch === currentProducerEpoch &&
        (!this.ongoingTransactions.has(producerId) || producerEpoch === 0x7fff);
      const hasInvalidProducerEpoch = transactionVersion >= 2
        ? producerEpoch <= currentProducerEpoch && !isTv2MarkerRetry
        : producerEpoch < currentProducerEpoch;
      if (hasInvalidProducerEpoch) {
        throw new KafkaProduceError(invalidProducerEpoch, 'Kafka transaction marker producer epoch is stale');
      }
      if (marker.coordinatorEpoch < currentCoordinatorEpoch) {
        throw new KafkaProduceError(
          transactionCoordinatorFenced,
          'Kafka transaction marker coordinator epoch is stale',
        );
      }
      return this.appendBatches(recordSet, false, leaderEpoch);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendAsFollower(recordSet: Uint8Array, leaderEpoch: number): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendAsFollower(recordSet, leaderEpoch));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 || leaderEpoch > 0x7fff_ffff) {
      return Promise.reject(new KafkaProtocolError('Kafka leader epoch must be a non-negative INT32'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.appendFollowerBatches(recordSet, leaderEpoch));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  copyRetainedStateTo(target: KafkaPartitionLog): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.copyRetainedStateTo(target));
    }
    this.sealPendingAppendGroup();
    target.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      await target.appendTail;
      if (target.isClosed || target.batches.length > 0 ||
        target.logStartOffsetValue !== this.logStartOffsetValue ||
        target.nextOffsetValue !== this.logStartOffsetValue ||
        this.stateSnapshotOffset !== this.logStartOffsetValue) {
        return;
      }
      const producers = new Map(this.producerStateBase);
      const leaderEpochs = [...this.leaderEpochBaseEntries];
      await target.writePartitionStateSnapshot(this.stateSnapshotOffset, producers, leaderEpochs);
      target.producerStateBase.clear();
      target.producerStates.clear();
      for (const [producerId, state] of producers) {
        target.producerStateBase.set(producerId, state);
        target.producerStates.set(producerId, state);
      }
      target.rebuildProducerStateExpirationIndex();
      replaceArrayContents(target.leaderEpochBaseEntries, leaderEpochs);
      replaceArrayContents(target.leaderEpochEndOffsets, leaderEpochs);
      target.stateSnapshotOffset = this.stateSnapshotOffset;
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  synchronizeOngoingTransactionsTo(target: KafkaPartitionLog): Promise<boolean> {
    this.sealPendingAppendGroup();
    target.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      await target.appendTail;
      if (target.isClosed || target.nextOffsetValue !== this.nextOffsetValue ||
        target.logStartOffsetValue !== this.logStartOffsetValue) {
        return false;
      }
      target.ongoingTransactions.clear();
      for (const [producerId, transaction] of this.ongoingTransactions) {
        target.ongoingTransactions.set(producerId, transaction);
      }
      return true;
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  truncateTo(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.truncateTo(offset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (offset < 0n) {
      return Promise.reject(new KafkaProtocolError('Kafka log truncation offset must be non-negative'));
    }
    this.sealPendingAppendGroup();
    const priorReads = [...this.readOperations];
    const operation = Promise.allSettled([this.appendTail, this.highWatermarkTail, ...priorReads])
      .then(async () => {
        const plan = this.planTruncation(offset);
        if (!plan) {
          return;
        }
        const markerPath = logTruncationMarkerPath(this.options.path);
        try {
          await writeDurableFile(markerPath, encodeLogTruncationMarker({
            offset: plan.offset,
            segmentBaseOffset: plan.targetSegment.baseOffset,
            truncatePosition: plan.truncatePosition,
            legacySegment: plan.targetSegment.path === this.options.path,
          }));
          if (offset < this.highWatermarkValue) {
            await this.resetHighWatermark(offset);
          }
          await this.truncateBatches(plan);
          if (this.cleanerOffsetValue > offset) {
            await this.writeCleanerOffset(offset);
            this.cleanerOffsetValue = offset;
          }
          await unlink(markerPath);
          await syncDirectory(dirname(this.options.path));
        } catch (cause) {
          this.isClosed = true;
          await this.closeSegments().catch(() => undefined);
          throw cause;
        }
      });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  fetch(
    offset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch = true,
    isolationLevel: 0 | 1 = 0,
    maxOffset = this.logEndOffset,
    maxFirstBatchBytes = Number.MAX_SAFE_INTEGER,
  ): Promise<KafkaFetchedBatches> {
    if (this.redirectTarget) {
      return this.redirectTarget.fetch(
        offset,
        maxBytes,
        allowOversizedFirstBatch,
        isolationLevel,
        maxOffset,
        maxFirstBatchBytes,
      );
    }
    if (this.isClosed && this.redirectTransition) {
      return this.redirectTransition.then((log) =>
        log.fetch(offset, maxBytes, allowOversizedFirstBatch, isolationLevel, maxOffset, maxFirstBatchBytes));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (isolationLevel !== 0 && isolationLevel !== 1) {
      return Promise.reject(new KafkaProtocolError('Kafka fetch isolation level must be 0 or 1'));
    }
    if (!Number.isSafeInteger(maxFirstBatchBytes) || maxFirstBatchBytes < 0) {
      return Promise.reject(new KafkaProtocolError('Kafka fetch first-batch size limit must be non-negative'));
    }
    return this.trackRead(this.fetchBatches(
      offset,
      maxBytes,
      allowOversizedFirstBatch,
      isolationLevel,
      maxOffset,
      maxFirstBatchBytes,
    ));
  }

  findOffsetByTimestamp(
    timestamp: bigint,
    maxOffset = this.logEndOffset,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    if (this.redirectTarget) {
      return this.redirectTarget.findOffsetByTimestamp(timestamp, maxOffset);
    }
    if (this.isClosed && this.redirectTransition) {
      return this.redirectTransition.then((log) => log.findOffsetByTimestamp(timestamp, maxOffset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    return this.trackRead(this.searchOffsetByTimestamp(timestamp, maxOffset));
  }

  findOffsetByMaxTimestamp(
    maxOffset = this.logEndOffset,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    if (this.redirectTarget) {
      return this.redirectTarget.findOffsetByMaxTimestamp(maxOffset);
    }
    if (this.isClosed && this.redirectTransition) {
      return this.redirectTransition.then((log) => log.findOffsetByMaxTimestamp(maxOffset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    return this.trackRead(this.searchOffsetByMaxTimestamp(maxOffset));
  }

  leaderEpochForOffset(offset: bigint): number | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.leaderEpochForOffset(offset);
    }
    const entry = this.leaderEpochEndOffsets.find(({ endOffset }) => endOffset > offset);
    return entry && entry.epoch >= 0 ? entry.epoch : undefined;
  }

  private async fetchBatches(
    offset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    isolationLevel: 0 | 1,
    maxOffset: bigint,
    maxFirstBatchBytes: number,
  ): Promise<KafkaFetchedBatches> {
    this.sealPendingAppendGroup();
    await this.appendTail;
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    const selected: Array<{ readonly batch: StoredBatch; bytes: Uint8Array | undefined }> = [];
    let size = 0;
    const lastStableOffset = this.lastStableOffset;
    const visibleOffset = isolationLevel === 1 && lastStableOffset < maxOffset ? lastStableOffset : maxOffset;
    const firstVisibleOffset = offset < this.logStartOffsetValue ? this.logStartOffsetValue : offset;
    const firstBatchIndex = this.firstBatchIndexEndingAfter(firstVisibleOffset);
    for (let batchIndex = firstBatchIndex; batchIndex < this.batches.length; batchIndex += 1) {
      const batch = this.batches.get(batchIndex);
      if (!batch) {
        continue;
      }
      if (batch.endOffset <= firstVisibleOffset) {
        continue;
      }
      if (batch.baseOffset >= visibleOffset || batch.endOffset > visibleOffset) {
        break;
      }
      const partialBatch = batch.baseOffset < firstVisibleOffset;
      if (batch.byteLength > maxFirstBatchBytes &&
        (selected.length === 0 || partialBatch)) {
        return {
          records: null,
          oversizedBatch: true,
          highWatermark: this.highWatermarkValue,
          lastStableOffset,
          logStartOffset: this.logStartOffset,
          abortedTransactions: isolationLevel === 1 ? [] : null,
        };
      }
      if (!partialBatch && size + batch.byteLength > maxBytes &&
        (selected.length > 0 || !allowOversizedFirstBatch)) {
        break;
      }
      if (partialBatch) {
        const segment = this.segmentFor(batch.segmentBaseOffset);
        const originalBytes = await this.readAt(segment, batch.position, batch.byteLength);
        const bytes = filterRecordBatchFromOffset(originalBytes, firstVisibleOffset);
        if (!bytes) {
          continue;
        }
        if (size + bytes.byteLength > maxBytes &&
          (selected.length > 0 || !allowOversizedFirstBatch)) {
          break;
        }
        if (selected.length === 0 && allowOversizedFirstBatch && bytes.byteLength > maxFirstBatchBytes) {
          return {
            records: null,
            oversizedBatch: true,
            highWatermark: this.highWatermarkValue,
            lastStableOffset,
            logStartOffset: this.logStartOffset,
            abortedTransactions: isolationLevel === 1 ? [] : null,
          };
        }
        selected.push({ batch, bytes });
        size += bytes.byteLength;
      } else {
        selected.push({ batch, bytes: undefined });
        size += batch.byteLength;
      }
      if (size >= maxBytes) {
        break;
      }
    }
    for (let batchIndex = 0; batchIndex < selected.length;) {
      const first = selected[batchIndex];
      if (!first || first.bytes !== undefined) {
        batchIndex += 1;
        continue;
      }
      const segment = this.segmentFor(first.batch.segmentBaseOffset);
      const firstPosition = first.batch.position;
      let byteLength = first.batch.byteLength;
      let endBatchIndex = batchIndex + 1;
      while (endBatchIndex < selected.length) {
        const next = selected[endBatchIndex];
        if (!next || next.bytes !== undefined ||
          next.batch.segmentBaseOffset !== first.batch.segmentBaseOffset ||
          next.batch.position !== firstPosition + byteLength) {
          break;
        }
        byteLength += next.batch.byteLength;
        endBatchIndex += 1;
      }
      const bytes = await this.readAt(segment, firstPosition, byteLength);
      let position = 0;
      for (let index = batchIndex; index < endBatchIndex; index += 1) {
        const entry = selected[index];
        if (!entry) {
          continue;
        }
        const entryLength = entry.batch.byteLength;
        entry.bytes = bytes.subarray(position, position + entryLength);
        position += entryLength;
      }
      batchIndex = endBatchIndex;
    }
    const fetchedEndOffset = selected[selected.length - 1]?.batch.endOffset ?? firstVisibleOffset;
    return {
      records: selected.length === 0
        ? null
        : Buffer.concat(selected.map(({ bytes }) => {
          if (bytes === undefined) {
            throw new KafkaProtocolError('Kafka fetch selected a record batch without reading its bytes');
          }
          return bytes;
        }), size),
      highWatermark: this.highWatermarkValue,
      lastStableOffset,
      logStartOffset: this.logStartOffset,
      abortedTransactions: isolationLevel === 1
        ? this.getAbortedTransactions(offset, fetchedEndOffset)
        : null,
    };
  }

  async close(): Promise<void> {
    if (this.isClosed) {
      return;
    }
    this.closeRequested = true;
    this.isClosed = true;
    this.sealPendingAppendGroup();
    await this.appendTail;
    await Promise.allSettled([...this.readOperations]);
    const failures: unknown[] = [];
    const segments = [...this.segments];
    const activeSegment = this.activeSegment;
    if (activeSegment) {
      try {
        this.finalizeTimeIndex(activeSegment);
        await this.persistSegmentIndexes(activeSegment);
        activeSegment.indexDirty = false;
        activeSegment.indexFailed = false;
      } catch (cause) {
        activeSegment.indexDirty = true;
        activeSegment.indexFailed = true;
        failures.push(cause);
      }
    }
    if (this.indexPersistenceFailed || this.segments.some((segment) => segment !== activeSegment && segment.indexDirty)) {
      for (const segment of this.segments) {
        if (segment !== activeSegment && (this.indexPersistenceFailed || segment.indexDirty)) {
          try {
            await this.persistSegmentIndexes(segment);
            segment.indexDirty = false;
            segment.indexFailed = false;
          } catch (cause) {
            segment.indexDirty = true;
            segment.indexFailed = true;
            failures.push(cause);
          }
        }
      }
    }
    this.indexPersistenceFailed = this.segments.some((segment) => segment.indexFailed);
    await this.closeSegments().catch((cause: unknown) => failures.push(cause));
    await this.highWatermarkTail;
    if (this.options.singleReplica && this.highWatermarkCheckpointDirty) {
      try {
        await this.writeHighWatermark(this.highWatermarkValue);
        this.highWatermarkCheckpointDirty = false;
      } catch (cause) {
        failures.push(cause);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, 'Kafka log ' + this.options.path + ' could not close cleanly');
    }
    if (segments.every((segment) =>
      !segment.indexDirty && !segment.indexFailed && segment.batchIndexChecksum !== undefined)) {
      await this.writeCleanShutdownMarker(segments);
    }
  }

  private async closeSegments(): Promise<void> {
    const segments = this.segments.splice(0);
    this.activeSegment = undefined;
    const failures: unknown[] = [];
    for (const segment of segments) {
      try {
        await segment.file.sync();
      } catch (cause) {
        failures.push(cause);
      }
      try {
        await segment.file.close();
      } catch (cause) {
        failures.push(cause);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, `Kafka log ${this.options.path} could not close its segments`);
    }
  }

  private async loadHighWatermark(): Promise<void> {
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.highWatermarkPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} could not be read`, { cause });
      }
      const initialOffset = this.options.singleReplica ? this.nextOffsetValue : 0n;
      if (initialOffset > 0n) {
        await this.persistHighWatermark(initialOffset, true);
      } else {
        this.highWatermarkValue = 0n;
      }
      return;
    }
    const isLegacyCheckpoint = checkpoint.byteLength === legacyHighWatermarkBytes &&
      checkpoint.subarray(0, legacyHighWatermarkMagic.byteLength).equals(legacyHighWatermarkMagic);
    const isCurrentCheckpoint = checkpoint.byteLength === highWatermarkBytes &&
      checkpoint.subarray(0, highWatermarkMagic.byteLength).equals(highWatermarkMagic) &&
      checkpoint.readUInt32BE(12) === crc32c(checkpoint.subarray(0, 12));
    if (!isLegacyCheckpoint && !isCurrentCheckpoint) {
      throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} has an invalid format`);
    }
    const offset = checkpoint.readBigInt64BE(highWatermarkMagic.byteLength);
    if (offset < 0n) {
      throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} is outside the log bounds`);
    }
    if (offset > this.nextOffsetValue) {
      if (!this.recoveredDamagedTail) {
        throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} is outside the log bounds`);
      }
      await this.persistHighWatermark(this.nextOffsetValue, true);
      return;
    }
    this.highWatermarkValue = offset;
    if (isLegacyCheckpoint) {
      await this.persistHighWatermark(offset, true);
    }
    if (this.options.singleReplica && offset < this.nextOffsetValue) {
      await this.persistHighWatermark(this.nextOffsetValue, true);
    }
  }

  private async loadLogStartOffset(): Promise<void> {
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.logStartOffsetPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(
          `Kafka log start offset for ${this.options.topic}-${this.options.partition} could not be read`,
          { cause },
        );
      }
      const inferredOffset = this.stateSnapshotOffset > firstStoredOffset
        ? this.stateSnapshotOffset
        : firstStoredOffset;
      if (inferredOffset > this.highWatermarkValue || inferredOffset > this.nextOffsetValue) {
        throw new KafkaProtocolError(
          `Kafka log start offset for ${this.options.topic}-${this.options.partition} exceeds its high watermark`,
        );
      }
      this.logStartOffsetValue = inferredOffset;
      this.validatePartitionStateBounds(firstStoredOffset, inferredOffset);
      return;
    }
    if (checkpoint.byteLength !== logStartOffsetBytes ||
      !checkpoint.subarray(0, logStartOffsetMagic.byteLength).equals(logStartOffsetMagic) ||
      checkpoint.readUInt32BE(12) !== crc32c(checkpoint.subarray(0, 12))) {
      throw new KafkaProtocolError(
        `Kafka log start offset for ${this.options.topic}-${this.options.partition} has an invalid format`,
      );
    }
    const offset = checkpoint.readBigInt64BE(logStartOffsetMagic.byteLength);
    if (offset < firstStoredOffset || offset > this.nextOffsetValue || offset > this.highWatermarkValue) {
      throw new KafkaProtocolError(
        `Kafka log start offset for ${this.options.topic}-${this.options.partition} is outside the stable log bounds`,
      );
    }
    this.validatePartitionStateBounds(firstStoredOffset, offset);
    this.logStartOffsetValue = offset;
  }

  private async loadCleanerOffset(): Promise<void> {
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.cleanerOffsetPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(
          `Kafka cleaner offset for ${this.options.topic}-${this.options.partition} could not be read`,
          { cause },
        );
      }
      this.cleanerOffsetValue = this.logStartOffsetValue;
      return;
    }
    if (checkpoint.byteLength !== cleanerOffsetBytes ||
      !checkpoint.subarray(0, cleanerOffsetMagic.byteLength).equals(cleanerOffsetMagic) ||
      checkpoint.readUInt32BE(12) !== crc32c(checkpoint.subarray(0, 12))) {
      throw new KafkaProtocolError(
        `Kafka cleaner offset for ${this.options.topic}-${this.options.partition} has an invalid format`,
      );
    }
    const offset = checkpoint.readBigInt64BE(cleanerOffsetMagic.byteLength);
    if (offset < 0n) {
      throw new KafkaProtocolError(
        `Kafka cleaner offset for ${this.options.topic}-${this.options.partition} is negative`,
      );
    }
    if (offset < this.logStartOffsetValue || offset > this.nextOffsetValue || offset > this.highWatermarkValue) {
      this.cleanerOffsetValue = this.logStartOffsetValue;
      await this.writeCleanerOffset(this.cleanerOffsetValue);
      return;
    }
    this.cleanerOffsetValue = offset;
  }

  private async writeCleanerOffset(offset: bigint): Promise<void> {
    if (offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka cleaner offset is outside the supported range');
    }
    const checkpoint = Buffer.alloc(cleanerOffsetBytes);
    cleanerOffsetMagic.copy(checkpoint);
    checkpoint.writeBigInt64BE(offset, cleanerOffsetMagic.byteLength);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    const path = this.cleanerOffsetPath();
    await this.replaceAtomicFile(path, checkpoint, 'Kafka cleaner offset checkpoint');
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  private validatePartitionStateBounds(firstStoredOffset: bigint, logStartOffset: bigint): void {
    if (this.stateSnapshotOffset > logStartOffset ||
      (firstStoredOffset > 0n && this.stateSnapshotOffset < firstStoredOffset)) {
      throw new KafkaProtocolError(
        `Kafka producer state for ${this.options.topic}-${this.options.partition} does not cover its retained log`,
      );
    }
  }

  private persistHighWatermark(offset: bigint, allowDecrease = false): Promise<void> {
    const operation = this.highWatermarkTail.then(async () => {
      if (!allowDecrease && offset <= this.highWatermarkValue) {
        return;
      }
      await this.writeHighWatermark(offset);
      this.highWatermarkValue = offset;
      this.highWatermarkCheckpointDirty = false;
    });
    this.highWatermarkTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private advanceSingleReplicaHighWatermark(offset: bigint): Promise<void> {
    const operation = this.highWatermarkTail.then(() => {
      if (offset > this.highWatermarkValue) {
        this.highWatermarkValue = offset;
        this.highWatermarkCheckpointDirty = true;
      }
    });
    this.highWatermarkTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async writeHighWatermark(offset: bigint): Promise<void> {
    const checkpoint = Buffer.alloc(highWatermarkBytes);
    highWatermarkMagic.copy(checkpoint);
    checkpoint.writeBigInt64BE(offset, highWatermarkMagic.byteLength);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    const path = this.highWatermarkPath();
    const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
    let file: FileHandle | undefined;
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(checkpoint);
      await file.sync();
      await file.close();
      file = undefined;
      await rename(temporaryPath, path);
      const directory = await open(dirname(path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError(
        `Kafka high watermark for ${this.options.topic}-${this.options.partition} could not be persisted`,
        { cause },
      );
    }
  }

  private async writeLogStartOffset(offset: bigint): Promise<void> {
    const checkpoint = Buffer.alloc(logStartOffsetBytes);
    logStartOffsetMagic.copy(checkpoint);
    checkpoint.writeBigInt64BE(offset, logStartOffsetMagic.byteLength);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    const path = this.logStartOffsetPath();
    const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
    let file: FileHandle | undefined;
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(checkpoint);
      await file.sync();
      await file.close();
      file = undefined;
      await rename(temporaryPath, path);
      const directory = await open(dirname(path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError(
        `Kafka log start offset for ${this.options.topic}-${this.options.partition} could not be persisted`,
        { cause },
      );
    }
  }

  private highWatermarkPath(): string {
    return `${this.options.path}.highwatermark`;
  }

  private logStartOffsetPath(): string {
    return `${this.options.path}.logstart`;
  }

  private cleanerOffsetPath(): string {
    return `${this.options.path}.cleaner-offset-checkpoint`;
  }

  private offsetIndexPath(segment: LogSegment): string {
    return `${segment.path}.offset-index`;
  }

  private timeIndexPath(segment: LogSegment): string {
    return `${segment.path}.time-index`;
  }

  private transactionIndexPath(segment: LogSegment): string {
    return `${segment.path}.transaction-index`;
  }

  private partitionStatePath(): string {
    return `${this.options.path}.producer-state`;
  }

  private batchIndexPath(segment: LogSegment): string {
    return segment.path + '.batch-index';
  }

  private findBatchRangeForSegment(segmentBaseOffset: bigint): { readonly start: number; readonly end: number } {
    let lower = 0;
    let upper = this.batches.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const batch = this.batches.get(middle);
      if (batch && batch.segmentBaseOffset < segmentBaseOffset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const start = lower;
    upper = this.batches.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const batch = this.batches.get(middle);
      if (batch && batch.segmentBaseOffset <= segmentBaseOffset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    return { start, end: lower };
  }

  private async loadCleanShutdownBatchIndex(): Promise<boolean> {
    const markerPath = cleanShutdownPath(this.options.path);
    let markerSegments: CleanShutdownSegment[];
    try {
      const markerStat = await stat(markerPath, { bigint: true });
      const maximumExpectedBytes = cleanShutdownHeaderBytes +
        this.segments.length * cleanShutdownEntryBytes + indexChecksumBytes;
      if (markerStat.size > BigInt(cleanShutdownMaximumBytes) ||
        markerStat.size > BigInt(maximumExpectedBytes)) {
        return false;
      }
      markerSegments = decodeCleanShutdownMarker(await readFile(markerPath));
    } catch {
      return false;
    }
    if (markerSegments.length !== this.segments.length) {
      return false;
    }

    this.batches.clear();
    let expectedOffset = this.segments[0]?.baseOffset ?? 0n;
    try {
      for (let segmentIndex = 0; segmentIndex < this.segments.length; segmentIndex += 1) {
        const segment = this.segments[segmentIndex];
        const markerSegment = markerSegments[segmentIndex];
        if (!segment || !markerSegment || markerSegment.baseOffset !== segment.baseOffset) {
          throw new KafkaProtocolError('Kafka clean shutdown marker does not match the log segments');
        }
        const segmentStat = await stat(segment.path, { bigint: true });
        if (segmentStat.size !== BigInt(markerSegment.dataSize) ||
          segmentStat.mtimeNs !== markerSegment.mtimeNs || segmentStat.ctimeNs !== markerSegment.ctimeNs ||
          segment.size !== markerSegment.dataSize) {
          throw new KafkaProtocolError('Kafka clean shutdown marker does not match a log segment');
        }
        if (segment.baseOffset !== expectedOffset) {
          if (segment.baseOffset <= expectedOffset || segment.baseOffset > this.stateSnapshotOffset) {
            throw new KafkaProtocolError('Kafka clean log index has a discontinuous segment sequence');
          }
          expectedOffset = segment.baseOffset;
        }
        if (segment.size === 0 && this.segments.length !== 1) {
          throw new KafkaProtocolError('Kafka clean log index contains an unexpected empty segment');
        }
        expectedOffset = await this.loadBatchIndexForSegment(segment, markerSegment, expectedOffset);
      }
    } catch {
      this.batches.clear();
      for (const segment of this.segments) {
        segment.batchIndexChecksum = undefined;
      }
      return false;
    }
    this.nextOffsetValue = expectedOffset;
    this.activeSegment = this.segments[this.segments.length - 1];
    return true;
  }

  private async loadBatchIndexForSegment(
    segment: LogSegment,
    markerSegment: CleanShutdownSegment,
    initialOffset: bigint,
  ): Promise<bigint> {
    const path = this.batchIndexPath(segment);
    const file = await open(path, 'r');
    try {
      const fileStat = await file.stat({ bigint: true });
      const expectedFileSize = BigInt(batchIndexHeaderBytes) +
        BigInt(markerSegment.batchCount) * BigInt(batchIndexEntryBytes) + BigInt(indexChecksumBytes);
      if (fileStat.size !== expectedFileSize || expectedFileSize > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new KafkaProtocolError('Kafka partition batch index has an invalid length');
      }
      const header = Buffer.alloc(batchIndexHeaderBytes);
      await this.readExactFileRegion(file, header, 0);
      const dataSize = header.readBigUInt64BE(20);
      if (!header.subarray(0, batchIndexMagic.byteLength).equals(batchIndexMagic) ||
        header.readUInt16BE(4) !== 2 || header.readUInt16BE(6) !== 0 ||
        header.readUInt32BE(8) !== markerSegment.batchCount ||
        header.readBigInt64BE(12) !== segment.baseOffset ||
        dataSize !== BigInt(markerSegment.dataSize)) {
        throw new KafkaProtocolError('Kafka partition batch index has an invalid header');
      }
      let checksum = crc32c(header);
      let expectedPosition = 0;
      let expectedOffset = initialOffset;
      const rowsPerChunk = 512;
      let remainingRows = markerSegment.batchCount;
      let readPosition = batchIndexHeaderBytes;
      while (remainingRows > 0) {
        const rowCount = Math.min(remainingRows, rowsPerChunk);
        const rowBytes = Buffer.allocUnsafe(rowCount * batchIndexEntryBytes);
        await this.readExactFileRegion(file, rowBytes, readPosition);
        checksum = crc32c(rowBytes, checksum);
        for (let rowIndex = 0; rowIndex < rowCount; rowIndex += 1) {
          const start = rowIndex * batchIndexEntryBytes;
          const batch = decodeBatchIndexEntry(
            rowBytes.subarray(start, start + batchIndexEntryBytes),
            segment.baseOffset,
            expectedPosition,
          );
          if (batch.baseOffset !== expectedOffset ||
            batch.byteLength > (this.options.maxBatchBytes ?? 0x7fff_ffff) ||
            batch.byteLength > segment.size - expectedPosition ||
            (expectedPosition === 0 && batch.baseOffset !== segment.baseOffset)) {
            throw new KafkaProtocolError('Kafka partition batch index has invalid batch boundaries');
          }
          this.batches.push(batch);
          expectedPosition += batch.byteLength;
          expectedOffset = batch.endOffset;
        }
        remainingRows -= rowCount;
        readPosition += rowBytes.byteLength;
      }
      if (expectedPosition !== segment.size || (segment.size > 0 && markerSegment.batchCount === 0)) {
        throw new KafkaProtocolError('Kafka partition batch index does not cover its log segment');
      }
      const trailer = Buffer.alloc(indexChecksumBytes);
      await this.readExactFileRegion(file, trailer, readPosition);
      const storedChecksum = trailer.readUInt32BE(0);
      if (storedChecksum !== checksum || storedChecksum !== markerSegment.batchIndexChecksum) {
        throw new KafkaProtocolError('Kafka partition batch index has an invalid checksum');
      }
      segment.batchIndexChecksum = storedChecksum;
      return expectedOffset;
    } finally {
      await file.close();
    }
  }

  private async readExactFileRegion(file: FileHandle, target: Buffer, position: number): Promise<void> {
    let bytesRead = 0;
    while (bytesRead < target.byteLength) {
      const result = await file.read(target, bytesRead, target.byteLength - bytesRead, position + bytesRead);
      if (result.bytesRead === 0) {
        throw new KafkaProtocolError('Kafka partition batch index ended unexpectedly');
      }
      bytesRead += result.bytesRead;
    }
  }

  private async invalidateCleanShutdownMarker(): Promise<void> {
    const markerPath = cleanShutdownPath(this.options.path);
    try {
      await unlink(markerPath);
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return;
      }
      throw new KafkaProtocolError('Kafka clean shutdown marker could not be invalidated', { cause });
    }
    await syncDirectory(dirname(markerPath));
  }

  private async writeCleanShutdownMarker(segments: readonly LogSegment[]): Promise<boolean> {
    const checkpoint: CleanShutdownSegment[] = [];
    if (segments.length === 0 || (segments.some((segment) => segment.size === 0) && segments.length > 1)) {
      return false;
    }
    for (const segment of segments) {
      const checksum = segment.batchIndexChecksum;
      if (checksum === undefined) {
        return false;
      }
      let segmentStat;
      try {
        segmentStat = await stat(segment.path, { bigint: true });
      } catch {
        return false;
      }
      if (segmentStat.size !== BigInt(segment.size) ||
        segmentStat.size > BigInt(Number.MAX_SAFE_INTEGER)) {
        return false;
      }
      const batchRange = this.findBatchRangeForSegment(segment.baseOffset);
      checkpoint.push({
        baseOffset: segment.baseOffset,
        dataSize: Number(segmentStat.size),
        mtimeNs: segmentStat.mtimeNs,
        ctimeNs: segmentStat.ctimeNs,
        batchCount: batchRange.end - batchRange.start,
        batchIndexChecksum: checksum,
      });
    }
    const marker = encodeCleanShutdownMarker(checkpoint);
    if (marker.byteLength > cleanShutdownMaximumBytes) {
      return false;
    }
    try {
      await writeDurableFile(cleanShutdownPath(this.options.path), marker);
      return true;
    } catch {
      return false;
    }
  }

  private async loadPartitionStateSnapshot(): Promise<void> {
    if (this.segments[0]?.baseOffset === 0n) {
      return;
    }
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.partitionStatePath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return;
      }
      throw new KafkaProtocolError(
        `Kafka producer state for ${this.options.topic}-${this.options.partition} could not be read`,
        { cause },
      );
    }
    const magic = checkpoint.subarray(0, partitionStateMagic.byteLength);
    const version = checkpoint.byteLength >= 6 ? checkpoint.readUInt16BE(4) : -1;
    const legacyFormat = magic.equals(legacyPartitionStateMagic) && version === 1;
    const currentFormat = magic.equals(partitionStateMagic) && version === 2;
    if (checkpoint.byteLength < partitionStateHeaderBytes + indexChecksumBytes ||
      (!legacyFormat && !currentFormat)) {
      throw new KafkaProtocolError(
        `Kafka producer state for ${this.options.topic}-${this.options.partition} has an invalid format`,
      );
    }
    const producerEntryBytes = legacyFormat ? legacyProducerStateEntryBytes : producerStateEntryBytes;
    const producerEntryHeaderBytes = legacyFormat ? 20 : producerStateEntryHeaderBytes;
    const producerCount = checkpoint.readUInt32BE(16);
    const leaderEpochCount = checkpoint.readUInt32BE(20);
    const contentLength = partitionStateHeaderBytes + producerCount * producerEntryBytes +
      leaderEpochCount * leaderEpochEntryBytes;
    if (!Number.isSafeInteger(contentLength) || contentLength + indexChecksumBytes !== checkpoint.byteLength ||
      checkpoint.readUInt32BE(contentLength) !== crc32c(checkpoint.subarray(0, contentLength))) {
      throw new KafkaProtocolError(
        `Kafka producer state for ${this.options.topic}-${this.options.partition} has an invalid checksum or length`,
      );
    }
    const snapshotOffset = checkpoint.readBigInt64BE(8);
    if (snapshotOffset < 0n) {
      throw new KafkaProtocolError(
        `Kafka producer state for ${this.options.topic}-${this.options.partition} has an invalid offset`,
      );
    }
    const producers = new Map<bigint, ProducerState>();
    let position = partitionStateHeaderBytes;
    for (let producerIndex = 0; producerIndex < producerCount; producerIndex += 1) {
      const producerId = checkpoint.readBigInt64BE(position);
      const epoch = checkpoint.readInt32BE(position + 8);
      const lastSequence = checkpoint.readInt32BE(position + 12);
      const coordinatorEpoch = legacyFormat ? -1 : checkpoint.readInt32BE(position + 16);
      const lastTimestamp = legacyFormat ? -1n : checkpoint.readBigInt64BE(position + 20);
      const recentBatchCount = checkpoint.readUInt8(position + (legacyFormat ? 16 : 28));
      if (producerId < 0n || epoch < 0 || lastSequence < (legacyFormat ? 0 : -1) ||
        lastSequence >= maxProducerSequence || coordinatorEpoch < -1 || lastTimestamp < -1n ||
        recentBatchCount > maxRecentProducerBatches || (legacyFormat && recentBatchCount < 1) ||
        (recentBatchCount === 0 && lastSequence !== -1)) {
        throw new KafkaProtocolError(
          `Kafka producer state for ${this.options.topic}-${this.options.partition} contains an invalid producer entry`,
        );
      }
      const recentBatches: RecentProducerBatch[] = [];
      for (let batchIndex = 0; batchIndex < recentBatchCount; batchIndex += 1) {
        const batchPosition = position + producerEntryHeaderBytes + batchIndex * 16;
        const firstSequence = checkpoint.readInt32BE(batchPosition);
        const lastBatchSequence = checkpoint.readInt32BE(batchPosition + 4);
        const baseOffset = checkpoint.readBigInt64BE(batchPosition + 8);
        const previousBatch = recentBatches[recentBatches.length - 1];
        if (firstSequence < 0 || firstSequence >= maxProducerSequence || lastBatchSequence < 0 ||
          lastBatchSequence >= maxProducerSequence || baseOffset < 0n || baseOffset >= snapshotOffset ||
          (previousBatch && (baseOffset <= previousBatch.baseOffset ||
            (previousBatch.lastSequence + 1) % maxProducerSequence !== firstSequence))) {
          throw new KafkaProtocolError(
            `Kafka producer state for ${this.options.topic}-${this.options.partition} contains invalid batch history`,
          );
        }
        recentBatches.push({ firstSequence, lastSequence: lastBatchSequence, baseOffset });
      }
      if ((recentBatches.length > 0 && recentBatches[recentBatches.length - 1]?.lastSequence !== lastSequence) ||
        producers.has(producerId)) {
        throw new KafkaProtocolError(
          `Kafka producer state for ${this.options.topic}-${this.options.partition} contains inconsistent producer history`,
        );
      }
      producers.set(producerId, { epoch, lastSequence, lastTimestamp, coordinatorEpoch, recentBatches });
      position += producerEntryBytes;
    }
    const leaderEpochs: LeaderEpochEndOffset[] = [];
    for (let epochIndex = 0; epochIndex < leaderEpochCount; epochIndex += 1) {
      const epoch = checkpoint.readInt32BE(position);
      const endOffset = checkpoint.readBigInt64BE(position + 4);
      const previous = leaderEpochs[leaderEpochs.length - 1];
      if (epoch < 0 || endOffset < 0n || endOffset > snapshotOffset ||
        (previous && (epoch <= previous.epoch || endOffset <= previous.endOffset))) {
        throw new KafkaProtocolError(
          `Kafka producer state for ${this.options.topic}-${this.options.partition} contains invalid leader epoch history`,
        );
      }
      leaderEpochs.push({ epoch, endOffset });
      position += leaderEpochEntryBytes;
    }
    this.stateSnapshotOffset = snapshotOffset;
    this.producerStateBase.clear();
    this.producerStates.clear();
    for (const [producerId, state] of producers) {
      this.producerStateBase.set(producerId, state);
      this.producerStates.set(producerId, state);
    }
    this.rebuildProducerStateExpirationIndex();
    replaceArrayContents(this.leaderEpochBaseEntries, leaderEpochs);
    replaceArrayContents(this.leaderEpochEndOffsets, leaderEpochs);
  }

  private recordLeaderEpoch(entries: LeaderEpochEndOffset[], batch: StoredBatch): void {
    if (batch.leaderEpoch < 0) {
      return;
    }
    const lastEntry = entries[entries.length - 1];
    if (lastEntry?.epoch === batch.leaderEpoch && batch.endOffset > lastEntry.endOffset) {
      entries[entries.length - 1] = { epoch: batch.leaderEpoch, endOffset: batch.endOffset };
      return;
    }
    while (entries.length > 0) {
      const last = entries[entries.length - 1];
      if (!last || (last.epoch < batch.leaderEpoch && last.endOffset <= batch.baseOffset)) {
        break;
      }
      entries.pop();
    }
    entries.push({ epoch: batch.leaderEpoch, endOffset: batch.endOffset });
  }

  private async advanceStateSnapshot(offset: bigint): Promise<void> {
    if (offset < this.stateSnapshotOffset) {
      throw new KafkaProtocolError('Kafka partition state snapshot offset cannot move backwards');
    }
    if (offset === this.stateSnapshotOffset) {
      return;
    }
    const producers = new Map(this.producerStateBase);
    const leaderEpochs = [...this.leaderEpochBaseEntries];
    for (const batch of this.batches) {
      if (batch.endOffset <= this.stateSnapshotOffset || batch.endOffset > offset) {
        continue;
      }
      if (batch.producerId >= 0n) {
        const state = advanceProducerState(
          producers.get(batch.producerId),
          batch.producerEpoch,
          batch.baseSequence,
          batch.lastOffsetDelta,
          batch.baseOffset,
          batch.maxTimestamp,
          batch.coordinatorEpoch,
        );
        producers.set(batch.producerId, state);
      }
      this.recordLeaderEpoch(leaderEpochs, batch);
    }
    const firstEpochAfterStart = leaderEpochs.findIndex((entry) => entry.endOffset > offset);
    if (firstEpochAfterStart > 0) {
      leaderEpochs.splice(0, firstEpochAfterStart);
    } else if (firstEpochAfterStart < 0 && leaderEpochs.length > 0) {
      leaderEpochs.splice(0, leaderEpochs.length - 1);
      const lastEpoch = leaderEpochs[0];
      if (lastEpoch && lastEpoch.endOffset < offset) {
        leaderEpochs[0] = { epoch: lastEpoch.epoch, endOffset: offset };
      }
    }
    await this.writePartitionStateSnapshot(offset, producers, leaderEpochs);
    this.producerStateBase.clear();
    for (const [producerId, state] of producers) {
      this.producerStateBase.set(producerId, state);
    }
    this.rebuildProducerStateExpirationIndex();
    replaceArrayContents(this.leaderEpochBaseEntries, leaderEpochs);
    this.stateSnapshotOffset = offset;
  }

  private async writePartitionStateSnapshot(
    offset: bigint,
    producers: ReadonlyMap<bigint, ProducerState>,
    leaderEpochs: readonly LeaderEpochEndOffset[],
  ): Promise<void> {
    const checkpoint = encodePartitionStateSnapshot(offset, producers, leaderEpochs);
    const path = this.partitionStatePath();
    await this.replaceAtomicFile(path, checkpoint, 'Kafka partition state snapshot');
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  private async expireProducerStates(currentTimeMs: number): Promise<void> {
    const now = BigInt(currentTimeMs);
    const expirationMs = BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    if (this.producerStateExpirationIndexInitialized &&
      (this.nextProducerStateExpirationAt === undefined || now < this.nextProducerStateExpirationAt)) {
      return;
    }

    let hasExpiredState = false;
    for (const states of [this.producerStates, this.producerStateBase]) {
      for (const [producerId, state] of states) {
        if (this.isProducerStateExpired(producerId, state, now, expirationMs)) {
          hasExpiredState = true;
          break;
        }
      }
      if (hasExpiredState) {
        break;
      }
    }
    if (!hasExpiredState) {
      this.rebuildProducerStateExpirationIndex();
      return;
    }

    await this.advanceStateSnapshot(this.logStartOffsetValue);
    let baseChanged = false;
    for (const states of [this.producerStates, this.producerStateBase]) {
      for (const [producerId, state] of states) {
        if (!this.isProducerStateExpired(producerId, state, now, expirationMs)) {
          continue;
        }
        states.delete(producerId);
        if (states === this.producerStateBase) {
          baseChanged = true;
        }
      }
    }
    if (baseChanged) {
      await this.writePartitionStateSnapshot(
        this.stateSnapshotOffset,
        this.producerStateBase,
        this.leaderEpochBaseEntries,
      );
    }
    this.rebuildProducerStateExpirationIndex();
  }

  private noteProducerStateExpiration(producerId: bigint, state: ProducerState): void {
    if (!this.producerStateExpirationIndexInitialized || this.ongoingTransactions.has(producerId) ||
      state.lastTimestamp < 0n) {
      return;
    }
    const expirationAt = state.lastTimestamp +
      BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    if (this.nextProducerStateExpirationAt === undefined || expirationAt < this.nextProducerStateExpirationAt) {
      this.nextProducerStateExpirationAt = expirationAt;
    }
  }

  private rebuildProducerStateExpirationIndex(): void {
    const expirationMs = BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    let nextExpirationAt: bigint | undefined;
    for (const states of [this.producerStates, this.producerStateBase]) {
      for (const [producerId, state] of states) {
        if (this.ongoingTransactions.has(producerId) || state.lastTimestamp < 0n) {
          continue;
        }
        const expirationAt = state.lastTimestamp + expirationMs;
        if (nextExpirationAt === undefined || expirationAt < nextExpirationAt) {
          nextExpirationAt = expirationAt;
        }
      }
    }
    this.nextProducerStateExpirationAt = nextExpirationAt;
    this.producerStateExpirationIndexInitialized = true;
  }

  private invalidateProducerStateExpirationIndex(): void {
    this.nextProducerStateExpirationAt = undefined;
    this.producerStateExpirationIndexInitialized = false;
  }

  private isProducerStateExpired(
    producerId: bigint,
    state: ProducerState,
    currentTimeMs: bigint,
    expirationMs: bigint,
  ): boolean {
    return !this.ongoingTransactions.has(producerId) && state.lastTimestamp >= 0n &&
      currentTimeMs - state.lastTimestamp >= expirationMs;
  }

  private async rewriteCompactedSegment(
    segment: LogSegment,
    batches: readonly StoredBatch[],
    removedOffsets: ReadonlySet<bigint>,
    deleteHorizonMs: bigint,
  ): Promise<void> {
    const output: Buffer[] = [];
    const rewrittenBatches: StoredBatch[] = [];
    let position = 0;
    for (const batch of batches) {
      const original = await this.readAt(segment, batch.position, batch.byteLength);
      const rewritten = Buffer.from(filterRecordBatchByRemovedOffsets(original, removedOffsets, {
        deleteHorizonMs,
      }));
      const decoded = decodeRecordSetWithPosition(rewritten, { includeControlRecords: true });
      const rewrittenBatch = decoded.batches[0];
      if (decoded.batches.length !== 1 || !rewrittenBatch) {
        throw new KafkaProtocolError(`Kafka compacted log segment ${segment.path} has an invalid batch`);
      }
      rewrittenBatches.push({
        ...batch,
        maxTimestamp: rewrittenBatch.maxTimestamp,
        position,
        byteLength: rewritten.byteLength,
      });
      output.push(rewritten);
      position += rewritten.byteLength;
    }
    const contents = Buffer.concat(output, position);
    await this.replaceCompactedSegmentFile(segment, contents);

    const firstBatchIndex = this.batches.findIndex((batch) => batch.segmentBaseOffset === segment.baseOffset);
    if (firstBatchIndex < 0) {
      this.isClosed = true;
      await this.closeSegments().catch(() => undefined);
      throw new KafkaProtocolError(`Kafka compacted log segment ${segment.path} has no indexed batches`);
    }
    const oldBatchCount = batches.length;
    this.batches.replaceRange(firstBatchIndex, oldBatchCount, rewrittenBatches);
  }

  private async replaceCompactedSegmentFile(segment: LogSegment, contents: Buffer): Promise<void> {
    const temporaryPath = `${segment.path}.cleaning.${randomBytes(8).toString('hex')}`;
    let temporaryFile: FileHandle | undefined;
    let replacementFile: FileHandle | undefined;
    let renamed = false;
    try {
      temporaryFile = await open(temporaryPath, 'wx', 0o600);
      await temporaryFile.writeFile(contents);
      await temporaryFile.sync();
      await temporaryFile.close();
      temporaryFile = undefined;
      await rename(temporaryPath, segment.path);
      renamed = true;
      const directory = await open(dirname(this.options.path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
      replacementFile = await open(segment.path, 'a+');
      const previousFile = segment.file;
      segment.file = replacementFile;
      replacementFile = undefined;
      segment.size = contents.byteLength;
      await previousFile.close();
    } catch (cause) {
      await temporaryFile?.close().catch(() => undefined);
      await replacementFile?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      if (renamed) {
        this.isClosed = true;
        await this.closeSegments().catch(() => undefined);
      }
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} could not be compacted`, { cause });
    }
  }

  private async pruneSegmentsBeforeLogStart(offset: bigint): Promise<void> {
    const inactiveSegments = this.segments.slice(0, -1);
    if (inactiveSegments.length === 0) {
      return;
    }
    const candidates: LogSegment[] = [];
    const openTransactionOffsets = Array.from(
      this.ongoingTransactions.values(),
      ({ firstOffset }) => firstOffset,
    ).sort(compareBigIntOffsets);
    let nextOpenTransactionIndex = 0;
    const batchIterator = this.batches[Symbol.iterator]();
    let nextBatch = batchIterator.next();
    for (let segmentIndex = 0; segmentIndex < inactiveSegments.length; segmentIndex += 1) {
      const segment = inactiveSegments[segmentIndex];
      if (!segment) {
        continue;
      }
      if (segmentIndex > 0 && segmentIndex % 64 === 0) {
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
      let lastBatch: StoredBatch | undefined;
      while (!nextBatch.done && nextBatch.value.segmentBaseOffset < segment.baseOffset) {
        nextBatch = batchIterator.next();
      }
      while (!nextBatch.done && nextBatch.value.segmentBaseOffset === segment.baseOffset) {
        lastBatch = nextBatch.value;
        nextBatch = batchIterator.next();
      }
      if (!lastBatch || lastBatch.endOffset > offset) {
        break;
      }
      nextOpenTransactionIndex = firstBigIntOffsetAtOrAfter(
        openTransactionOffsets,
        nextOpenTransactionIndex,
        segment.baseOffset,
      );
      const nextOpenTransactionOffset = openTransactionOffsets[nextOpenTransactionIndex];
      if (nextOpenTransactionOffset !== undefined && nextOpenTransactionOffset < lastBatch.endOffset) {
        break;
      }
      candidates.push(segment);
    }
    if (candidates.length === 0) {
      return;
    }
    await Promise.allSettled([...this.readOperations]);

    const removed: Array<{ readonly segment: LogSegment; readonly tombstonePath?: string }> = [];
    for (const segment of candidates) {
      const tombstonePath = `${segment.path}.deleted.${randomBytes(8).toString('hex')}`;
      try {
        await rename(segment.path, tombstonePath);
      } catch (cause) {
        if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
          break;
        }
      }
      await segment.file.close().catch(() => undefined);
      removed.push({ segment, tombstonePath });
    }
    if (removed.length === 0) {
      return;
    }

    const removedBases = new Set(removed.map(({ segment }) => segment.baseOffset));
    this.segments.splice(0, removed.length);
    let removedBatchCount = 0;
    while (removedBatchCount < this.batches.length) {
      const batch = this.batches.get(removedBatchCount);
      if (!batch || !removedBases.has(batch.segmentBaseOffset)) {
        break;
      }
      removedBatchCount += 1;
    }
    this.batches.removePrefix(removedBatchCount);

    const directoryPath = dirname(this.options.path);
    const directory = await open(directoryPath, 'r').catch(() => undefined);
    await directory?.sync().catch(() => undefined);
    await directory?.close().catch(() => undefined);
    await this.removeOrphanIndexFiles().catch(() => undefined);
    for (const { tombstonePath } of removed) {
      if (tombstonePath) {
        await unlink(tombstonePath).catch(() => undefined);
      }
    }
    const cleanupDirectory = await open(directoryPath, 'r').catch(() => undefined);
    await cleanupDirectory?.sync().catch(() => undefined);
    await cleanupDirectory?.close().catch(() => undefined);
  }

  private async replaceAtomicFile(path: string, contents: Buffer, description: string): Promise<void> {
    const temporaryPath = `${path}.tmp.${randomBytes(8).toString('hex')}`;
    let file: FileHandle | undefined;
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(contents);
      await file.sync();
      await file.close();
      file = undefined;
      await rename(temporaryPath, path);
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError(`${description} ${path} could not be persisted`, { cause });
    }
  }

  private async persistBatchIndex(segment: LogSegment): Promise<void> {
    const range = this.findBatchRangeForSegment(segment.baseOffset);
    const batchCount = range.end - range.start;
    const header = Buffer.alloc(batchIndexHeaderBytes);
    batchIndexMagic.copy(header);
    header.writeUInt16BE(2, 4);
    header.writeUInt32BE(batchCount, 8);
    header.writeBigInt64BE(segment.baseOffset, 12);
    header.writeBigUInt64BE(BigInt(segment.size), 20);

    const path = this.batchIndexPath(segment);
    const temporaryPath = path + '.tmp.' + randomBytes(8).toString('hex');
    let file: FileHandle | undefined;
    let checksum = crc32c(header);
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(header);
      const rowsPerChunk = 512;
      for (let first = range.start; first < range.end; first += rowsPerChunk) {
        const rowCount = Math.min(rowsPerChunk, range.end - first);
        const rows = Buffer.allocUnsafe(rowCount * batchIndexEntryBytes);
        for (let rowIndex = 0; rowIndex < rowCount; rowIndex += 1) {
          const batch = this.batches.get(first + rowIndex);
          if (!batch || batch.segmentBaseOffset !== segment.baseOffset) {
            throw new KafkaProtocolError('Kafka partition batch index contains an invalid batch range');
          }
          encodeBatchIndexEntry(batch).copy(rows, rowIndex * batchIndexEntryBytes);
        }
        checksum = crc32c(rows, checksum);
        await file.writeFile(rows);
      }
      const trailer = Buffer.alloc(indexChecksumBytes);
      trailer.writeUInt32BE(checksum, 0);
      await file.writeFile(trailer);
      await file.sync();
      await file.close();
      file = undefined;
      await rename(temporaryPath, path);
      segment.batchIndexChecksum = checksum;
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError('Kafka partition batch index could not be persisted', { cause });
    }
  }

  private async persistSegmentIndexes(segment: LogSegment): Promise<void> {
    await this.replaceAtomicFile(this.offsetIndexPath(segment), encodeOffsetIndex(segment), 'Kafka segment index');
    await this.replaceAtomicFile(this.timeIndexPath(segment), encodeTimeIndex(segment), 'Kafka segment index');
    await this.replaceAtomicFile(
      this.transactionIndexPath(segment),
      encodeTransactionIndex(segment),
      'Kafka segment index',
    );
    await this.persistBatchIndex(segment);
    const directory = await open(dirname(this.options.path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  private async deleteSegmentIndexes(segment: LogSegment): Promise<void> {
    for (const path of [
      this.offsetIndexPath(segment),
      this.timeIndexPath(segment),
      this.transactionIndexPath(segment),
      this.batchIndexPath(segment),
    ]) {
      try {
        await unlink(path);
      } catch (cause) {
        if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
          throw cause;
        }
      }
    }
  }

  private async removeOrphanIndexFiles(): Promise<void> {
    const directory = dirname(this.options.path);
    const legacyName = basename(this.options.path);
    const segmentPrefix = `${legacyName}.segment.`;
    const knownSegments = new Set(this.segments.map((segment) => basename(segment.path)));
    for (const entry of await readdir(directory)) {
      let segmentName: string | undefined;
      let isTemporary = false;
      for (const suffix of ['.offset-index', '.time-index', '.transaction-index', '.batch-index']) {
        const temporaryStart = entry.indexOf(`${suffix}.tmp.`);
        if (temporaryStart >= 0) {
          segmentName = entry.slice(0, temporaryStart);
          isTemporary = true;
          break;
        }
        if (entry.endsWith(suffix)) {
          segmentName = entry.slice(0, -suffix.length);
          break;
        }
      }
      if (!segmentName || (!isTemporary && knownSegments.has(segmentName))) {
        continue;
      }
      const isOwnedSegment = segmentName === legacyName ||
        (segmentName.startsWith(segmentPrefix) && /^\d{20}$/u.test(segmentName.slice(segmentPrefix.length)));
      if (isOwnedSegment) {
        await unlink(join(directory, entry)).catch((cause: unknown) => {
          if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cause;
          }
        });
      }
    }
  }

  private indexBatch(segment: LogSegment, batch: StoredBatch): void {
    if (segment.firstBatchTimestamp === undefined) {
      segment.firstBatchTimestamp = batch.maxTimestamp >= 0n ? batch.maxTimestamp : null;
    }
    if (batch.maxTimestamp > segment.maxTimestampSoFar) {
      segment.maxTimestampSoFar = batch.maxTimestamp;
      segment.maxTimestampOffset = batch.endOffset - 1n;
      segment.maxTimestampPosition = batch.position;
    }
    if (segment.bytesSinceLastIndexEntry > defaultIndexIntervalBytes) {
      const offset = batch.endOffset - 1n;
      const lastOffsetEntry = segment.offsetIndexEntries[segment.offsetIndexEntries.length - 1];
      if (!lastOffsetEntry || offset > lastOffsetEntry.offset) {
        segment.offsetIndexEntries.push({ offset, position: batch.position });
      }
      const lastTimeEntry = segment.timeIndexEntries[segment.timeIndexEntries.length - 1];
      if (segment.maxTimestampSoFar >= 0n &&
        (!lastTimeEntry || (segment.maxTimestampSoFar > lastTimeEntry.timestamp &&
          segment.maxTimestampOffset > lastTimeEntry.offset))) {
        segment.timeIndexEntries.push({
          timestamp: segment.maxTimestampSoFar,
          offset: segment.maxTimestampOffset,
          position: segment.maxTimestampPosition,
        });
      }
      segment.bytesSinceLastIndexEntry = 0;
    }
    segment.bytesSinceLastIndexEntry += batch.byteLength;
  }

  private finalizeTimeIndex(segment: LogSegment): void {
    if (segment.maxTimestampSoFar < 0n) {
      return;
    }
    const lastEntry = segment.timeIndexEntries[segment.timeIndexEntries.length - 1];
    if (!lastEntry || segment.maxTimestampSoFar > lastEntry.timestamp) {
      segment.timeIndexEntries.push({
        timestamp: segment.maxTimestampSoFar,
        offset: segment.maxTimestampOffset,
        position: segment.maxTimestampPosition,
      });
    }
  }

  private resetSegmentIndexes(segment: LogSegment): void {
    segment.offsetIndexEntries.length = 0;
    segment.timeIndexEntries.length = 0;
    segment.firstBatchTimestamp = undefined;
    segment.bytesSinceLastIndexEntry = 0;
    segment.maxTimestampSoFar = -1n;
    segment.maxTimestampOffset = -1n;
    segment.maxTimestampPosition = 0;
  }

  private firstBatchIndexEndingAfter(offset: bigint): number {
    let lower = 0;
    let upper = this.segments.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const segment = this.segments[middle];
      if (segment && segment.baseOffset <= offset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const segment = this.segments[Math.max(0, lower - 1)];
    if (!segment) {
      return 0;
    }
    lower = 0;
    upper = segment.offsetIndexEntries.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const entry = segment.offsetIndexEntries[middle];
      if (entry && entry.offset <= offset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const candidate = segment.offsetIndexEntries[lower - 1];
    return this.firstBatchIndexAtPosition(segment.baseOffset, candidate?.position ?? 0);
  }

  private firstBatchIndexAtPosition(segmentBaseOffset: bigint, position: number): number {
    let lower = 0;
    let upper = this.batches.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const batch = this.batches.get(middle);
      if (batch && (batch.segmentBaseOffset < segmentBaseOffset ||
        (batch.segmentBaseOffset === segmentBaseOffset && batch.position < position))) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    return lower;
  }

  private rebuildSegmentIndexes(): void {
    for (const segment of this.segments) {
      this.resetSegmentIndexes(segment);
    }
    for (const batch of this.batches) {
      this.indexBatch(this.segmentFor(batch.segmentBaseOffset), batch);
    }
    for (const segment of this.segments) {
      if (segment !== this.activeSegment) {
        this.finalizeTimeIndex(segment);
      }
    }
  }

  private async persistIndexesBestEffort(segments: readonly LogSegment[]): Promise<void> {
    for (const segment of segments) {
      try {
        await this.persistSegmentIndexes(segment);
        segment.indexDirty = false;
        segment.indexFailed = false;
      } catch {
        segment.indexDirty = true;
        segment.indexFailed = true;
        this.indexPersistenceFailed = true;
        return;
      }
    }
    this.indexPersistenceFailed = this.segments.some((segment) => segment.indexFailed);
  }

  private async recover(): Promise<void> {
    this.invalidateProducerStateExpirationIndex();
    if (this.segments.length === 0) {
      throw new KafkaProtocolError('Kafka partition log failed to open');
    }
    while (this.segments.length > 1 && this.segments[this.segments.length - 1]?.size === 0) {
      const empty = this.segments.pop();
      if (empty) {
        await empty.file.close();
        await unlink(empty.path);
      }
    }
    if (this.segments.length > 1 &&
      this.segments[0]?.size === 0 && this.segments[0].baseOffset === 0n) {
      const emptyLegacy = this.segments.shift();
      if (emptyLegacy) {
        await emptyLegacy.file.close();
        await unlink(emptyLegacy.path);
        this.nextOffsetValue = this.segments[0]?.baseOffset ?? 0n;
      }
    }
    const recoveryReadBuffer = Buffer.allocUnsafe(recoveryReadBufferBytes);
    let cachedRecoverySegment: LogSegment | undefined;
    let cachedRecoveryPosition = -1;
    let cachedRecoveryBytes = 0;
    const readRecoveryAt = async (
      segment: LogSegment,
      position: number,
      byteLength: number,
    ): Promise<Buffer> => {
      if (byteLength > recoveryReadBuffer.byteLength) {
        return this.readAt(segment, position, byteLength);
      }
      const cacheEnd = cachedRecoveryPosition + cachedRecoveryBytes;
      if (cachedRecoverySegment === segment && position >= cachedRecoveryPosition &&
        position + byteLength <= cacheEnd) {
        const offset = position - cachedRecoveryPosition;
        return recoveryReadBuffer.subarray(offset, offset + byteLength);
      }
      let bytesRead = 0;
      const bytesToRead = Math.min(recoveryReadBuffer.byteLength, segment.size - position);
      while (bytesRead < bytesToRead) {
        const result = await segment.file.read(
          recoveryReadBuffer,
          bytesRead,
          bytesToRead - bytesRead,
          position + bytesRead,
        );
        if (result.bytesRead === 0) {
          throw new KafkaProtocolError(`Kafka log segment ${segment.path} ended while reading a record batch`);
        }
        bytesRead += result.bytesRead;
      }
      if (bytesRead < byteLength) {
        throw new KafkaProtocolError(`Kafka log segment ${segment.path} ended while reading a record batch`);
      }
      cachedRecoverySegment = segment;
      cachedRecoveryPosition = position;
      cachedRecoveryBytes = bytesRead;
      return recoveryReadBuffer.subarray(0, byteLength);
    };
    for (let segmentIndex = 0; segmentIndex < this.segments.length; segmentIndex += 1) {
      const segment = this.segments[segmentIndex];
      if (!segment) {
        throw new KafkaProtocolError(`Kafka log ${this.options.path} has a missing segment`);
      }
      if (segment.baseOffset !== this.nextOffsetValue) {
        if (segment.baseOffset > this.nextOffsetValue && segment.baseOffset <= this.stateSnapshotOffset) {
          this.nextOffsetValue = segment.baseOffset;
        } else {
          throw new KafkaProtocolError(`Kafka log ${this.options.path} has a discontinuous segment sequence`);
        }
      }
      let position = 0;
      let truncateAt: number | undefined;
      let firstBatchOffset: bigint | undefined;
      while (position < segment.size) {
        const remainingBytes = segment.size - position;
        if (remainingBytes < batchHeaderBytes) {
          truncateAt = position;
          break;
        }
        const header = await readRecoveryAt(segment, position, batchHeaderBytes);
        const headerView = new DataView(header.buffer, header.byteOffset, header.byteLength);
        const baseOffset = headerView.getBigInt64(0, false);
        const batchLength = headerView.getInt32(8, false);
        if (batchLength < minimumBatchLength || batchLength > this.options.maxBatchBytes - batchHeaderBytes) {
          if (segmentIndex === this.segments.length - 1) {
            truncateAt = position;
            break;
          }
          throw new KafkaProtocolError(`Kafka log segment ${segment.path} contains invalid batch length ${batchLength}`);
        }
        const batchBytesLength = batchHeaderBytes + batchLength;
        if (batchBytesLength > remainingBytes) {
          truncateAt = position;
          break;
        }
        const batchBytes = await readRecoveryAt(segment, position, batchBytesLength);
        const batchView = new DataView(batchBytes.buffer, batchBytes.byteOffset, batchBytes.byteLength);
        const lastOffsetDelta = batchView.getInt32(23, false);
        let decoded: ReturnType<typeof decodeRecordSetWithPosition>;
        let recordBatch: ReturnType<typeof decodeRecordSetWithPosition>['batches'][number] | undefined;
        try {
          decoded = decodeRecordSetWithPosition(batchBytes, {
            includeControlRecords: true,
            skipOrdinaryRecordParsing: true,
          });
          if (lastOffsetDelta < 0 || baseOffset !== this.nextOffsetValue ||
            decoded.nextOffset !== baseOffset + BigInt(lastOffsetDelta) + 1n) {
            throw new KafkaProtocolError(`Kafka log ${this.options.path} has a discontinuous offset sequence`);
          }
          recordBatch = decoded.batches[0];
          if (!recordBatch) {
            throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an empty record batch`);
          }
          if (firstBatchOffset === undefined && baseOffset !== segment.baseOffset) {
            throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid base offset`);
          }
        } catch (cause) {
          if (segmentIndex !== this.segments.length - 1 || !(cause instanceof KafkaProtocolError)) {
            throw cause;
          }
          truncateAt = position;
          break;
        }
        if (firstBatchOffset === undefined) {
          firstBatchOffset = baseOffset;
        }
        const endOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
        const storedBatch: StoredBatch = {
          baseOffset,
          endOffset,
          leaderEpoch: batchView.getInt32(12, false),
          maxTimestamp: batchView.getBigInt64(35, false),
          producerId: recordBatch.producerId,
          producerEpoch: recordBatch.producerEpoch,
          baseSequence: recordBatch.baseSequence,
          lastOffsetDelta: recordBatch.lastOffsetDelta,
          isTransactional: recordBatch.isTransactional,
          isControlBatch: recordBatch.isControlBatch,
          ...(recordBatch.controlRecordType === undefined ? {} : { controlRecordType: recordBatch.controlRecordType }),
          ...(recordBatch.coordinatorEpoch === undefined ? {} : { coordinatorEpoch: recordBatch.coordinatorEpoch }),
          segmentBaseOffset: segment.baseOffset,
          position,
          byteLength: batchBytesLength,
        };
        this.batches.push(storedBatch);
        this.indexBatch(segment, storedBatch);
        if (storedBatch.endOffset > this.stateSnapshotOffset && recordBatch.producerId >= 0n) {
          const state = advanceProducerState(
            this.producerStates.get(recordBatch.producerId),
            recordBatch.producerEpoch,
            recordBatch.baseSequence,
            recordBatch.lastOffsetDelta,
            baseOffset,
            storedBatch.maxTimestamp,
            recordBatch.coordinatorEpoch,
          );
          this.producerStates.set(recordBatch.producerId, state);
        }
        if (storedBatch.endOffset > this.stateSnapshotOffset) {
          this.recordLeaderEpoch(this.leaderEpochEndOffsets, storedBatch);
        }
        this.applyTransactionBatch(storedBatch);
        this.nextOffsetValue = endOffset;
        position += batchBytesLength;
      }
      if (segment.size > 0 && firstBatchOffset === undefined && truncateAt === undefined) {
        throw new KafkaProtocolError(`Kafka log segment ${segment.path} contains no complete record batches`);
      }
      if (truncateAt !== undefined) {
        if (segmentIndex !== this.segments.length - 1) {
          throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an incomplete non-final tail`);
        }
        await segment.file.truncate(truncateAt);
        await segment.file.sync();
        segment.size = truncateAt;
        this.recoveredDamagedTail = true;
      }
      if (segmentIndex < this.segments.length - 1 && segment.size === 0) {
        throw new KafkaProtocolError(`Kafka log ${this.options.path} contains an empty non-final segment`);
      }
    }
    this.activeSegment = this.segments[this.segments.length - 1];
    for (const segment of this.segments) {
      this.finalizeTimeIndex(segment);
    }
    await this.removeOrphanIndexFiles();
    for (const segment of this.segments) {
      await this.persistSegmentIndexes(segment);
    }
  }

  private async appendBatches(
    recordSet: Uint8Array,
    rejectTransactions = false,
    leaderEpoch?: number,
    allowSequenceLessProducerBatches = false,
    appendWindowElapsed = false,
  ): Promise<bigint> {
    if (recordSet.byteLength === 0) {
      throw new KafkaProtocolError('Kafka Produce request contains an empty record set');
    }
    const activeSegment = this.activeSegment;
    if (!activeSegment || (this.isClosed && !this.closeRequested)) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (leaderEpoch !== undefined &&
      (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 || leaderEpoch > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka leader epoch must be a non-negative INT32');
    }
    await this.expireProducerStates(Date.now());
    const prepared: Array<StoredBatch & { readonly bytes: Buffer }> = [];
    let position = 0;
    let nextOffset = this.nextOffsetValue;
    let currentSegmentBaseOffset = activeSegment.baseOffset;
    let currentSegmentSize = activeSegment.size;
    let currentSegmentCreatedAtMs = activeSegment.createdAtMs;
    let currentSegmentFirstTimestamp = activeSegment.firstBatchTimestamp;
    const plannedProducerStates = new Map<bigint, ProducerState>();
    while (position < recordSet.byteLength) {
      if (recordSet.byteLength - position < batchHeaderBytes) {
        throw new KafkaProtocolError('Kafka Produce request ends with an incomplete record batch');
      }
      const view = new DataView(
        recordSet.buffer,
        recordSet.byteOffset + position,
        recordSet.byteLength - position,
      );
      const batchLength = view.getInt32(8, false);
      if (batchLength < minimumBatchLength) {
        throw new KafkaProtocolError(`Kafka Produce record batch has invalid length ${batchLength}`);
      }
      if (batchLength > this.options.maxBatchBytes - batchHeaderBytes) {
        throw new KafkaProduceError(messageTooLarge,
          `Kafka Produce record batch size exceeds the configured limit of ${this.options.maxBatchBytes} bytes`);
      }
      const batchBytesLength = batchHeaderBytes + batchLength;
      if (batchBytesLength > recordSet.byteLength - position) {
        throw new KafkaProtocolError('Kafka Produce request contains an incomplete record batch');
      }
      const batchBytes = Buffer.from(recordSet.subarray(position, position + batchBytesLength));
      const batchView = new DataView(batchBytes.buffer, batchBytes.byteOffset, batchBytes.byteLength);
      if (leaderEpoch !== undefined) {
        batchView.setInt32(12, leaderEpoch, false);
      }
      const sourceBaseOffset = batchView.getBigInt64(0, false);
      const lastOffsetDelta = batchView.getInt32(23, false);
      const decoded = decodeRecordSetWithPosition(batchBytes, { includeControlRecords: true });
      if (lastOffsetDelta < 0 || decoded.nextOffset === null ||
        decoded.nextOffset !== sourceBaseOffset + BigInt(lastOffsetDelta) + 1n) {
        throw new KafkaProtocolError('Kafka Produce record batch has an invalid offset range');
      }
      const recordBatch = decoded.batches[0];
      if (!recordBatch || decoded.batches.length !== 1) {
        throw new KafkaProtocolError('Kafka Produce record batch metadata is missing or ambiguous');
      }
      if (recordBatch.producerId >= 0n && !recordBatch.isControlBatch &&
        recordBatch.baseSequence < 0 && !allowSequenceLessProducerBatches) {
        throw new KafkaProduceError(invalidRecord,
          'Kafka client producer batches must include a non-negative sequence number');
      }
      if (rejectTransactions && recordBatch.isTransactional) {
        throw new KafkaProduceError(
          invalidTransactionState,
          'Kafka transactions are not enabled on this broker',
        );
      }
      if (rejectTransactions && recordBatch.isControlBatch) {
        throw new KafkaProduceError(invalidRecord, 'Kafka clients cannot append control batches');
      }
      if (recordBatch.isTransactional && !recordBatch.isControlBatch) {
        const activeTransaction = this.ongoingTransactions.get(recordBatch.producerId);
        if (activeTransaction && activeTransaction.producerEpoch !== recordBatch.producerEpoch) {
          throw new KafkaProduceError(invalidTransactionState, 'Kafka producer epoch changed during an open transaction');
        }
      }
      const baseOffset = nextOffset;
      const endOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
      if (recordBatch.producerId >= 0n) {
        const wasPlannedInRequest = plannedProducerStates.has(recordBatch.producerId);
        const previousState = plannedProducerStates.get(recordBatch.producerId) ??
          this.producerStates.get(recordBatch.producerId);
        let state: ProducerState;
        try {
          state = advanceProducerState(
            previousState,
            recordBatch.producerEpoch,
            recordBatch.baseSequence,
            recordBatch.lastOffsetDelta,
            baseOffset,
            batchView.getBigInt64(35, false),
            recordBatch.coordinatorEpoch,
          );
        } catch (cause) {
          if (wasPlannedInRequest && cause instanceof KafkaProduceError &&
            cause.errorCode === duplicateSequenceNumber) {
            throw new KafkaProduceError(
              outOfOrderSequenceNumber,
              'Kafka Produce request repeats a producer sequence within the same request',
            );
          }
          throw cause;
        }
        plannedProducerStates.set(recordBatch.producerId, state);
      }
      batchView.setBigInt64(0, baseOffset, false);
      const segmentMs = this.runtimeConfig.logSegmentMs;
      const batchTimestamp = batchView.getBigInt64(35, false);
      const timeSinceSegmentStarted = currentSegmentFirstTimestamp === null
        ? BigInt(Date.now() - currentSegmentCreatedAtMs)
        : currentSegmentFirstTimestamp === undefined ? 0n : batchTimestamp - currentSegmentFirstTimestamp;
      const retentionMs = this.runtimeConfig.retentionMs;
      const retentionBytes = this.runtimeConfig.retentionBytes;
      const shouldRollForRetentionTime = retentionMs >= 0n && timeSinceSegmentStarted >= retentionMs;
      const shouldRollForZeroByteRetention = retentionBytes === 0n;
      const currentSegmentCompactionTimestamp = currentSegmentFirstTimestamp !== undefined &&
        currentSegmentFirstTimestamp !== null
        ? currentSegmentFirstTimestamp
        : BigInt(currentSegmentCreatedAtMs);
      const shouldRollForCompactionLag = this.runtimeConfig.compactionEnabled &&
        BigInt(Date.now()) - currentSegmentCompactionTimestamp >= this.runtimeConfig.maxCompactionLagMs;
      if (currentSegmentSize > 0 && (currentSegmentSize + batchBytesLength >
        this.runtimeConfig.logSegmentBytes || timeSinceSegmentStarted >= segmentMs ||
        shouldRollForRetentionTime || shouldRollForZeroByteRetention || shouldRollForCompactionLag)) {
        currentSegmentBaseOffset = baseOffset;
        currentSegmentSize = 0;
        currentSegmentCreatedAtMs = Date.now();
        currentSegmentFirstTimestamp = undefined;
      }
      if (currentSegmentSize === 0) {
        currentSegmentFirstTimestamp = batchTimestamp >= 0n ? batchTimestamp : null;
      }
      prepared.push({
        baseOffset,
        endOffset,
        leaderEpoch: batchView.getInt32(12, false),
        maxTimestamp: batchView.getBigInt64(35, false),
        producerId: recordBatch.producerId,
        producerEpoch: recordBatch.producerEpoch,
        baseSequence: recordBatch.baseSequence,
        lastOffsetDelta: recordBatch.lastOffsetDelta,
        isTransactional: recordBatch.isTransactional,
        isControlBatch: recordBatch.isControlBatch,
        ...(recordBatch.controlRecordType === undefined ? {} : { controlRecordType: recordBatch.controlRecordType }),
        ...(recordBatch.coordinatorEpoch === undefined ? {} : { coordinatorEpoch: recordBatch.coordinatorEpoch }),
        segmentBaseOffset: currentSegmentBaseOffset,
        position: currentSegmentSize,
        byteLength: batchBytesLength,
        bytes: batchBytes,
      });
      nextOffset = endOffset;
      currentSegmentSize += batchBytesLength;
      position += batchBytesLength;
    }

    const createdSegments: LogSegment[] = [];
    const initialSegmentSizes = new Map<LogSegment, number>();
    const writtenBytesBySegment = new Map<LogSegment, number>();
    const outputBySegment = new Map<bigint, Buffer[]>();
    for (const batch of prepared) {
      const output = outputBySegment.get(batch.segmentBaseOffset) ?? [];
      output.push(batch.bytes);
      outputBySegment.set(batch.segmentBaseOffset, output);
    }
    try {
      for (const baseOffset of outputBySegment.keys()) {
        if (this.segments.some((segment) => segment.baseOffset === baseOffset)) {
          continue;
        }
        const path = `${this.options.path}.segment.${baseOffset.toString().padStart(20, '0')}`;
        const file = await open(path, 'ax+');
        const segment = createLogSegment(baseOffset, path, file, 0);
        this.segments.push(segment);
        createdSegments.push(segment);
      }
      this.segments.sort((left, right) => left.baseOffset < right.baseOffset ? -1 :
        left.baseOffset > right.baseOffset ? 1 : 0);
      this.activeSegment = this.segments[this.segments.length - 1];

      for (const [baseOffset, batches] of outputBySegment) {
        const segment = this.segmentFor(baseOffset);
        initialSegmentSizes.set(segment, segment.size);
        const outputBytes = await writeBufferVectors(segment.file, batches);
        writtenBytesBySegment.set(segment, outputBytes);
      }
      await this.syncAppendFiles([...writtenBytesBySegment.keys()].map((segment) => segment.file), appendWindowElapsed);
      for (const [segment, outputBytes] of writtenBytesBySegment) {
        segment.size += outputBytes;
      }
      if (createdSegments.length > 0) {
        const directory = await open(dirname(this.options.path), 'r');
        try {
          await directory.sync();
        } finally {
          await directory.close();
        }
      }
    } catch (cause) {
      const rollbackFailures: unknown[] = [];
      for (const [segment, initialSize] of initialSegmentSizes) {
        try {
          await segment.file.truncate(initialSize);
          await segment.file.sync();
          segment.size = initialSize;
        } catch (rollbackCause) {
          rollbackFailures.push(rollbackCause);
        }
      }
      for (const segment of createdSegments.reverse()) {
        const index = this.segments.indexOf(segment);
        if (index >= 0) {
          this.segments.splice(index, 1);
        }
        try {
          await segment.file.close();
        } catch (rollbackCause) {
          rollbackFailures.push(rollbackCause);
        }
        try {
          await unlink(segment.path);
        } catch (rollbackCause) {
          if ((rollbackCause as NodeJS.ErrnoException).code !== 'ENOENT') {
            rollbackFailures.push(rollbackCause);
          }
        }
      }
      this.activeSegment = this.segments[this.segments.length - 1];
      if (rollbackFailures.length > 0) {
        this.isClosed = true;
        await this.closeSegments().catch((closeCause: unknown) => rollbackFailures.push(closeCause));
        throw new AggregateError(
          [cause, ...rollbackFailures],
          `Kafka log ${this.options.path} could not append or roll back record batches`,
          { cause },
        );
      }
      const directory = await open(dirname(this.options.path), 'r').catch(() => undefined);
      await directory?.sync().catch(() => undefined);
      await directory?.close().catch(() => undefined);
      throw cause;
    }

    const appendedBatches = prepared.map((batch) => ({
      baseOffset: batch.baseOffset,
      endOffset: batch.endOffset,
      leaderEpoch: batch.leaderEpoch,
      maxTimestamp: batch.maxTimestamp,
      producerId: batch.producerId,
      producerEpoch: batch.producerEpoch,
      baseSequence: batch.baseSequence,
      lastOffsetDelta: batch.lastOffsetDelta,
      isTransactional: batch.isTransactional,
      isControlBatch: batch.isControlBatch,
      ...(batch.controlRecordType === undefined ? {} : { controlRecordType: batch.controlRecordType }),
      ...(batch.coordinatorEpoch === undefined ? {} : { coordinatorEpoch: batch.coordinatorEpoch }),
      segmentBaseOffset: batch.segmentBaseOffset,
      position: batch.position,
      byteLength: batch.byteLength,
    }));
    this.batches.pushMany(appendedBatches);
    for (const [producerId, state] of plannedProducerStates) {
      this.producerStates.set(producerId, state);
    }
    const ongoingTransactionCount = this.ongoingTransactions.size;
    for (const batch of appendedBatches) {
      this.applyTransactionBatch(batch);
      this.recordLeaderEpoch(this.leaderEpochEndOffsets, batch);
    }
    for (const producerId of plannedProducerStates.keys()) {
      const state = this.producerStates.get(producerId);
      if (state) {
        this.noteProducerStateExpiration(producerId, state);
      }
    }
    this.nextOffsetValue = nextOffset;
    if (this.logStartOffsetValue > 0n && this.ongoingTransactions.size < ongoingTransactionCount) {
      await this.advanceStateSnapshot(this.logStartOffsetValue);
      await this.pruneSegmentsBeforeLogStart(this.logStartOffsetValue);
    }
    for (const batch of appendedBatches) {
      const segment = this.segmentFor(batch.segmentBaseOffset);
      this.indexBatch(segment, batch);
      segment.indexDirty = true;
    }
    for (const segment of this.segments) {
      if (segment !== this.activeSegment && segment.indexDirty) {
        this.finalizeTimeIndex(segment);
      }
    }
    const segmentsToPersist = this.indexPersistenceFailed
      ? this.segments.filter((segment) => segment !== this.activeSegment)
      : this.segments.filter((segment) => segment !== this.activeSegment && segment.indexDirty);
    await this.persistIndexesBestEffort(segmentsToPersist);
    if (this.options.singleReplica) {
      await this.advanceSingleReplicaHighWatermark(nextOffset);
    }
    return prepared[0]?.baseOffset ?? nextOffset;
  }

  private async appendFollowerBatches(recordSet: Uint8Array, leaderEpoch: number): Promise<bigint> {
    if (recordSet.byteLength === 0) {
      throw new KafkaProtocolError('Kafka replicated record set must not be empty');
    }
    let position = 0;
    let expectedOffset = this.nextOffsetValue;
    let appendLength = 0;
    while (position < recordSet.byteLength) {
      if (recordSet.byteLength - position < batchHeaderBytes) {
        throw new KafkaProtocolError('Kafka replicated record set ends with an incomplete record batch');
      }
      const view = new DataView(recordSet.buffer, recordSet.byteOffset + position, recordSet.byteLength - position);
      const baseOffset = view.getBigInt64(0, false);
      const batchLength = view.getInt32(8, false);
      if (batchLength < minimumBatchLength || batchLength > this.options.maxBatchBytes - batchHeaderBytes) {
        throw new KafkaProtocolError(`Kafka replicated record batch has invalid length ${batchLength}`);
      }
      const batchBytesLength = batchHeaderBytes + batchLength;
      if (batchBytesLength > recordSet.byteLength - position) {
        throw new KafkaProtocolError('Kafka replicated record set contains an incomplete record batch');
      }
      const batchBytes = recordSet.subarray(position, position + batchBytesLength);
      const batchView = new DataView(batchBytes.buffer, batchBytes.byteOffset, batchBytes.byteLength);
      const lastOffsetDelta = batchView.getInt32(23, false);
      const batchLeaderEpoch = batchView.getInt32(12, false);
      const decoded = decodeRecordSetWithPosition(batchBytes);
      if (lastOffsetDelta < 0 || decoded.nextOffset !== baseOffset + BigInt(lastOffsetDelta) + 1n ||
        baseOffset !== expectedOffset) {
        throw new KafkaProtocolError('Kafka replicated record batches do not continue the local log');
      }
      if (batchLeaderEpoch > leaderEpoch) {
        break;
      }
      expectedOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
      appendLength = position + batchBytesLength;
      position += batchBytesLength;
    }
    if (appendLength === 0) {
      return this.nextOffsetValue;
    }
    return this.appendBatches(recordSet.subarray(0, appendLength), false, undefined, true);
  }

  private planTruncation(offset: bigint): LogTruncationPlan | undefined {
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (offset > this.nextOffsetValue || offset < this.logStartOffset) {
      throw new KafkaProtocolError('Kafka log truncation offset is outside the local log range');
    }
    if (offset === this.nextOffsetValue) {
      return undefined;
    }

    let keepBatchCount = 0;
    let keepSegmentCount = 1;
    let targetSegment = this.segments[0];
    let truncatePosition = 0;
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    if (offset !== 0n && offset === firstStoredOffset) {
      keepBatchCount = 0;
      keepSegmentCount = 1;
      truncatePosition = 0;
    } else if (offset !== 0n) {
      const boundaryIndex = this.batches.findIndex((batch) => batch.endOffset === offset);
      if (boundaryIndex < 0) {
        throw new KafkaProtocolError('Kafka log truncation offset must end at a record batch boundary');
      }
      keepBatchCount = boundaryIndex + 1;
      const lastKeptBatch = this.batches.get(boundaryIndex);
      if (!lastKeptBatch) {
        throw new KafkaProtocolError('Kafka log truncation boundary is missing its record batch');
      }
      targetSegment = this.segmentFor(lastKeptBatch.segmentBaseOffset);
      keepSegmentCount = this.segments.indexOf(targetSegment) + 1;
      if (keepSegmentCount < 1) {
        throw new KafkaProtocolError('Kafka log truncation target segment is missing');
      }
      truncatePosition = lastKeptBatch.position + lastKeptBatch.byteLength;
    }
    if (!targetSegment || (offset === 0n && targetSegment.baseOffset !== 0n)) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    return {
      offset,
      targetSegment,
      keepBatchCount,
      keepSegmentCount,
      truncatePosition,
    };
  }

  private async truncateBatches(plan: LogTruncationPlan): Promise<void> {
    const { offset, targetSegment, keepBatchCount, keepSegmentCount, truncatePosition } = plan;
    try {
      await targetSegment.file.truncate(truncatePosition);
      await targetSegment.file.sync();
      for (const segment of this.segments.slice(keepSegmentCount)) {
        await segment.file.close();
        await unlink(segment.path);
        await this.deleteSegmentIndexes(segment);
      }
      const directory = await open(dirname(this.options.path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } catch (cause) {
      this.isClosed = true;
      await this.closeSegments().catch(() => undefined);
      throw new KafkaProtocolError(`Kafka log ${this.options.path} could not be truncated`, { cause });
    }
    targetSegment.size = truncatePosition;
    this.segments.splice(keepSegmentCount);
    this.activeSegment = targetSegment;
    this.batches.truncate(keepBatchCount);
    this.nextOffsetValue = offset;
    this.rebuildProducerStates();
    this.rebuildSegmentIndexes();
    await this.removeOrphanIndexFiles();
    await this.persistIndexesBestEffort(this.segments);
  }

  private rebuildProducerStates(): void {
    this.invalidateProducerStateExpirationIndex();
    this.producerStates.clear();
    for (const [producerId, state] of this.producerStateBase) {
      this.producerStates.set(producerId, state);
    }
    replaceArrayContents(this.leaderEpochEndOffsets, this.leaderEpochBaseEntries);
    this.ongoingTransactions.clear();
    for (const segment of this.segments) {
      segment.transactionIndexEntries.length = 0;
    }
    for (const batch of this.batches) {
      if (batch.endOffset > this.stateSnapshotOffset && batch.producerId >= 0n) {
        const state = advanceProducerState(
          this.producerStates.get(batch.producerId),
          batch.producerEpoch,
          batch.baseSequence,
          batch.lastOffsetDelta,
          batch.baseOffset,
          batch.maxTimestamp,
          batch.coordinatorEpoch,
        );
        this.producerStates.set(batch.producerId, state);
      }
      if (batch.endOffset > this.stateSnapshotOffset) {
        this.recordLeaderEpoch(this.leaderEpochEndOffsets, batch);
      }
      this.applyTransactionBatch(batch);
    }
    this.rebuildProducerStateExpirationIndex();
  }

  private applyTransactionBatch(batch: StoredBatch | undefined): void {
    if (!batch?.isTransactional || batch.producerId < 0n) {
      return;
    }
    const wasOngoing = this.ongoingTransactions.has(batch.producerId);
    if (batch.isControlBatch) {
      const transaction = this.ongoingTransactions.get(batch.producerId);
      if (transaction && batch.controlRecordType === 0) {
        const abortedTransaction: AbortedTransaction = {
          producerId: batch.producerId,
          firstOffset: transaction.firstOffset,
          markerOffset: batch.baseOffset,
        };
        this.segmentFor(batch.segmentBaseOffset).transactionIndexEntries.push(abortedTransaction);
      }
      if (transaction && (batch.controlRecordType === 0 || batch.controlRecordType === 1)) {
        this.ongoingTransactions.delete(batch.producerId);
      }
      if (wasOngoing !== this.ongoingTransactions.has(batch.producerId)) {
        this.invalidateProducerStateExpirationIndex();
      }
      return;
    }
    if (!this.ongoingTransactions.has(batch.producerId)) {
      this.ongoingTransactions.set(batch.producerId, {
        firstOffset: batch.baseOffset,
        producerEpoch: batch.producerEpoch,
      });
      this.invalidateProducerStateExpirationIndex();
    }
  }

  private getAbortedTransactions(offset: bigint, fetchedEndOffset: bigint): readonly {
    readonly producerId: bigint;
    readonly firstOffset: bigint;
    readonly markerOffset: bigint;
  }[] {
    const result: Array<{ readonly producerId: bigint; readonly firstOffset: bigint; readonly markerOffset: bigint }> = [];
    for (const segment of this.segments) {
      const transactions = segment.transactionIndexEntries;
      let lower = 0;
      let upper = transactions.length;
      while (lower < upper) {
        const middle = lower + Math.floor((upper - lower) / 2);
        const transaction = transactions[middle];
        if (transaction && transaction.markerOffset < offset) {
          lower = middle + 1;
        } else {
          upper = middle;
        }
      }
      for (let index = lower; index < transactions.length; index += 1) {
        const transaction = transactions[index];
        if (transaction && transaction.firstOffset < fetchedEndOffset) {
          result.push({
            producerId: transaction.producerId,
            firstOffset: transaction.firstOffset,
            markerOffset: transaction.markerOffset,
          });
        }
      }
    }
    return result;
  }

  private async searchOffsetByTimestamp(
    timestamp: bigint,
    maxOffset: bigint,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    if (timestamp < 0n) {
      throw new KafkaProtocolError('Kafka timestamp lookup requires a non-negative timestamp');
    }
    this.sealPendingAppendGroup();
    await this.appendTail;
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (maxOffset <= this.logStartOffsetValue) {
      return null;
    }
    for (const segment of this.segments) {
      if (segment.maxTimestampSoFar < timestamp) {
        continue;
      }
      let lower = 0;
      let upper = segment.timeIndexEntries.length;
      while (lower < upper) {
        const middle = lower + Math.floor((upper - lower) / 2);
        const entry = segment.timeIndexEntries[middle];
        if (entry && entry.timestamp <= timestamp) {
          lower = middle + 1;
        } else {
          upper = middle;
        }
      }
      const candidate = segment.timeIndexEntries[lower - 1];
      let batchIndex = maxOffset < this.nextOffsetValue
        ? this.firstBatchIndexAtPosition(segment.baseOffset, 0)
        : this.firstBatchIndexAtPosition(segment.baseOffset, candidate?.position ?? 0);
      while (batchIndex < this.batches.length) {
        const batch = this.batches.get(batchIndex);
        if (!batch || batch.segmentBaseOffset !== segment.baseOffset) {
          break;
        }
        batchIndex += 1;
        if (batch.baseOffset >= maxOffset) {
          break;
        }
        if (batch.endOffset <= this.logStartOffsetValue || batch.maxTimestamp < timestamp) {
          continue;
        }
        const bytes = await this.readAt(segment, batch.position, batch.byteLength);
        const record = decodeRecordSetWithPosition(bytes).records.find((entry) =>
          entry.offset >= this.logStartOffsetValue && entry.offset < maxOffset && entry.timestamp >= timestamp);
        if (record) {
          return {
            timestamp: record.timestamp,
            offset: record.offset,
            ...(batch.leaderEpoch < 0 ? {} : { leaderEpoch: batch.leaderEpoch }),
          };
        }
      }
    }
    return null;
  }

  private async searchOffsetByMaxTimestamp(
    maxOffset: bigint,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    this.sealPendingAppendGroup();
    await this.appendTail;
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (maxOffset <= this.logStartOffsetValue) {
      return null;
    }
    let maximum: { readonly timestamp: bigint; readonly offset: bigint } | null = null;
    for (const batch of this.batches) {
      if (batch.baseOffset >= maxOffset) {
        break;
      }
      if (batch.endOffset <= this.logStartOffsetValue || batch.maxTimestamp < 0n ||
        (maximum !== null && batch.maxTimestamp < maximum.timestamp)) {
        continue;
      }
      const segment = this.segmentFor(batch.segmentBaseOffset);
      const bytes = await this.readAt(segment, batch.position, batch.byteLength);
      for (const record of decodeRecordSetWithPosition(bytes).records) {
        if (record.offset < this.logStartOffsetValue || record.offset >= maxOffset || record.timestamp < 0n) {
          continue;
        }
        if (maximum === null || record.timestamp > maximum.timestamp) {
          maximum = {
            timestamp: record.timestamp,
            offset: record.offset,
            ...(batch.leaderEpoch < 0 ? {} : { leaderEpoch: batch.leaderEpoch }),
          };
        }
      }
    }
    return maximum;
  }

  private trackRead<Value>(operation: Promise<Value>): Promise<Value> {
    this.readOperations.add(operation);
    void operation.then(
      () => this.readOperations.delete(operation),
      () => this.readOperations.delete(operation),
    );
    return operation;
  }

  private segmentFor(baseOffset: bigint): LogSegment {
    let lower = 0;
    let upper = this.segments.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const segment = this.segments[middle];
      if (segment && segment.baseOffset < baseOffset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const segment = this.segments[lower];
    if (!segment || segment.baseOffset !== baseOffset) {
      throw new KafkaProtocolError(`Kafka log ${this.options.path} has no segment at offset ${baseOffset}`);
    }
    return segment;
  }

  private async readAt(segment: LogSegment, position: number, byteLength: number): Promise<Buffer> {
    const bytes = Buffer.allocUnsafe(byteLength);
    let bytesRead = 0;
    while (bytesRead < byteLength) {
      const result = await segment.file.read(bytes, bytesRead, byteLength - bytesRead, position + bytesRead);
      if (result.bytesRead === 0) {
        throw new KafkaProtocolError(`Kafka log segment ${segment.path} ended while reading a record batch`);
      }
      bytesRead += result.bytesRead;
    }
    return bytes;
  }
}

function advanceProducerState(
  previous: ProducerState | undefined,
  epoch: number,
  baseSequence: number,
  lastOffsetDelta: number,
  baseOffset: bigint,
  lastTimestamp: bigint,
  coordinatorEpoch?: number,
): ProducerState {
  if (previous) {
    if (epoch < previous.epoch) {
      throw new KafkaProduceError(
        invalidProducerEpoch,
        `Kafka producer epoch ${epoch} is older than the current epoch ${previous.epoch}`,
      );
    }
    if (baseSequence >= 0 && epoch === previous.epoch) {
      const lastSequence = (baseSequence + lastOffsetDelta) % maxProducerSequence;
      const duplicate = previous.recentBatches.find((batch) =>
        batch.firstSequence === baseSequence && batch.lastSequence === lastSequence);
      if (duplicate) {
        const recordCount = (duplicate.lastSequence - duplicate.firstSequence + maxProducerSequence) %
          maxProducerSequence + 1;
        throw new KafkaProduceError(
          duplicateSequenceNumber,
          'Kafka producer batch sequence was already appended',
          duplicate.baseOffset,
          duplicate.baseOffset + BigInt(recordCount),
        );
      }
      const expectedSequence = (previous.lastSequence + 1) % maxProducerSequence;
      if (baseSequence !== expectedSequence) {
        throw new KafkaProduceError(
          outOfOrderSequenceNumber,
          `Kafka producer sequence ${baseSequence} does not match expected sequence ${expectedSequence}`,
        );
      }
    } else if (baseSequence >= 0 && epoch > previous.epoch && baseSequence !== 0) {
      throw new KafkaProduceError(
        outOfOrderSequenceNumber,
        'Kafka producer epoch changes must begin with sequence zero',
      );
    }
  }

  let lastSequence = previous && previous.epoch === epoch ? previous.lastSequence : -1;
  const recentBatches = previous && previous.epoch === epoch
    ? [...previous.recentBatches]
    : [];
  if (baseSequence >= 0) {
    lastSequence = (baseSequence + lastOffsetDelta) % maxProducerSequence;
    recentBatches.push({ firstSequence: baseSequence, lastSequence, baseOffset });
    if (recentBatches.length > maxRecentProducerBatches) {
      recentBatches.splice(0, recentBatches.length - maxRecentProducerBatches);
    }
  }
  return {
    epoch,
    lastSequence,
    lastTimestamp,
    coordinatorEpoch: coordinatorEpoch ?? previous?.coordinatorEpoch ?? -1,
    recentBatches,
  };
}
