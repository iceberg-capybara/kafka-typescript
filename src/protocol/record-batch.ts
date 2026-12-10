import { gzipSync, gunzipSync, zstdCompressSync, zstdDecompressSync } from 'node:zlib';
import { KafkaCorruptMessageError, KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { crc32c } from './crc32c.js';
import { decodeKafkaLz4, encodeKafkaLz4 } from './lz4.js';
import { decodeKafkaSnappy, encodeKafkaSnappy } from './snappy.js';

export interface KafkaConsumedHeader {
  readonly key: string;
  readonly value: Uint8Array | null;
}

export interface KafkaDecodedRecord {
  readonly offset: bigint;
  readonly timestamp: bigint;
  readonly producerId: bigint;
  readonly isTransactional: boolean;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly KafkaConsumedHeader[];
  readonly isControlBatch: boolean;
}

export interface KafkaDecodedRecordSet {
  readonly records: readonly KafkaDecodedRecord[];
  readonly batches: readonly KafkaDecodedRecordBatch[];
  readonly nextOffset: bigint | null;
}

export interface KafkaDecodedRecordBatch {
  readonly baseOffset: bigint;
  readonly leaderEpoch: number;
  readonly lastOffsetDelta: number;
  readonly maxTimestamp: bigint;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly baseSequence: number;
  readonly recordCount: number;
  readonly checksum: number;
  readonly isTransactional: boolean;
  readonly isControlBatch: boolean;
  readonly deleteHorizonMs: bigint | null;
  readonly controlRecordType?: number;
  readonly coordinatorEpoch?: number;
}

const maximumRecordsPerBatch = 1_000_000;
const maximumDecompressedBytes = 100 * 1024 * 1024;
const textDecoder = new TextDecoder('utf-8', { fatal: true });

function readVarBytes(decoder: KafkaDecoder, label: string, borrow = false): Uint8Array | null {
  const length = decoder.readVarInt();
  if (length === -1) {
    return null;
  }
  if (length < 0) {
    throw new KafkaProtocolError(`${label} has an invalid negative length`);
  }
  return borrow ? decoder.readRawBytesView(length) : decoder.readRawBytes(length);
}

function writeVarBytes(encoder: KafkaEncoder, bytes: Uint8Array | null): void {
  if (bytes === null) {
    encoder.writeVarInt(-1);
    return;
  }
  encoder.writeVarInt(bytes.byteLength).writeRawBytes(bytes);
}

function rebaseRecordTimestampDelta(
  bytes: Uint8Array,
  originalBaseTimestamp: bigint,
  newBaseTimestamp: bigint,
): Uint8Array {
  const decoder = new KafkaDecoder(bytes);
  const attributes = decoder.readInt8();
  const timestampDelta = decoder.readVarLong();
  const offsetDelta = decoder.readVarInt();
  const key = readVarBytes(decoder, 'Kafka record key', true);
  const value = readVarBytes(decoder, 'Kafka record value', true);
  const headerCount = decoder.readVarInt();
  if (offsetDelta < 0 || headerCount < 0 || headerCount > maximumRecordsPerBatch) {
    throw new KafkaProtocolError('Kafka record batch compaction found invalid record metadata');
  }
  const headers: Array<{ readonly key: Uint8Array; readonly value: Uint8Array | null }> = [];
  for (let index = 0; index < headerCount; index += 1) {
    const keyLength = decoder.readVarInt();
    if (keyLength < 0) {
      throw new KafkaProtocolError('Kafka record batch compaction found an invalid header key length');
    }
    headers.push({
      key: decoder.readRawBytesView(keyLength),
      value: readVarBytes(decoder, 'Kafka record header value', true),
    });
  }
  decoder.expectEnd('Kafka record batch compaction timestamp rewrite');

  const rewritten = new KafkaEncoder()
    .writeInt8(attributes)
    .writeVarLong(originalBaseTimestamp + timestampDelta - newBaseTimestamp)
    .writeVarInt(offsetDelta);
  writeVarBytes(rewritten, key);
  writeVarBytes(rewritten, value);
  rewritten.writeVarInt(headers.length);
  for (const header of headers) {
    rewritten.writeVarInt(header.key.byteLength).writeRawBytes(header.key);
    writeVarBytes(rewritten, header.value);
  }
  return rewritten.toUint8Array();
}

function decodeRecord(
  bytes: Uint8Array,
  baseOffset: bigint,
  baseTimestamp: bigint,
  maxTimestamp: bigint,
  logAppendTime: boolean,
  isControlBatch: boolean,
  producerId: bigint,
  isTransactional: boolean,
  borrowRecordPayloads: boolean,
): KafkaDecodedRecord {
  const decoder = new KafkaDecoder(bytes);
  const attributes = decoder.readInt8();
  if (attributes !== 0) {
    throw new KafkaProtocolError(`Kafka record has unsupported attributes ${attributes}`);
  }
  const timestampDelta = decoder.readVarLong();
  const offsetDelta = decoder.readVarInt();
  if (offsetDelta < 0) {
    throw new KafkaProtocolError('Kafka record has a negative offset delta');
  }
  const key = readVarBytes(decoder, 'Kafka record key', borrowRecordPayloads);
  const value = readVarBytes(decoder, 'Kafka record value', borrowRecordPayloads);
  const headerCount = decoder.readVarInt();
  if (headerCount < 0 || headerCount > maximumRecordsPerBatch) {
    throw new KafkaProtocolError('Kafka record has an invalid header count');
  }
  const headers: KafkaConsumedHeader[] = [];
  for (let index = 0; index < headerCount; index += 1) {
    const keyLength = decoder.readVarInt();
    if (keyLength < 0) {
      throw new KafkaProtocolError('Kafka record header key has an invalid length');
    }
    const headerKey = textDecoder.decode(decoder.readRawBytesView(keyLength));
    const headerValue = readVarBytes(decoder, 'Kafka record header value', borrowRecordPayloads);
    headers.push({ key: headerKey, value: headerValue });
  }
  decoder.expectEnd('Kafka record');
  return {
    offset: baseOffset + BigInt(offsetDelta),
    timestamp: logAppendTime ? maxTimestamp : baseTimestamp + timestampDelta,
    producerId,
    isTransactional,
    key,
    value,
    headers,
    isControlBatch,
  };
}

function decompressRecords(compressionType: number, bytes: Uint8Array): Uint8Array {
  if (compressionType === 0) {
    return bytes;
  }
  if (compressionType === 1) {
    try {
      return gunzipSync(bytes, { maxOutputLength: maximumDecompressedBytes });
    } catch (cause) {
      throw new KafkaProtocolError(
        'Kafka record batch has invalid gzip data or exceeds the decompressed size limit',
        { cause },
      );
    }
  }
  if (compressionType === 2) {
    return decodeKafkaSnappy(bytes, maximumDecompressedBytes);
  }
  if (compressionType === 3) {
    return decodeKafkaLz4(bytes, maximumDecompressedBytes);
  }
  if (compressionType === 4) {
    try {
      return zstdDecompressSync(bytes, { maxOutputLength: maximumDecompressedBytes });
    } catch (cause) {
      throw new KafkaProtocolError(
        'Kafka record batch has invalid Zstandard data or exceeds the decompressed size limit',
        { cause },
      );
    }
  }
  throw new KafkaProtocolError(
    `Kafka record batch uses unsupported compression codec ${compressionType}`,
  );
}

export function compressRecords(compressionType: number, bytes: Uint8Array): Uint8Array {
  try {
    if (compressionType === 0) {
      return bytes;
    }
    if (compressionType === 1) {
      return gzipSync(bytes);
    }
    if (compressionType === 2) {
      return encodeKafkaSnappy(bytes);
    }
    if (compressionType === 3) {
      return encodeKafkaLz4(bytes);
    }
    if (compressionType === 4) {
      return zstdCompressSync(bytes);
    }
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka record batch could not be re-encoded with compression codec ${compressionType}`, {
      cause,
    });
  }
  throw new KafkaProtocolError(`Kafka record batch uses unsupported compression codec ${compressionType}`);
}

export function decodeRecordSetWithPosition(
  bytes: Uint8Array,
  options: {
    readonly includeControlRecords?: boolean;
    readonly allowIncompleteLastBatch?: boolean;
    readonly skipOrdinaryRecordParsing?: boolean;
    /** @internal Payload arrays alias the input and must not outlive its validation call. */
    readonly borrowRecordPayloads?: boolean;
  } = {},
): KafkaDecodedRecordSet {
  const decoder = new KafkaDecoder(bytes);
  const records: KafkaDecodedRecord[] = [];
  const batches: KafkaDecodedRecordBatch[] = [];
  let nextOffset: bigint | null = null;
  while (decoder.remaining > 0) {
    if (decoder.remaining < 12) {
      if (options.allowIncompleteLastBatch === true) {
        break;
      }
      throw new KafkaProtocolError('Kafka record set ends with an incomplete batch header');
    }
    const baseOffset = decoder.readInt64();
    const batchLength = decoder.readInt32();
    if (batchLength < 49) {
      throw new KafkaProtocolError(`Kafka record batch has invalid length ${batchLength}`);
    }
    if (batchLength > decoder.remaining) {
      if (options.allowIncompleteLastBatch === true) {
        break;
      }
      throw new KafkaProtocolError(`Kafka record batch has invalid length ${batchLength}`);
    }
    const batchBytes = decoder.readRawBytesView(batchLength);
    const batch = new KafkaDecoder(batchBytes);
    const leaderEpoch = batch.readInt32();
    const magic = batch.readInt8();
    const checksum = batch.readUInt32();
    if (magic !== 2) {
      throw new KafkaProtocolError(`Kafka record batch has unsupported magic ${magic}`);
    }
    if (crc32c(batchBytes.subarray(9)) !== checksum) {
      throw new KafkaCorruptMessageError('Kafka record batch failed CRC-32C validation');
    }
    const attributes = batch.readInt16();
    const lastOffsetDelta = batch.readInt32();
    const baseTimestamp = batch.readInt64();
    const maxTimestamp = batch.readInt64();
    const producerId = batch.readInt64();
    const producerEpoch = batch.readInt16();
    const baseSequence = batch.readInt32();
    const recordCount = batch.readInt32();
    const isTransactional = (attributes & 0x10) !== 0;
    const isControlBatch = (attributes & 0x20) !== 0;
    if (leaderEpoch < -1 || recordCount < 0 || recordCount > maximumRecordsPerBatch || lastOffsetDelta < 0 ||
      producerId < -1n ||
      (producerId === -1n && (producerEpoch !== -1 || baseSequence !== -1)) ||
      (producerId >= 0n && (producerEpoch < 0 || baseSequence < -1 ||
        (isControlBatch && baseSequence !== -1)))) {
      throw new KafkaProtocolError('Kafka record batch has invalid producer metadata or offset fields');
    }
    const decodedBatch: KafkaDecodedRecordBatch = {
      baseOffset,
      leaderEpoch,
      lastOffsetDelta,
      maxTimestamp,
      producerId,
      producerEpoch,
      baseSequence,
      recordCount,
      checksum,
      isTransactional,
      isControlBatch,
      deleteHorizonMs: (attributes & 0x40) !== 0 ? baseTimestamp : null,
    };
    const batchNextOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
    if (nextOffset === null || batchNextOffset > nextOffset) {
      nextOffset = batchNextOffset;
    }
    const compressionType = attributes & 0x07;
    if (options.skipOrdinaryRecordParsing === true && !isControlBatch) {
      if (compressionType > 4) {
        throw new KafkaProtocolError(
          `Kafka record batch uses unsupported compression codec ${compressionType}`,
        );
      }
      batches.push(decodedBatch);
      continue;
    }
    const recordPayloadStart = batchBytes.byteLength - batch.remaining;
    const recordPayload = batchBytes.subarray(recordPayloadStart);
    const recordBytes = decompressRecords(compressionType, recordPayload);
    const recordDecoder = new KafkaDecoder(recordBytes);
    const logAppendTime = (attributes & 0x08) !== 0;
    let controlRecordType: number | undefined;
    let coordinatorEpoch: number | undefined;
    for (let index = 0; index < recordCount; index += 1) {
      const recordLength = recordDecoder.readVarInt();
      if (recordLength < 0) {
        throw new KafkaProtocolError('Kafka record has a negative length');
      }
      const record = decodeRecord(
        recordDecoder.readRawBytesView(recordLength),
        baseOffset,
        baseTimestamp,
        maxTimestamp,
        logAppendTime,
        isControlBatch,
        producerId,
        isTransactional,
        options.borrowRecordPayloads === true,
      );
      if (record.offset > baseOffset + BigInt(lastOffsetDelta)) {
        throw new KafkaProtocolError('Kafka record offset exceeds its record batch range');
      }
      if (isControlBatch && index === 0 && record.key && record.key.byteLength >= 4) {
        const keyView = new DataView(record.key.buffer, record.key.byteOffset, record.key.byteLength);
        if (keyView.getInt16(0, false) === 0) {
          controlRecordType = keyView.getInt16(2, false);
          if ((controlRecordType === 0 || controlRecordType === 1) && record.value &&
            record.value.byteLength >= 6) {
            const valueView = new DataView(record.value.buffer, record.value.byteOffset, record.value.byteLength);
            const valueVersion = valueView.getInt16(0, false);
            const markerCoordinatorEpoch = valueView.getInt32(2, false);
            if ((valueVersion === 0 || valueVersion === 1) && markerCoordinatorEpoch >= 0) {
              coordinatorEpoch = markerCoordinatorEpoch;
            }
          }
        }
      }
      if (!isControlBatch || options.includeControlRecords === true) {
        records.push(record);
      }
    }
    recordDecoder.expectEnd('Kafka record batch records');
    batches.push({
      ...decodedBatch,
      ...(controlRecordType === undefined ? {} : { controlRecordType }),
      ...(coordinatorEpoch === undefined ? {} : { coordinatorEpoch }),
    });
  }
  return { records, batches, nextOffset };
}

export function decodeRecordSet(bytes: Uint8Array): readonly KafkaDecodedRecord[] {
  return decodeRecordSetWithPosition(bytes).records;
}

export function filterRecordBatchFromOffset(
  bytes: Uint8Array,
  minimumOffset: bigint,
): Uint8Array | null {
  return filterRecordBatchRange(bytes, minimumOffset);
}

export function filterRecordBatchRange(
  bytes: Uint8Array,
  minimumOffset: bigint,
  maximumOffset?: bigint,
): Uint8Array | null {
  const decoded = decodeRecordSetWithPosition(bytes, {
    includeControlRecords: true,
    borrowRecordPayloads: true,
  });
  if (decoded.batches.length !== 1) {
    throw new KafkaProtocolError('Kafka record batch filtering requires exactly one batch');
  }
  const batchInput = new KafkaDecoder(bytes);
  const baseOffset = batchInput.readInt64();
  const batchLength = batchInput.readInt32();
  if (batchLength !== batchInput.remaining) {
    throw new KafkaProtocolError('Kafka record batch filtering received an incomplete batch');
  }
  const partitionLeaderEpoch = batchInput.readInt32();
  const magic = batchInput.readInt8();
  const checksum = batchInput.readUInt32();
  const attributes = batchInput.readInt16();
  const lastOffsetDelta = batchInput.readInt32();
  const baseTimestamp = batchInput.readInt64();
  const maxTimestamp = batchInput.readInt64();
  const producerId = batchInput.readInt64();
  const producerEpoch = batchInput.readInt16();
  const baseSequence = batchInput.readInt32();
  const recordCount = batchInput.readInt32();
  if (magic !== 2 || crc32c(bytes.subarray(21)) !== checksum || recordCount < 0 ||
    lastOffsetDelta < 0) {
    throw new KafkaProtocolError('Kafka record batch filtering received invalid batch metadata');
  }
  const recordBytes = decompressRecords(attributes & 0x07, batchInput.readRawBytesView(batchInput.remaining));
  const recordInput = new KafkaDecoder(recordBytes);
  const retainedRecords: Uint8Array[] = [];
  let filtered = false;
  let rewrittenLastOffsetDelta = lastOffsetDelta;
  if (maximumOffset !== undefined && maximumOffset < baseOffset + BigInt(lastOffsetDelta)) {
    if (maximumOffset < baseOffset) {
      return null;
    }
    rewrittenLastOffsetDelta = Number(maximumOffset - baseOffset);
    filtered = true;
  }
  for (let index = 0; index < recordCount; index += 1) {
    const recordLength = recordInput.readVarInt();
    if (recordLength < 0) {
      throw new KafkaProtocolError('Kafka record batch filtering found a negative record length');
    }
    const record = recordInput.readRawBytesView(recordLength);
    const recordInputView = new KafkaDecoder(record);
    recordInputView.readInt8();
    recordInputView.readVarLong();
    const offsetDelta = recordInputView.readVarInt();
    if (offsetDelta < 0) {
      throw new KafkaProtocolError('Kafka record batch filtering found a negative offset delta');
    }
    const offset = baseOffset + BigInt(offsetDelta);
    if (offset >= minimumOffset && (maximumOffset === undefined || offset <= maximumOffset)) {
      retainedRecords.push(record);
    } else {
      filtered = true;
    }
  }
  recordInput.expectEnd('Kafka record batch filtering');
  if (!filtered) {
    return bytes;
  }
  if (retainedRecords.length === 0) {
    return null;
  }
  const encodedRecords = new KafkaEncoder();
  for (const record of retainedRecords) {
    encodedRecords.writeVarInt(record.byteLength).writeRawBytes(record);
  }
  const attributesAndRecords = new KafkaEncoder(maximumDecompressedBytes + 2 * 1024 * 1024)
    .writeInt16(attributes)
    .writeInt32(rewrittenLastOffsetDelta)
    .writeInt64(baseTimestamp)
    .writeInt64(maxTimestamp)
    .writeInt64(producerId)
    .writeInt16(producerEpoch)
    .writeInt32(baseSequence)
    .writeInt32(retainedRecords.length)
    .writeRawBytes(compressRecords(attributes & 0x07, encodedRecords.toUint8Array()))
    .toUint8Array();
  const rewrittenBatchLength = 9 + attributesAndRecords.byteLength;
  return new KafkaEncoder(maximumDecompressedBytes + 2 * 1024 * 1024)
    .writeInt64(baseOffset)
    .writeInt32(rewrittenBatchLength)
    .writeInt32(partitionLeaderEpoch)
    .writeInt8(magic)
    .writeUInt32(crc32c(attributesAndRecords))
    .writeRawBytes(attributesAndRecords)
    .toUint8Array();
}

export function filterRecordBatchByRemovedOffsets(
  bytes: Uint8Array,
  removedOffsets: ReadonlySet<bigint>,
  options: { readonly deleteHorizonMs?: bigint } = {},
): Uint8Array {
  if (removedOffsets.size === 0 && options.deleteHorizonMs === undefined) {
    return bytes;
  }
  const decoded = decodeRecordSetWithPosition(bytes, {
    includeControlRecords: true,
    borrowRecordPayloads: true,
  });
  if (decoded.batches.length !== 1) {
    throw new KafkaProtocolError('Kafka record batch compaction requires exactly one batch');
  }
  const decodedBatch = decoded.batches[0];
  if (!decodedBatch || decodedBatch.isControlBatch) {
    return bytes;
  }

  const batchInput = new KafkaDecoder(bytes);
  const baseOffset = batchInput.readInt64();
  const batchLength = batchInput.readInt32();
  if (batchLength !== batchInput.remaining) {
    throw new KafkaProtocolError('Kafka record batch compaction received an incomplete batch');
  }
  const partitionLeaderEpoch = batchInput.readInt32();
  const magic = batchInput.readInt8();
  const checksum = batchInput.readUInt32();
  const attributes = batchInput.readInt16();
  const lastOffsetDelta = batchInput.readInt32();
  const baseTimestamp = batchInput.readInt64();
  const maxTimestamp = batchInput.readInt64();
  const producerId = batchInput.readInt64();
  const producerEpoch = batchInput.readInt16();
  const baseSequence = batchInput.readInt32();
  const recordCount = batchInput.readInt32();
  if (magic !== 2 || crc32c(bytes.subarray(21)) !== checksum || recordCount < 0 ||
    lastOffsetDelta < 0) {
    throw new KafkaProtocolError('Kafka record batch compaction received invalid batch metadata');
  }

  const recordBytes = decompressRecords(attributes & 0x07, batchInput.readRawBytesView(batchInput.remaining));
  const recordInput = new KafkaDecoder(recordBytes);
  const decodedRecordsByOffset = new Map(decoded.records.map((record) => [record.offset, record]));
  const retainedRecords: Array<{ readonly bytes: Uint8Array; readonly record: KafkaDecodedRecord }> = [];
  for (let index = 0; index < recordCount; index += 1) {
    const recordLength = recordInput.readVarInt();
    if (recordLength < 0) {
      throw new KafkaProtocolError('Kafka record batch compaction found a negative record length');
    }
    const record = recordInput.readRawBytesView(recordLength);
    const recordInputView = new KafkaDecoder(record);
    recordInputView.readInt8();
    recordInputView.readVarLong();
    const offsetDelta = recordInputView.readVarInt();
    if (offsetDelta < 0) {
      throw new KafkaProtocolError('Kafka record batch compaction found a negative offset delta');
    }
    const offset = baseOffset + BigInt(offsetDelta);
    if (!removedOffsets.has(offset)) {
      const decodedRecord = decodedRecordsByOffset.get(offset);
      if (!decodedRecord) {
        throw new KafkaProtocolError('Kafka record batch compaction could not match a decoded record');
      }
      retainedRecords.push({ bytes: record, record: decodedRecord });
    }
  }
  recordInput.expectEnd('Kafka record batch compaction');
  const hasRetainedTombstone = retainedRecords.some(({ record }) =>
    record.key !== null && record.value === null);
  const applyDeleteHorizon = decodedBatch.deleteHorizonMs === null &&
    options.deleteHorizonMs !== undefined && hasRetainedTombstone;
  if (applyDeleteHorizon && (options.deleteHorizonMs! < 0n || options.deleteHorizonMs! > 0x7fff_ffff_ffff_ffffn)) {
    throw new KafkaProtocolError('Kafka record batch compaction delete horizon is outside the supported range');
  }
  if (retainedRecords.length === recordCount && !applyDeleteHorizon) {
    return bytes;
  }

  const usesLogAppendTime = (attributes & 0x08) !== 0;
  const rewrittenBaseTimestamp = applyDeleteHorizon
    ? options.deleteHorizonMs!
    : decodedBatch.deleteHorizonMs !== null
      ? baseTimestamp
      : retainedRecords.length > 0
        ? retainedRecords[0]!.record.timestamp
        : baseTimestamp;
  let rewrittenMaxTimestamp = maxTimestamp;
  if (!usesLogAppendTime && retainedRecords.length > 0) {
    rewrittenMaxTimestamp = retainedRecords.reduce(
      (maximum, { record }) => record.timestamp > maximum ? record.timestamp : maximum,
      retainedRecords[0]!.record.timestamp,
    );
  }

  const encodedRecords = new KafkaEncoder();
  for (const { bytes: record } of retainedRecords) {
    const rewrittenRecord = !usesLogAppendTime && rewrittenBaseTimestamp !== baseTimestamp
      ? rebaseRecordTimestampDelta(record, baseTimestamp, rewrittenBaseTimestamp)
      : record;
    encodedRecords.writeVarInt(rewrittenRecord.byteLength).writeRawBytes(rewrittenRecord);
  }
  const rewrittenAttributes = applyDeleteHorizon ? attributes | 0x40 : attributes;
  const attributesAndRecords = new KafkaEncoder(maximumDecompressedBytes + 2 * 1024 * 1024)
    .writeInt16(rewrittenAttributes)
    .writeInt32(lastOffsetDelta)
    .writeInt64(rewrittenBaseTimestamp)
    .writeInt64(rewrittenMaxTimestamp)
    .writeInt64(producerId)
    .writeInt16(producerEpoch)
    .writeInt32(baseSequence)
    .writeInt32(retainedRecords.length)
    .writeRawBytes(compressRecords(attributes & 0x07, encodedRecords.toUint8Array()))
    .toUint8Array();
  const rewrittenBatchLength = 9 + attributesAndRecords.byteLength;
  return new KafkaEncoder(maximumDecompressedBytes + 2 * 1024 * 1024)
    .writeInt64(baseOffset)
    .writeInt32(rewrittenBatchLength)
    .writeInt32(partitionLeaderEpoch)
    .writeInt8(magic)
    .writeUInt32(crc32c(attributesAndRecords))
    .writeRawBytes(attributesAndRecords)
    .toUint8Array();
}
