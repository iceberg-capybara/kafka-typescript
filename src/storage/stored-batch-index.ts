export interface StoredBatch {
  readonly baseOffset: bigint;
  readonly endOffset: bigint;
  readonly leaderEpoch: number;
  readonly maxTimestamp: bigint;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly baseSequence: number;
  readonly lastOffsetDelta: number;
  readonly isTransactional: boolean;
  readonly isControlBatch: boolean;
  readonly controlRecordType?: number;
  readonly coordinatorEpoch?: number;
  readonly segmentBaseOffset: bigint;
  readonly position: number;
  readonly byteLength: number;
}

interface StoredBatchColumns {
  readonly flags: Uint8Array;
  readonly baseOffsets: BigUint64Array;
  readonly endOffsets: BigUint64Array;
  readonly maxTimestamps: BigInt64Array;
  readonly producerIds: BigInt64Array;
  readonly segmentBaseOffsets: BigUint64Array;
  readonly positions: Uint32Array;
  readonly byteLengths: Uint32Array;
  readonly leaderEpochs: Int32Array;
  readonly baseSequences: Int32Array;
  readonly lastOffsetDeltas: Int32Array;
  readonly coordinatorEpochs: Int32Array;
  readonly producerEpochs: Int16Array;
  readonly controlRecordTypes: Int16Array;
}

const transactionalFlag = 1;
const controlBatchFlag = 2;
const controlRecordTypePresentFlag = 4;
const coordinatorEpochPresentFlag = 8;
const uint64Maximum = (1n << 64n) - 1n;
const int64Minimum = -(1n << 63n);
const int64Maximum = (1n << 63n) - 1n;
const int32Minimum = -0x8000_0000;
const int32Maximum = 0x7fff_ffff;
const int16Minimum = -0x8000;
const int16Maximum = 0x7fff;
const maximumIndexLength = 0x7fff_ffff;
const inlineBatchLimit = 16;

function createColumns(capacity: number): StoredBatchColumns {
  const byteLength = Math.ceil(capacity / 8) * 8 + capacity * 68;
  const buffer = new ArrayBuffer(byteLength);
  let position = Math.ceil(capacity / 8) * 8;
  const flags = new Uint8Array(buffer, 0, capacity);
  const baseOffsets = new BigUint64Array(buffer, position, capacity);
  position += capacity * 8;
  const endOffsets = new BigUint64Array(buffer, position, capacity);
  position += capacity * 8;
  const maxTimestamps = new BigInt64Array(buffer, position, capacity);
  position += capacity * 8;
  const producerIds = new BigInt64Array(buffer, position, capacity);
  position += capacity * 8;
  const segmentBaseOffsets = new BigUint64Array(buffer, position, capacity);
  position += capacity * 8;
  const positions = new Uint32Array(buffer, position, capacity);
  position += capacity * 4;
  const byteLengths = new Uint32Array(buffer, position, capacity);
  position += capacity * 4;
  const leaderEpochs = new Int32Array(buffer, position, capacity);
  position += capacity * 4;
  const baseSequences = new Int32Array(buffer, position, capacity);
  position += capacity * 4;
  const lastOffsetDeltas = new Int32Array(buffer, position, capacity);
  position += capacity * 4;
  const coordinatorEpochs = new Int32Array(buffer, position, capacity);
  position += capacity * 4;
  const producerEpochs = new Int16Array(buffer, position, capacity);
  position += capacity * 2;
  const controlRecordTypes = new Int16Array(buffer, position, capacity);
  return {
    flags,
    baseOffsets,
    endOffsets,
    maxTimestamps,
    producerIds,
    segmentBaseOffsets,
    positions,
    byteLengths,
    leaderEpochs,
    baseSequences,
    lastOffsetDeltas,
    coordinatorEpochs,
    producerEpochs,
    controlRecordTypes,
  };
}

function copyColumns(target: StoredBatchColumns, source: StoredBatchColumns, count: number): void {
  target.flags.set(source.flags.subarray(0, count));
  target.baseOffsets.set(source.baseOffsets.subarray(0, count));
  target.endOffsets.set(source.endOffsets.subarray(0, count));
  target.maxTimestamps.set(source.maxTimestamps.subarray(0, count));
  target.producerIds.set(source.producerIds.subarray(0, count));
  target.segmentBaseOffsets.set(source.segmentBaseOffsets.subarray(0, count));
  target.positions.set(source.positions.subarray(0, count));
  target.byteLengths.set(source.byteLengths.subarray(0, count));
  target.leaderEpochs.set(source.leaderEpochs.subarray(0, count));
  target.baseSequences.set(source.baseSequences.subarray(0, count));
  target.lastOffsetDeltas.set(source.lastOffsetDeltas.subarray(0, count));
  target.coordinatorEpochs.set(source.coordinatorEpochs.subarray(0, count));
  target.producerEpochs.set(source.producerEpochs.subarray(0, count));
  target.controlRecordTypes.set(source.controlRecordTypes.subarray(0, count));
}

function nextCapacity(current: number, required: number): number {
  if (!Number.isSafeInteger(required) || required < 0 || required > maximumIndexLength) {
    throw new RangeError('Stored batch index length is outside the supported range');
  }
  let capacity = Math.max(1, current);
  while (capacity < required) {
    capacity = Math.min(maximumIndexLength, Math.ceil(capacity + capacity / 2));
  }
  return capacity;
}

function assertUnsigned64(value: bigint): void {
  if (value < 0n || value > uint64Maximum) {
    throw new RangeError('Stored batch offset is outside the unsigned 64-bit range');
  }
}

function assertSigned64(value: bigint): void {
  if (value < int64Minimum || value > int64Maximum) {
    throw new RangeError('Stored batch value is outside the signed 64-bit range');
  }
}

function assertInt32(value: number): void {
  if (!Number.isInteger(value) || value < int32Minimum || value > int32Maximum) {
    throw new RangeError('Stored batch value is outside the signed 32-bit range');
  }
}

function assertInt16(value: number): void {
  if (!Number.isInteger(value) || value < int16Minimum || value > int16Maximum) {
    throw new RangeError('Stored batch value is outside the signed 16-bit range');
  }
}

function assertStoredBatch(batch: StoredBatch): void {
  assertUnsigned64(batch.baseOffset);
  assertUnsigned64(batch.endOffset);
  assertUnsigned64(batch.segmentBaseOffset);
  assertSigned64(batch.maxTimestamp);
  assertSigned64(batch.producerId);
  assertInt32(batch.leaderEpoch);
  assertInt16(batch.producerEpoch);
  assertInt32(batch.baseSequence);
  assertInt32(batch.lastOffsetDelta);
  if (batch.controlRecordType !== undefined) {
    assertInt16(batch.controlRecordType);
  }
  if (batch.coordinatorEpoch !== undefined) {
    assertInt32(batch.coordinatorEpoch);
  }
  if (!Number.isSafeInteger(batch.position) || batch.position < 0 || batch.position > 0xffff_ffff ||
    !Number.isSafeInteger(batch.byteLength) || batch.byteLength < 0 || batch.byteLength > 0xffff_ffff) {
    throw new RangeError('Stored batch position and length must be unsigned 32-bit integers');
  }
}

function writeBatch(columns: StoredBatchColumns, index: number, batch: StoredBatch): void {
  let flags = 0;
  if (batch.isTransactional) {
    flags |= transactionalFlag;
  }
  if (batch.isControlBatch) {
    flags |= controlBatchFlag;
  }
  if (batch.controlRecordType !== undefined) {
    flags |= controlRecordTypePresentFlag;
  }
  if (batch.coordinatorEpoch !== undefined) {
    flags |= coordinatorEpochPresentFlag;
  }
  columns.flags[index] = flags;
  columns.baseOffsets[index] = batch.baseOffset;
  columns.endOffsets[index] = batch.endOffset;
  columns.maxTimestamps[index] = batch.maxTimestamp;
  columns.producerIds[index] = batch.producerId;
  columns.segmentBaseOffsets[index] = batch.segmentBaseOffset;
  columns.positions[index] = batch.position;
  columns.byteLengths[index] = batch.byteLength;
  columns.leaderEpochs[index] = batch.leaderEpoch;
  columns.baseSequences[index] = batch.baseSequence;
  columns.lastOffsetDeltas[index] = batch.lastOffsetDelta;
  columns.coordinatorEpochs[index] = batch.coordinatorEpoch ?? 0;
  columns.producerEpochs[index] = batch.producerEpoch;
  columns.controlRecordTypes[index] = batch.controlRecordType ?? 0;
}

export class StoredBatchIndex implements Iterable<StoredBatch> {
  private columns: StoredBatchColumns | undefined;
  private inlineBatches: StoredBatch[] | undefined;
  private capacity = 0;
  private count = 0;

  get length(): number {
    return this.count;
  }

  clear(): void {
    this.columns = undefined;
    this.inlineBatches = undefined;
    this.capacity = 0;
    this.count = 0;
  }

  at(index: number): StoredBatch | undefined {
    const resolvedIndex = index < 0 ? this.count + index : index;
    return this.get(resolvedIndex);
  }

  get(index: number): StoredBatch | undefined {
    if (!Number.isInteger(index) || index < 0 || index >= this.count) {
      return undefined;
    }
    const inlineBatches = this.inlineBatches;
    if (inlineBatches) {
      return inlineBatches[index];
    }
    const columns = this.columns;
    if (!columns) {
      return undefined;
    }
    const flags = columns.flags[index] ?? 0;
    const controlRecordType = columns.controlRecordTypes[index] ?? 0;
    const coordinatorEpoch = columns.coordinatorEpochs[index] ?? 0;
    return {
      baseOffset: columns.baseOffsets[index] ?? 0n,
      endOffset: columns.endOffsets[index] ?? 0n,
      leaderEpoch: columns.leaderEpochs[index] ?? 0,
      maxTimestamp: columns.maxTimestamps[index] ?? 0n,
      producerId: columns.producerIds[index] ?? 0n,
      producerEpoch: columns.producerEpochs[index] ?? 0,
      baseSequence: columns.baseSequences[index] ?? 0,
      lastOffsetDelta: columns.lastOffsetDeltas[index] ?? 0,
      isTransactional: (flags & transactionalFlag) !== 0,
      isControlBatch: (flags & controlBatchFlag) !== 0,
      ...((flags & controlRecordTypePresentFlag) === 0 ? {} : { controlRecordType }),
      ...((flags & coordinatorEpochPresentFlag) === 0 ? {} : { coordinatorEpoch }),
      segmentBaseOffset: columns.segmentBaseOffsets[index] ?? 0n,
      position: columns.positions[index] ?? 0,
      byteLength: columns.byteLengths[index] ?? 0,
    };
  }

  push(batch: StoredBatch): number {
    if (!this.columns && !this.inlineBatches && this.count === 0) {
      this.inlineBatches = [];
    }
    const inlineBatches = this.inlineBatches;
    if (inlineBatches) {
      if (this.count < inlineBatchLimit) {
        inlineBatches.push(batch);
        this.count += 1;
        return this.count;
      }
      this.promote(this.count + 1);
    }
    this.ensureCapacity(this.count + 1);
    const columns = this.columns;
    if (!columns) {
      throw new RangeError('Stored batch index storage is unavailable');
    }
    writeBatch(columns, this.count, batch);
    this.count += 1;
    return this.count;
  }

  pushMany(batches: readonly StoredBatch[]): void {
    if (batches.length === 0) {
      return;
    }
    if (!this.columns && !this.inlineBatches && this.count === 0) {
      this.inlineBatches = [];
    }
    const nextLength = this.count + batches.length;
    const inlineBatches = this.inlineBatches;
    if (inlineBatches) {
      if (nextLength <= inlineBatchLimit) {
        for (const batch of batches) {
          inlineBatches.push(batch);
        }
        this.count = nextLength;
        return;
      }
      this.promote(nextLength);
    }
    this.ensureCapacity(nextLength);
    const columns = this.columns;
    if (!columns) {
      throw new RangeError('Stored batch index storage is unavailable');
    }
    let index = this.count;
    for (const batch of batches) {
      writeBatch(columns, index, batch);
      index += 1;
    }
    this.count = nextLength;
  }

  findIndex(predicate: (batch: StoredBatch) => boolean): number {
    for (let index = 0; index < this.count; index += 1) {
      const batch = this.get(index);
      if (batch && predicate(batch)) {
        return index;
      }
    }
    return -1;
  }

  truncate(length: number): void {
    if (!Number.isInteger(length) || length < 0 || length > this.count) {
      throw new RangeError('Stored batch index can only be truncated within its current length');
    }
    if (this.inlineBatches) {
      this.inlineBatches.length = length;
      this.count = length;
      return;
    }
    this.count = length;
    this.shrinkIfNeeded();
  }

  replaceRange(start: number, deleteCount: number, replacements: readonly StoredBatch[]): void {
    if (!Number.isInteger(start) || start < 0 || start > this.count ||
      !Number.isInteger(deleteCount) || deleteCount < 0 || deleteCount > this.count - start) {
      throw new RangeError('Stored batch index replacement range is invalid');
    }
    for (const batch of replacements) {
      if (!batch) {
        throw new RangeError('Stored batch replacement cannot contain an empty value');
      }
      assertStoredBatch(batch);
    }
    const nextLength = this.count - deleteCount + replacements.length;
    const inlineBatches = this.inlineBatches;
    if ((inlineBatches || this.count === 0) && nextLength <= inlineBatchLimit) {
      const nextBatches = inlineBatches?.slice(0, start) ?? [];
      for (const batch of replacements) {
        nextBatches.push(batch);
      }
      for (let index = start + deleteCount; index < this.count; index += 1) {
        const batch = inlineBatches?.[index];
        if (!batch) {
          throw new RangeError('Stored batch index contains an empty value');
        }
        nextBatches.push(batch);
      }
      this.inlineBatches = nextBatches;
      this.count = nextLength;
      return;
    }
    if (inlineBatches) {
      this.promote(nextLength);
    }
    this.ensureCapacity(nextLength);
    const source = start + deleteCount;
    const destination = start + replacements.length;
    const oldLength = this.count;
    const columns = this.columns;
    if (!columns) {
      throw new RangeError('Stored batch index storage is unavailable');
    }
    columns.flags.copyWithin(destination, source, oldLength);
    columns.baseOffsets.copyWithin(destination, source, oldLength);
    columns.endOffsets.copyWithin(destination, source, oldLength);
    columns.maxTimestamps.copyWithin(destination, source, oldLength);
    columns.producerIds.copyWithin(destination, source, oldLength);
    columns.segmentBaseOffsets.copyWithin(destination, source, oldLength);
    columns.positions.copyWithin(destination, source, oldLength);
    columns.byteLengths.copyWithin(destination, source, oldLength);
    columns.leaderEpochs.copyWithin(destination, source, oldLength);
    columns.baseSequences.copyWithin(destination, source, oldLength);
    columns.lastOffsetDeltas.copyWithin(destination, source, oldLength);
    columns.coordinatorEpochs.copyWithin(destination, source, oldLength);
    columns.producerEpochs.copyWithin(destination, source, oldLength);
    columns.controlRecordTypes.copyWithin(destination, source, oldLength);
    for (let index = 0; index < replacements.length; index += 1) {
      const batch = replacements[index];
      if (batch) {
        writeBatch(columns, start + index, batch);
      }
    }
    this.count = nextLength;
    this.shrinkIfNeeded();
  }

  removePrefix(length: number): void {
    if (!Number.isInteger(length) || length < 0 || length > this.count) {
      throw new RangeError('Stored batch prefix removal is outside the current length');
    }
    if (length === 0) {
      return;
    }
    const inlineBatches = this.inlineBatches;
    if (inlineBatches) {
      const remaining = inlineBatches.slice(length);
      this.inlineBatches = remaining;
      this.count = remaining.length;
      return;
    }
    if (length < this.count) {
      const columns = this.columns;
      if (!columns) {
        throw new RangeError('Stored batch index storage is unavailable');
      }
      columns.flags.copyWithin(0, length, this.count);
      columns.baseOffsets.copyWithin(0, length, this.count);
      columns.endOffsets.copyWithin(0, length, this.count);
      columns.maxTimestamps.copyWithin(0, length, this.count);
      columns.producerIds.copyWithin(0, length, this.count);
      columns.segmentBaseOffsets.copyWithin(0, length, this.count);
      columns.positions.copyWithin(0, length, this.count);
      columns.byteLengths.copyWithin(0, length, this.count);
      columns.leaderEpochs.copyWithin(0, length, this.count);
      columns.baseSequences.copyWithin(0, length, this.count);
      columns.lastOffsetDeltas.copyWithin(0, length, this.count);
      columns.coordinatorEpochs.copyWithin(0, length, this.count);
      columns.producerEpochs.copyWithin(0, length, this.count);
      columns.controlRecordTypes.copyWithin(0, length, this.count);
    }
    this.count -= length;
    this.shrinkIfNeeded();
  }

  *[Symbol.iterator](): Iterator<StoredBatch> {
    for (let index = 0; index < this.count; index += 1) {
      const batch = this.get(index);
      if (batch) {
        yield batch;
      }
    }
  }

  private ensureCapacity(required: number): void {
    if (required <= this.capacity) {
      return;
    }
    if (!this.columns) {
      this.promote(required);
      return;
    }
    const next = nextCapacity(this.capacity, required);
    const previous = this.columns;
    const columns = createColumns(next);
    copyColumns(columns, previous, this.count);
    this.columns = columns;
    this.capacity = next;
  }

  private promote(required: number): void {
    const inlineBatches = this.inlineBatches ?? [];
    const capacity = nextCapacity(0, Math.max(required, inlineBatches.length));
    const columns = createColumns(capacity);
    for (let index = 0; index < inlineBatches.length; index += 1) {
      const batch = inlineBatches[index];
      if (!batch) {
        throw new RangeError('Stored batch index contains an empty value');
      }
      writeBatch(columns, index, batch);
    }
    this.columns = columns;
    this.capacity = capacity;
    this.inlineBatches = undefined;
  }

  private shrinkIfNeeded(): void {
    if (this.count === 0) {
      this.columns = undefined;
      this.inlineBatches = undefined;
      this.capacity = 0;
      return;
    }
    if (this.count <= inlineBatchLimit) {
      const inlineBatches: StoredBatch[] = [];
      for (let index = 0; index < this.count; index += 1) {
        const batch = this.get(index);
        if (!batch) {
          throw new RangeError('Stored batch index contains an empty value');
        }
        inlineBatches.push(batch);
      }
      this.columns = undefined;
      this.inlineBatches = inlineBatches;
      this.capacity = 0;
      return;
    }
    if (this.capacity > 16 && this.count * 4 <= this.capacity) {
      const next = nextCapacity(0, this.count);
      if (next < this.capacity) {
        const previous = this.columns;
        if (!previous) {
          return;
        }
        const columns = createColumns(next);
        copyColumns(columns, previous, this.count);
        this.columns = columns;
        this.capacity = next;
      }
    }
  }
}
