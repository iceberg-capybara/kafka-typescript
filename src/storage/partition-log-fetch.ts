import { type FetchBatchSelection, type KafkaFetchedBatches, KafkaProtocolError, type OversizedFetchSelection, type SelectedFetchBatch, type StoredBatch, decodeRecordSetWithPosition, filterRecordBatchFromOffset } from './partition-log-internal.js';
import { PartitionLogRecovery } from './partition-log-recovery.js';

export class PartitionLogFetch extends PartitionLogRecovery {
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

  /** @internal */
  protected async fetchBatches(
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
    const lastStableOffset = this.lastStableOffset;
    const visibleOffset = isolationLevel === 1 && lastStableOffset < maxOffset ? lastStableOffset : maxOffset;
    const firstVisibleOffset = offset < this.logStartOffsetValue ? this.logStartOffsetValue : offset;
    const selection = await this.selectVisibleBatches(
      firstVisibleOffset,
      visibleOffset,
      maxBytes,
      allowOversizedFirstBatch,
      maxFirstBatchBytes,
      lastStableOffset,
      isolationLevel,
    );
    if ('oversized' in selection) {
      return selection.oversized;
    }
    await this.readSelectedBatchBytes(selection.batches);
    const fetchedEndOffset = selection.batches[selection.batches.length - 1]?.batch.endOffset ?? firstVisibleOffset;
    return {
      records: selection.batches.length === 0
        ? null
        : Buffer.concat(selection.batches.map(({ bytes }) => {
          if (bytes === undefined) {
            throw new KafkaProtocolError('Kafka fetch selected a record batch without reading its bytes');
          }
          return bytes;
        }), selection.size),
      highWatermark: this.highWatermarkValue,
      lastStableOffset,
      logStartOffset: this.logStartOffset,
      abortedTransactions: isolationLevel === 1
        ? this.getAbortedTransactions(offset, fetchedEndOffset)
        : null,
    };
  }

  /** @internal */
  protected async selectVisibleBatches(
    firstVisibleOffset: bigint,
    visibleOffset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    maxFirstBatchBytes: number,
    lastStableOffset: bigint,
    isolationLevel: 0 | 1,
  ): Promise<FetchBatchSelection | OversizedFetchSelection> {
    const selection: FetchBatchSelection = { batches: [], size: 0 };
    const firstBatchIndex = this.firstBatchIndexEndingAfter(firstVisibleOffset);
    for (let batchIndex = firstBatchIndex; batchIndex < this.batches.length; batchIndex += 1) {
      const batch = this.batches.get(batchIndex);
      if (!batch) {
        continue;
      }
      const decision = await this.selectFetchBatch(
        batch,
        firstVisibleOffset,
        visibleOffset,
        maxBytes,
        allowOversizedFirstBatch,
        maxFirstBatchBytes,
        selection,
      );
      if (decision === 'oversized') {
        return { oversized: this.oversizedBatchResult(isolationLevel, lastStableOffset) };
      }
      if (decision === 'done') {
        break;
      }
      if (selection.size >= maxBytes) {
        break;
      }
    }
    return selection;
  }

  /** @internal */
  protected async selectFetchBatch(
    batch: StoredBatch,
    firstVisibleOffset: bigint,
    visibleOffset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    maxFirstBatchBytes: number,
    selection: FetchBatchSelection,
  ): Promise<'continue' | 'done' | 'oversized'> {
    if (batch.endOffset <= firstVisibleOffset) {
      return 'continue';
    }
    if (batch.baseOffset >= visibleOffset || batch.endOffset > visibleOffset) {
      return 'done';
    }
    const partialBatch = batch.baseOffset < firstVisibleOffset;
    if (batch.byteLength > maxFirstBatchBytes && (selection.batches.length === 0 || partialBatch)) {
      return 'oversized';
    }
    if (!partialBatch && selection.size + batch.byteLength > maxBytes &&
      (selection.batches.length > 0 || !allowOversizedFirstBatch)) {
      return 'done';
    }
    if (partialBatch) {
      return this.selectPartialFetchBatch(
        batch,
        firstVisibleOffset,
        maxBytes,
        allowOversizedFirstBatch,
        maxFirstBatchBytes,
        selection,
      );
    }
    selection.batches.push({ batch, bytes: undefined });
    selection.size += batch.byteLength;
    return 'continue';
  }

  /** @internal */
  protected async selectPartialFetchBatch(
    batch: StoredBatch,
    firstVisibleOffset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    maxFirstBatchBytes: number,
    selection: FetchBatchSelection,
  ): Promise<'continue' | 'done' | 'oversized'> {
    const segment = this.segmentFor(batch.segmentBaseOffset);
    const originalBytes = await this.readAt(segment, batch.position, batch.byteLength);
    const bytes = filterRecordBatchFromOffset(originalBytes, firstVisibleOffset);
    if (!bytes) {
      return 'continue';
    }
    if (selection.size + bytes.byteLength > maxBytes &&
      (selection.batches.length > 0 || !allowOversizedFirstBatch)) {
      return 'done';
    }
    if (selection.batches.length === 0 && allowOversizedFirstBatch && bytes.byteLength > maxFirstBatchBytes) {
      return 'oversized';
    }
    selection.batches.push({ batch, bytes });
    selection.size += bytes.byteLength;
    return 'continue';
  }

  /** @internal */
  protected oversizedBatchResult(
    isolationLevel: 0 | 1,
    lastStableOffset: bigint,
  ): KafkaFetchedBatches {
    return {
      records: null,
      oversizedBatch: true,
      highWatermark: this.highWatermarkValue,
      lastStableOffset,
      logStartOffset: this.logStartOffset,
      abortedTransactions: isolationLevel === 1 ? [] : null,
    };
  }

  /** @internal */
  protected async readSelectedBatchBytes(selected: SelectedFetchBatch[]): Promise<void> {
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
  }

  /** @internal */
  protected async searchOffsetByTimestamp(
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

  /** @internal */
  protected async searchOffsetByMaxTimestamp(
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

  /** @internal */
  protected trackRead<Value>(operation: Promise<Value>): Promise<Value> {
    this.readOperations.add(operation);
    void operation.then(
      () => this.readOperations.delete(operation),
      () => this.readOperations.delete(operation),
    );
    return operation;
  }
}
