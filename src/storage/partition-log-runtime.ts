import { KafkaProtocolError } from './partition-log-internal.js';
import { PartitionLogStateBase } from './partition-log-state.js';
import type { KafkaPartitionLog } from './partition-log.js';

export class PartitionLogRuntime extends PartitionLogStateBase {
  async close(): Promise<void> {
    if (this.isClosed) {
      return;
    }
    this.closeRequested = true;
    this.isClosed = true;
    this.sealPendingAppendGroup();
    await this.appendTail;
    await Promise.allSettled(this.readOperations);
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

  get logEndOffset(): bigint {
    return this.redirectTarget?.logEndOffset ?? this.nextOffsetValue;
  }

  get logStartOffset(): bigint {
    return this.redirectTarget?.logStartOffset ?? this.logStartOffsetValue;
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

  /** @internal */
  protected redirectTargetOrWait(): Promise<KafkaPartitionLog> | undefined {
    if (this.redirectTarget) {
      return Promise.resolve(this.redirectTarget);
    }
    return this.redirectTransition;
  }

  /** @internal */
  protected sealPendingAppendGroup(): void {
    const group = this.pendingAppendGroup;
    if (group) {
      group.sealed = true;
      this.pendingAppendGroup = undefined;
    }
  }

}
