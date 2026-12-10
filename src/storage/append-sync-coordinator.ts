import type { FileHandle } from 'node:fs/promises';

interface AppendSyncRequest {
  readonly files: ReadonlySet<FileHandle>;
  readonly resolve: () => void;
  readonly reject: (cause: unknown) => void;
}

export class KafkaAppendSyncCoordinator {
  private readonly pending: AppendSyncRequest[] = [];
  private readonly activeFlushes = new Set<Promise<void>>();
  private timer: NodeJS.Timeout | undefined;
  private immediate: NodeJS.Immediate | undefined;
  private closed = false;

  constructor(private readonly intervalMs: number) {
    if (!Number.isSafeInteger(intervalMs) || intervalMs < 0 || intervalMs > 1000) {
      throw new RangeError('Kafka append sync interval must be an integer from 0 to 1000 milliseconds');
    }
  }

  sync(files: readonly FileHandle[], appendWindowElapsed = false): Promise<void> {
    const uniqueFiles = new Set(files);
    if (uniqueFiles.size === 0) {
      return Promise.resolve();
    }
    if (this.closed) {
      return Promise.reject(new Error('Kafka append sync coordinator is closed'));
    }
    if (this.intervalMs === 0) {
      return this.syncImmediately(uniqueFiles);
    }

    const operation = new Promise<void>((resolve, reject) => {
      this.pending.push({ files: uniqueFiles, resolve, reject });
    });
    if (appendWindowElapsed) {
      if (!this.immediate) {
        this.immediate = setImmediate(() => {
          this.immediate = undefined;
          if (this.timer) {
            clearTimeout(this.timer);
            this.timer = undefined;
          }
          this.flushPending();
        });
      }
    } else if (!this.timer && !this.immediate) {
      this.timer = setTimeout(() => {
        this.timer = undefined;
        if (this.immediate) {
          clearImmediate(this.immediate);
          this.immediate = undefined;
        }
        this.flushPending();
      }, this.intervalMs);
    }
    return operation;
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    if (this.immediate) {
      clearImmediate(this.immediate);
      this.immediate = undefined;
    }
    while (this.pending.length > 0 || this.activeFlushes.size > 0) {
      this.flushPending();
      await Promise.allSettled([...this.activeFlushes]);
    }
  }

  private syncImmediately(files: ReadonlySet<FileHandle>): Promise<void> {
    if (files.size === 1) {
      const file = files.values().next().value;
      if (file) {
        return this.track(this.syncSingleFile(file));
      }
    }
    return this.track(this.performImmediateSync(files));
  }

  private async syncSingleFile(file: FileHandle): Promise<void> {
    await file.datasync();
  }

  private async performImmediateSync(files: ReadonlySet<FileHandle>): Promise<void> {
    const results = await Promise.allSettled([...files].map((file) => Promise.resolve().then(() => file.datasync())));
    const failures = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
    if (failures.length > 0) {
      throw new AggregateError(failures, 'Kafka record batches could not be synced');
    }
  }

  private flushPending(): void {
    if (this.pending.length === 0) {
      return;
    }
    const requests = this.pending.splice(0);
    this.track(this.syncRequests(requests));
  }

  private track(operation: Promise<void>): Promise<void> {
    const tracked = operation.finally(() => this.activeFlushes.delete(tracked));
    this.activeFlushes.add(tracked);
    return tracked;
  }

  private async syncRequests(requests: readonly AppendSyncRequest[]): Promise<void> {
    const files = new Set<FileHandle>();
    for (const request of requests) {
      for (const file of request.files) {
        files.add(file);
      }
    }
    const filesToSync = [...files];
    const results = await Promise.allSettled(
      filesToSync.map((file) => Promise.resolve().then(() => file.datasync())),
    );
    const failuresByFile = new Map<FileHandle, unknown>();
    for (const [index, result] of results.entries()) {
      const file = filesToSync[index];
      if (result.status === 'rejected' && file !== undefined) {
        failuresByFile.set(file, result.reason);
      }
    }
    for (const request of requests) {
      const failures = [...request.files]
        .flatMap((file) => failuresByFile.has(file) ? [failuresByFile.get(file)] : []);
      if (failures.length === 0) {
        request.resolve();
      } else {
        request.reject(new AggregateError(failures, 'Kafka record batches could not be synced'));
      }
    }
  }
}
