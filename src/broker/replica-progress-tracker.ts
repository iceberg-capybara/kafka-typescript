import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';

type InSyncReplicaChange = (
  topic: string,
  topicId: string,
  partition: number,
  metadata: KafkaTopicPartitionMetadata,
  newIsr: readonly number[],
  logManager: KafkaLogManager,
) => Promise<void>;

type RefreshInSyncReplicas = (
  topic: string,
  partition: number,
  metadata: KafkaTopicPartitionMetadata,
  partitionLog: KafkaPartitionLog,
  logManager: KafkaLogManager,
) => Promise<void>;

type LogStartOffsetLowWatermark = (
  topic: string,
  partition: number,
  metadata: KafkaTopicPartitionMetadata,
  partitionLog: KafkaPartitionLog,
  logManager: KafkaLogManager,
) => bigint;

export interface KafkaReplicaProgressTrackerOptions {
  readonly nodeId: number;
  readonly minInSyncReplicas: number;
  readonly replicaLagTimeMaxMs: number;
  readonly isClosing: () => boolean;
  readonly reportRefreshError: (cause: unknown) => void;
  readonly logStartOffsetLowWatermark: LogStartOffsetLowWatermark;
  readonly refreshInSyncReplicas: RefreshInSyncReplicas;
  readonly submitInSyncReplicaChange: InSyncReplicaChange;
}

export class KafkaReplicaProgressTracker {
  readonly replicaFetchOffsets = new Map<string, Map<number, bigint>>();
  readonly replicaLogStartOffsets = new Map<string, Map<number, bigint>>();
  readonly replicaFetchContactTimes = new Map<string, Map<number, number>>();
  readonly replicaFetchLeaderEndOffsets = new Map<string, Map<number, bigint>>();
  readonly replicaLastCaughtUpTimes = new Map<string, Map<number, number>>();
  readonly partitionLeaderEpochs = new Map<string, number>();
  readonly partitionFirstSeenAt = new Map<string, number>();
  readonly partitionIsrUpdateTasks = new Map<string, Promise<void>>();

  private replicaIsrRefreshTimer: ReturnType<typeof setInterval> | undefined;
  private replicaIsrRefreshTask: Promise<void> | undefined;

  constructor(private readonly options: KafkaReplicaProgressTrackerOptions) {}

  get refreshTask(): Promise<void> | undefined {
    return this.replicaIsrRefreshTask;
  }

  start(logManager: KafkaLogManager): void {
    if (this.options.isClosing() || this.replicaIsrRefreshTimer) {
      return;
    }
    const refresh = (): void => {
      if (this.options.isClosing() || this.replicaIsrRefreshTask) {
        return;
      }
      const task = this.refreshAllInSyncReplicas(logManager)
        .catch(this.options.reportRefreshError)
        .finally(() => {
          if (this.replicaIsrRefreshTask === task) {
            this.replicaIsrRefreshTask = undefined;
          }
        });
      this.replicaIsrRefreshTask = task;
    };
    refresh();
    const intervalMs = Math.max(1, Math.min(0x7fff_ffff, Math.floor(this.options.replicaLagTimeMaxMs / 2)));
    this.replicaIsrRefreshTimer = setInterval(refresh, intervalMs);
  }

  async stop(): Promise<void> {
    if (this.replicaIsrRefreshTimer) {
      clearInterval(this.replicaIsrRefreshTimer);
      this.replicaIsrRefreshTimer = undefined;
    }
    await this.replicaIsrRefreshTask;
  }

  logStartOffsetLowWatermark(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): bigint {
    const key = this.partitionKey(topic, partition, logManager);
    const replicaOffsets = this.replicaLogStartOffsets.get(key);
    const offsets = metadata.isr.map((replicaId) => replicaId === this.options.nodeId
      ? partitionLog.logStartOffset
      : replicaOffsets?.get(replicaId) ?? 0n);
    return offsets.reduce((minimum, offset) => offset < minimum ? offset : minimum,
      partitionLog.logStartOffset);
  }

  partitionKey(topic: string, partition: number, logManager: KafkaLogManager): string {
    return `${logManager.getTopicId(topic) ?? topic}\u0000${partition}`;
  }

  async waitForLogStartOffset(
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    const currentMetadata = (): KafkaTopicPartitionMetadata =>
      logManager.getTopicPartitionMetadata(topic)[partition] ?? metadata;
    while (this.options.logStartOffsetLowWatermark(
      topic, partition, currentMetadata(), partitionLog, logManager,
    ) < offset) {
      if (signal.aborted) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      const generation = logManager.dataGeneration;
      if (this.options.logStartOffsetLowWatermark(
        topic, partition, currentMetadata(), partitionLog, logManager,
      ) >= offset) {
        return true;
      }
      await logManager.waitForDataAfter(generation, remainingMs, signal);
    }
    return true;
  }

  async refreshAllInSyncReplicas(logManager: KafkaLogManager): Promise<void> {
    const refreshes: Promise<void>[] = [];
    for (const topic of logManager.listTopics()) {
      const topicLogs = logManager.getTopic(topic.name) ?? [];
      const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
      for (let partition = 0; partition < topicLogs.length; partition += 1) {
        const log = topicLogs[partition];
        const metadata = topicMetadata[partition];
        if (log && metadata?.leaderId === this.options.nodeId) {
          refreshes.push(this.options.refreshInSyncReplicas(topic.name, partition, metadata, log, logManager));
        }
      }
    }
    await Promise.allSettled(refreshes);
  }

  async recordFollowerFetch(
    topic: string,
    partition: number,
    replicaId: number,
    fetchOffset: bigint,
    logStartOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (replicaId === this.options.nodeId || !metadata.replicas.includes(replicaId)) {
      return;
    }
    const key = this.partitionKey(topic, partition, logManager);
    const fetchedAt = Date.now();
    const leaderEndOffset = partitionLog.logEndOffset;
    this.resetForLeaderEpoch(key, metadata.leaderEpoch, metadata.isr, fetchedAt);
    const previousFetchAt = this.replicaFetchContactTimes.get(key)?.get(replicaId) ?? 0;
    const previousLeaderEndOffset = this.replicaFetchLeaderEndOffsets.get(key)?.get(replicaId);
    const caughtUpTimes = this.replicaLastCaughtUpTimes.get(key) ?? new Map<number, number>();
    const previousCaughtUpAt = caughtUpTimes.get(replicaId) ?? 0;
    const caughtUpAt = fetchOffset >= leaderEndOffset
      ? Math.max(previousCaughtUpAt, fetchedAt)
      : previousLeaderEndOffset !== undefined && fetchOffset >= previousLeaderEndOffset
        ? Math.max(previousCaughtUpAt, previousFetchAt)
        : previousCaughtUpAt;
    let replicaOffsets = this.replicaFetchOffsets.get(key);
    if (!replicaOffsets) {
      replicaOffsets = new Map();
      this.replicaFetchOffsets.set(key, replicaOffsets);
    }
    replicaOffsets.set(replicaId, fetchOffset > leaderEndOffset ? leaderEndOffset : fetchOffset);
    caughtUpTimes.set(replicaId, caughtUpAt);
    this.replicaLastCaughtUpTimes.set(key, caughtUpTimes);
    let previousLeaderEndOffsets = this.replicaFetchLeaderEndOffsets.get(key);
    if (!previousLeaderEndOffsets) {
      previousLeaderEndOffsets = new Map();
      this.replicaFetchLeaderEndOffsets.set(key, previousLeaderEndOffsets);
    }
    previousLeaderEndOffsets.set(replicaId, leaderEndOffset);
    if (logStartOffset >= 0n && logStartOffset <= fetchOffset) {
      let replicaStartOffsets = this.replicaLogStartOffsets.get(key);
      if (!replicaStartOffsets) {
        replicaStartOffsets = new Map();
        this.replicaLogStartOffsets.set(key, replicaStartOffsets);
      }
      const previousLogStartOffset = replicaStartOffsets.get(replicaId);
      if (previousLogStartOffset === undefined || logStartOffset > previousLogStartOffset) {
        replicaStartOffsets.set(replicaId, logStartOffset);
        logManager.notifyRecordsAppended();
      }
    }
    let replicaContactTimes = this.replicaFetchContactTimes.get(key);
    if (!replicaContactTimes) {
      replicaContactTimes = new Map();
      this.replicaFetchContactTimes.set(key, replicaContactTimes);
    }
    replicaContactTimes.set(replicaId, fetchedAt);
    const offsets = metadata.isr.map((brokerId) => brokerId === this.options.nodeId
      ? partitionLog.logEndOffset
      : replicaOffsets?.get(brokerId) ?? 0n);
    const now = Date.now();
    for (const candidateReplicaId of metadata.replicas) {
      if (metadata.isr.includes(candidateReplicaId) ||
        !this.canReplicaRejoinIsr(candidateReplicaId, key, metadata, partitionLog, logManager, now)) {
        continue;
      }
      const candidateFetchOffset = replicaOffsets?.get(candidateReplicaId);
      if (candidateFetchOffset !== undefined) {
        offsets.push(candidateFetchOffset);
      }
    }
    const highWatermark = offsets.reduce((minimum, offset) => offset < minimum ? offset : minimum);
    const configuredMinimumIsr = Number(logManager.getTopicConfigValues(topic)
      .get('min.insync.replicas') ?? this.options.minInSyncReplicas);
    const minimumIsr = Math.min(configuredMinimumIsr, metadata.replicas.length);
    if (metadata.isr.length >= minimumIsr && highWatermark > partitionLog.highWatermark) {
      await partitionLog.advanceHighWatermark(highWatermark);
      logManager.notifyRecordsAppended();
    }
    await this.options.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager);
  }

  async refreshInSyncReplicas(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (metadata.leaderId !== this.options.nodeId) {
      return;
    }
    const key = this.partitionKey(topic, partition, logManager);
    const now = Date.now();
    this.resetForLeaderEpoch(key, metadata.leaderEpoch, metadata.isr, now);
    const currentTask = this.partitionIsrUpdateTasks.get(key);
    if (currentTask) {
      await currentTask;
      return;
    }
    const firstSeenAt = this.partitionFirstSeenAt.get(key) ?? now;
    this.partitionFirstSeenAt.set(key, firstSeenAt);
    const offsets = this.replicaFetchOffsets.get(key);
    const caughtUpTimes = this.replicaLastCaughtUpTimes.get(key);
    const desired = new Set<number>([this.options.nodeId]);
    for (const replicaId of metadata.isr) {
      if (replicaId === this.options.nodeId) {
        continue;
      }
      const fetchOffset = offsets?.get(replicaId);
      const currentlyCaughtUp = fetchOffset !== undefined && fetchOffset >= partitionLog.logEndOffset;
      const lastCaughtUpAt = caughtUpTimes?.get(replicaId) ?? firstSeenAt;
      if (currentlyCaughtUp || now - lastCaughtUpAt <= this.options.replicaLagTimeMaxMs) {
        desired.add(replicaId);
      }
    }
    for (const replicaId of metadata.replicas) {
      if (desired.has(replicaId)) {
        continue;
      }
      const fetchOffset = offsets?.get(replicaId);
      if (fetchOffset !== undefined && fetchOffset >= partitionLog.highWatermark &&
        this.canReplicaRejoinIsr(replicaId, key, metadata, partitionLog, logManager, now)) {
        desired.add(replicaId);
      }
    }
    const newIsr = metadata.replicas.filter((replicaId) => desired.has(replicaId));
    if (newIsr.length === 0 ||
      newIsr.length === metadata.isr.length && newIsr.every((replicaId, index) => replicaId === metadata.isr[index])) {
      return;
    }
    const topicId = logManager.getTopicId(topic);
    if (!topicId) {
      return;
    }
    const task = this.options.submitInSyncReplicaChange(topic, topicId, partition, metadata, newIsr, logManager)
      .catch(() => undefined);
    this.partitionIsrUpdateTasks.set(key, task);
    try {
      await task;
    } finally {
      if (this.partitionIsrUpdateTasks.get(key) === task) {
        this.partitionIsrUpdateTasks.delete(key);
      }
    }
  }

  private resetForLeaderEpoch(
    key: string,
    leaderEpoch: number,
    isr: readonly number[],
    now: number,
  ): void {
    if (this.partitionLeaderEpochs.get(key) === leaderEpoch) {
      return;
    }
    this.partitionLeaderEpochs.set(key, leaderEpoch);
    this.partitionFirstSeenAt.set(key, now);
    this.replicaFetchOffsets.delete(key);
    this.replicaFetchContactTimes.delete(key);
    this.replicaFetchLeaderEndOffsets.delete(key);
    const caughtUpTimes = new Map<number, number>();
    for (const replicaId of isr) {
      if (replicaId !== this.options.nodeId) {
        caughtUpTimes.set(replicaId, now);
      }
    }
    this.replicaLastCaughtUpTimes.set(key, caughtUpTimes);
  }

  private canReplicaRejoinIsr(
    replicaId: number,
    key: string,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    now: number,
  ): boolean {
    if (metadata.isr.includes(replicaId) || metadata.removingReplicas?.includes(replicaId)) {
      return false;
    }
    const registration = logManager.getBrokerRegistration(replicaId);
    if (!registration || registration.fenced || registration.inControlledShutdown) {
      return false;
    }
    const fetchOffset = this.replicaFetchOffsets.get(key)?.get(replicaId);
    const lastContactAt = this.replicaFetchContactTimes.get(key)?.get(replicaId);
    const lastCaughtUpAt = this.replicaLastCaughtUpTimes.get(key)?.get(replicaId);
    if (fetchOffset === undefined || lastContactAt === undefined ||
      now - lastContactAt > this.options.replicaLagTimeMaxMs || lastCaughtUpAt === undefined ||
      now - lastCaughtUpAt > this.options.replicaLagTimeMaxMs) {
      return false;
    }
    const currentLeaderEpochStartOffset = metadata.leaderEpoch > 0
      ? partitionLog.endOffsetForLeaderEpoch(metadata.leaderEpoch - 1, metadata.leaderEpoch)?.endOffset
      : undefined;
    return fetchOffset >= (currentLeaderEpochStartOffset ?? partitionLog.logStartOffset);
  }
}
