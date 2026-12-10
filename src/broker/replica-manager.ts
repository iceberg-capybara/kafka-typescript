import { debuglog } from 'node:util';
import { KafkaConnection } from '../network/kafka-connection.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import {
  apiVersionsKey,
  decodeApiVersionsBody,
  negotiateApiVersion,
  type KafkaApiVersion,
} from '../protocol/api-versions.js';
import {
  fetchApiKey,
  fetchApiMaxVersion,
  fetchApiMinVersion,
  decodeFetchResponse,
  encodeFetchRequest,
} from '../protocol/fetch.js';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';

export interface KafkaReplicaBroker {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaReplicaManagerOptions {
  readonly nodeId: number;
  readonly brokers: readonly KafkaReplicaBroker[];
  readonly logManager: KafkaLogManager;
  readonly maxBatchBytes: number;
  readonly onLog?: KafkaLogHandler;
  readonly tls?: KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
}

interface ReplicaPartitionTarget {
  readonly key: string;
  readonly topic: string;
  readonly partition: number;
  readonly leaderId: number;
}

interface ReplicaWorker {
  readonly key: string;
  readonly leaderId: number;
  readonly topic?: string;
  readonly partition?: number;
  readonly controller: AbortController;
  partitions?: Map<string, ReplicaPartitionTarget>;
  task: Promise<void>;
  connection: KafkaConnection | undefined;
  fetchApiVersion: number | undefined;
  failureReported: boolean;
  partitionFailuresReported: Set<string>;
  nextFetchStart: number;
}

interface ReplicaFetchCandidate {
  readonly target: ReplicaPartitionTarget;
  readonly metadata: KafkaTopicPartitionMetadata;
  readonly log: KafkaPartitionLog;
  readonly topicId: string | undefined;
  readonly topicKey: string;
}

interface ReplicaFetchTopic {
  readonly name: string | null;
  readonly topicId?: string;
  readonly partitions: Array<{
    readonly partitionIndex: number;
    readonly currentLeaderEpoch: number;
    readonly fetchOffset: bigint;
    readonly lastFetchedEpoch: number;
    readonly logStartOffset: bigint;
    readonly maxBytes: number;
  }>;
}

const reconcileIntervalMs = 200;
const retryDelayMs = 250;
const fetchMaxWaitMs = 500;
const maxFetchPartitionsPerRequest = 1_000;
const replicaDebug = debuglog('kafka:replica');
const interBrokerSaslApiVersions: readonly KafkaApiVersion[] = [
  { apiKey: saslHandshakeApiKey, minVersion: 0, maxVersion: 1 },
  { apiKey: saslAuthenticateApiKey, minVersion: 0, maxVersion: 2 },
];

export class KafkaReplicaManager {
  private readonly brokersById: ReadonlyMap<number, KafkaReplicaBroker>;
  private readonly workers = new Map<string, ReplicaWorker>();
  private closing = false;
  private runTask: Promise<void> | undefined;

  constructor(private readonly options: KafkaReplicaManagerOptions) {
    this.brokersById = new Map(options.brokers.map((broker) => [broker.nodeId, broker]));
  }

  start(): void {
    if (this.runTask || this.closing) {
      return;
    }
    this.runTask = this.run();
  }

  async close(): Promise<void> {
    if (this.closing) {
      await this.runTask;
      await Promise.all([...this.workers.values()].map((worker) => worker.task));
      return;
    }
    this.closing = true;
    const workers = [...this.workers.values()];
    for (const worker of workers) {
      worker.controller.abort();
      worker.connection?.close();
    }
    await this.runTask;
    await Promise.all(workers.map((worker) => worker.task));
    this.workers.clear();
  }

  private async run(): Promise<void> {
    while (!this.closing) {
      this.reconcileWorkers();
      await delay(reconcileIntervalMs);
    }
  }

  private reconcileWorkers(): void {
    const desired = new Map<number, Map<string, ReplicaPartitionTarget>>();
    for (const topic of this.options.logManager.listTopics()) {
      const metadata = this.options.logManager.getTopicPartitionMetadata(topic.name);
      for (let partition = 0; partition < topic.partitions.length; partition += 1) {
        const localLog = topic.partitions[partition];
        const partitionMetadata = metadata[partition];
        if (!localLog || !partitionMetadata || partitionMetadata.leaderId < 0 ||
          partitionMetadata.leaderId === this.options.nodeId ||
          !partitionMetadata.replicas.includes(this.options.nodeId) ||
          !this.brokersById.has(partitionMetadata.leaderId)) {
          continue;
        }
        const key = `${topic.name}\u0000${partition}`;
        const partitions = desired.get(partitionMetadata.leaderId) ?? new Map<string, ReplicaPartitionTarget>();
        partitions.set(key, { key, topic: topic.name, partition, leaderId: partitionMetadata.leaderId });
        desired.set(partitionMetadata.leaderId, partitions);
      }
    }

    for (const [key, worker] of this.workers) {
      const partitions = desired.get(worker.leaderId);
      if (partitions && partitions.size > 0) {
        worker.partitions?.clear();
        if (worker.partitions) {
          for (const [partitionKey, target] of partitions) {
            worker.partitions.set(partitionKey, target);
          }
        }
        worker.partitionFailuresReported = new Set(
          [...worker.partitionFailuresReported].filter((partitionKey) => partitions.has(partitionKey)),
        );
        desired.delete(worker.leaderId);
        continue;
      }
      worker.controller.abort();
      worker.connection?.close();
      this.workers.delete(key);
    }

    for (const [leaderId, partitions] of desired) {
      const key = String(leaderId);
      const worker: ReplicaWorker = {
        key,
        leaderId,
        controller: new AbortController(),
        partitions,
        task: Promise.resolve(),
        connection: undefined,
        fetchApiVersion: undefined,
        failureReported: false,
        partitionFailuresReported: new Set(),
        nextFetchStart: 0,
      };
      worker.task = this.runWorker(worker).finally(() => {
        if (this.workers.get(worker.key) === worker) {
          this.workers.delete(worker.key);
        }
      });
      this.workers.set(key, worker);
    }
  }

  private runWorker(worker: ReplicaWorker): Promise<void> {
    if (worker.partitions) {
      return this.runBrokerWorker(worker);
    }
    if (worker.topic === undefined || worker.partition === undefined) {
      return Promise.resolve();
    }
    const metadata = this.options.logManager.getTopicPartitionMetadata(worker.topic)[worker.partition];
    const log = this.options.logManager.getTopic(worker.topic)?.[worker.partition];
    if (!metadata || !log || metadata.leaderId !== worker.leaderId ||
      !metadata.replicas.includes(this.options.nodeId) || !this.brokersById.has(worker.leaderId)) {
      return Promise.resolve();
    }
    return this.runSinglePartitionWorker(worker as ReplicaWorker & {
      readonly topic: string;
      readonly partition: number;
    });
  }

  private runSinglePartitionWorker(
    worker: ReplicaWorker & { readonly topic: string; readonly partition: number },
  ): Promise<void> {
    worker.partitions = new Map([[`${worker.topic}\u0000${worker.partition}`, {
      key: `${worker.topic}\u0000${worker.partition}`,
      topic: worker.topic,
      partition: worker.partition,
      leaderId: worker.leaderId,
    }]]);
    worker.partitionFailuresReported ??= new Set();
    worker.nextFetchStart ??= 0;
    return this.runBrokerWorker(worker);
  }

  private async runBrokerWorker(worker: ReplicaWorker): Promise<void> {
    const signal = worker.controller.signal;
    const retryAfter = new Map<string, number>();
    worker.partitionFailuresReported ??= new Set();
    worker.nextFetchStart ??= 0;
    try {
      while (!signal.aborted && !this.closing) {
        const broker = this.brokersById.get(worker.leaderId);
        if (!broker) {
          return;
        }
        try {
          let connection = worker.connection;
          if (!connection) {
            connection = new KafkaConnection({
              host: broker.host,
              port: broker.port,
              clientId: `kafka-typescript-replica-${this.options.nodeId}`,
              connectionTimeoutMs: 1_000,
              requestTimeoutMs: fetchMaxWaitMs + 4_000,
              ...(this.options.tls === undefined ? {} : { tls: this.options.tls }),
            });
            worker.connection = connection;
            await connection.connect();
            await authenticateKafkaConnection(connection, interBrokerSaslApiVersions, this.options.sasl);
            const apiVersionsResponse = await connection.request({
              apiKey: apiVersionsKey,
              apiVersion: 0,
              body: new Uint8Array(0),
              requestHeaderVersion: 1,
              responseHeaderVersion: 0,
            });
            worker.fetchApiVersion = negotiateApiVersion(
              decodeApiVersionsBody(apiVersionsResponse.body),
              fetchApiKey,
              { minimum: fetchApiMinVersion, maximum: fetchApiMaxVersion },
            );
            replicaDebug(
              'replica %d connected to leader %d with Fetch v%d',
              this.options.nodeId,
              worker.leaderId,
              worker.fetchApiVersion,
            );
          }
          const fetchApiVersion = worker.fetchApiVersion;
          if (fetchApiVersion === undefined) {
            throw new Error('Kafka replica connection has no negotiated Fetch API version');
          }
          const now = Date.now();
          const eligible: Array<{
            readonly target: ReplicaPartitionTarget;
            readonly metadata: KafkaTopicPartitionMetadata;
            readonly log: KafkaPartitionLog;
          }> = [];
          const activeTargetKeys = new Set<string>();
          for (const target of worker.partitions?.values() ?? []) {
            activeTargetKeys.add(target.key);
            const metadata = this.options.logManager.getTopicPartitionMetadata(target.topic)[target.partition];
            const log = this.options.logManager.getTopic(target.topic)?.[target.partition];
            if (metadata && log && metadata.leaderId === worker.leaderId &&
              metadata.replicas.includes(this.options.nodeId) && (retryAfter.get(target.key) ?? 0) <= now) {
              eligible.push({ target, metadata, log });
            }
          }
          for (const key of retryAfter.keys()) {
            if (!activeTargetKeys.has(key)) {
              retryAfter.delete(key);
            }
          }
          if (eligible.length === 0) {
            const retryDeadlines = [...retryAfter.values()].filter((deadline) => deadline > now);
            const waitMs = retryDeadlines.length > 0
              ? Math.max(1, Math.min(reconcileIntervalMs, Math.min(...retryDeadlines) - now))
              : reconcileIntervalMs;
            await delay(waitMs, signal);
            continue;
          }

          const firstIndex = worker.nextFetchStart % eligible.length;
          const selected: typeof eligible = [];
          for (let index = 0; index < Math.min(eligible.length, maxFetchPartitionsPerRequest); index += 1) {
            const candidate = eligible[(firstIndex + index) % eligible.length];
            if (candidate) {
              selected.push(candidate);
            }
          }
          worker.nextFetchStart = (firstIndex + selected.length) % eligible.length;

          const topics = new Map<string, ReplicaFetchTopic>();
          const candidates: ReplicaFetchCandidate[] = [];
          for (const { target, metadata, log } of selected) {
            const topicId = this.options.logManager.getTopicId(target.topic);
            if (fetchApiVersion >= 13 && topicId === undefined) {
              this.reportPartitionFailure(worker, target, new Error(`Kafka replica topic ${target.topic} has no topic ID`));
              retryAfter.set(target.key, Date.now() + retryDelayMs);
              continue;
            }
            const topicKey = fetchApiVersion >= 13 ? `id:${topicId}` : `name:${target.topic}`;
            const topic = topics.get(topicKey) ?? {
              name: fetchApiVersion >= 13 ? null : target.topic,
              ...(topicId === undefined ? {} : { topicId }),
              partitions: [],
            };
            topic.partitions.push({
              partitionIndex: target.partition,
              currentLeaderEpoch: metadata.leaderEpoch,
              fetchOffset: log.logEndOffset,
              lastFetchedEpoch: log.latestLeaderEpoch ?? -1,
              logStartOffset: log.logStartOffset,
              maxBytes: this.options.maxBatchBytes,
            });
            topics.set(topicKey, topic);
            candidates.push({ target, metadata, log, topicId, topicKey });
          }
          if (candidates.length === 0) {
            await delay(retryDelayMs, signal);
            continue;
          }

          const response = await connection.request({
            apiKey: fetchApiKey,
            apiVersion: fetchApiVersion,
            body: encodeFetchRequest(fetchApiVersion, {
              replicaId: this.options.nodeId,
              replicaEpoch: -1n,
              maxWaitMs: fetchMaxWaitMs,
              minBytes: 1,
              maxBytes: this.options.maxBatchBytes,
              rackId: '',
              clusterId: null,
              topics: [...topics.values()],
            }),
            requestHeaderVersion: requestHeaderVersionForApi(fetchApiKey, fetchApiVersion),
            responseHeaderVersion: responseHeaderVersionForApi(fetchApiKey, fetchApiVersion),
          });
          const decoded = decodeFetchResponse(fetchApiVersion, response.body);
          if (decoded.errorCode !== 0) {
            throw new Error(`Kafka replica Fetch failed with error code ${decoded.errorCode}`);
          }
          const fetchedByPartition = new Map<
            string,
            ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number]
          >();
          for (const topic of decoded.topics) {
            const topicKey = fetchApiVersion >= 13
              ? (topic.topicId === undefined ? '' : `id:${topic.topicId}`)
              : `name:${topic.name}`;
            for (const partition of topic.partitions) {
              fetchedByPartition.set(`${topicKey}\u0000${partition.partitionIndex}`, partition);
            }
          }
          worker.failureReported = false;
          await Promise.all(candidates.map(async (candidate) => {
            if (signal.aborted || this.closing) {
              return;
            }
            const fetched = fetchedByPartition.get(`${candidate.topicKey}\u0000${candidate.target.partition}`);
            if (!fetched) {
              const cause = new Error(
                `Kafka replica Fetch response omitted ${candidate.target.topic}-${candidate.target.partition}`,
              );
              this.reportPartitionFailure(worker, candidate.target, cause);
              retryAfter.set(candidate.target.key, Date.now() + retryDelayMs);
              return;
            }
            try {
              await this.applyFetchedPartition(worker, candidate, fetched);
              worker.partitionFailuresReported.delete(candidate.target.key);
              retryAfter.delete(candidate.target.key);
            } catch (cause) {
              this.reportPartitionFailure(worker, candidate.target, cause);
              retryAfter.set(candidate.target.key, Date.now() + retryDelayMs);
            }
          }));
        } catch (cause) {
          if (!signal.aborted && !this.closing) {
            replicaDebug('replica %d fetch from leader %d failed: %O', this.options.nodeId, worker.leaderId, cause);
            if (!worker.failureReported) {
              emitKafkaLog(this.options.onLog, {
                level: 'warn',
                component: 'replica',
                message: `Kafka replicas could not fetch from leader ${worker.leaderId}; retrying`,
                cause,
              });
              worker.failureReported = true;
            }
          }
          worker.connection?.close();
          worker.connection = undefined;
          worker.fetchApiVersion = undefined;
          await delay(retryDelayMs, signal);
        }
      }
    } finally {
      worker.connection?.close();
      worker.connection = undefined;
    }
  }

  private async applyFetchedPartition(
    worker: ReplicaWorker,
    candidate: ReplicaFetchCandidate,
    fetched: ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number],
  ): Promise<void> {
    const { target, metadata, log } = candidate;
    const currentMetadata = this.options.logManager.getTopicPartitionMetadata(target.topic)[target.partition];
    if (worker.controller.signal.aborted || this.closing || !currentMetadata ||
      currentMetadata.leaderId !== worker.leaderId ||
      currentMetadata.leaderEpoch !== metadata.leaderEpoch ||
      !currentMetadata.replicas.includes(this.options.nodeId)) {
      return;
    }
    if (fetched.divergingEpoch !== undefined) {
      const { epoch, endOffset } = fetched.divergingEpoch;
      const localEndOffsetForEpoch = log.endOffsetForEpoch(epoch);
      const truncationOffset = log.hasLeaderEpoch(epoch)
        ? [localEndOffsetForEpoch.endOffset, endOffset, log.logEndOffset]
          .reduce((minimum, offset) => offset < minimum ? offset : minimum)
        : log.latestLeaderEpoch !== undefined && localEndOffsetForEpoch.epoch < epoch
          ? (localEndOffsetForEpoch.endOffset < log.logEndOffset
            ? localEndOffsetForEpoch.endOffset
            : log.logEndOffset)
          : (endOffset < log.logEndOffset ? endOffset : log.logEndOffset);
      if (truncationOffset < log.logStartOffset) {
        await this.options.logManager.truncateReplicaFullyAndStartAt(
          target.topic,
          target.partition,
          fetched.logStartOffset,
        );
      } else if (truncationOffset < log.logEndOffset) {
        await log.truncateTo(truncationOffset);
        this.options.logManager.notifyRecordsAppended();
      }
      return;
    }
    if (fetched.errorCode === 1) {
      if (fetched.logStartOffset >= 0n &&
        (fetched.logStartOffset > log.logEndOffset || fetched.highWatermark < log.logStartOffset)) {
        await this.options.logManager.truncateReplicaFullyAndStartAt(
          target.topic,
          target.partition,
          fetched.logStartOffset,
        );
        return;
      }
      let changed = false;
      if (fetched.highWatermark >= log.logStartOffset && fetched.highWatermark <= log.logEndOffset) {
        await log.truncateTo(fetched.highWatermark);
        changed = true;
        if (fetched.highWatermark > log.highWatermark) {
          await log.advanceHighWatermark(fetched.highWatermark);
        }
      }
      if (fetched.logStartOffset > log.logStartOffset &&
        fetched.logStartOffset <= log.highWatermark) {
        await log.advanceLogStartOffset(fetched.logStartOffset);
        changed = true;
      }
      if (changed) {
        this.options.logManager.notifyRecordsAppended();
      }
      return;
    }
    if (fetched.errorCode !== 0) {
      throw new Error(`Kafka replica Fetch failed with error code ${fetched.errorCode}`);
    }
    if (fetched.records?.byteLength) {
      await log.appendAsFollower(fetched.records, metadata.leaderEpoch);
      this.options.logManager.notifyRecordsAppended();
    }
    const highWatermark = fetched.highWatermark > log.logEndOffset
      ? log.logEndOffset
      : fetched.highWatermark;
    if (highWatermark > log.highWatermark) {
      await log.advanceHighWatermark(highWatermark);
      this.options.logManager.notifyRecordsAppended();
    }
    if (fetched.logStartOffset > log.logStartOffset &&
      fetched.logStartOffset <= log.highWatermark) {
      await log.advanceLogStartOffset(fetched.logStartOffset);
      this.options.logManager.notifyRecordsAppended();
    }
  }

  private reportPartitionFailure(
    worker: ReplicaWorker,
    target: ReplicaPartitionTarget,
    cause: unknown,
  ): void {
    if (worker.partitionFailuresReported.has(target.key)) {
      return;
    }
    emitKafkaLog(this.options.onLog, {
      level: 'warn',
      component: 'replica',
      message: `Kafka replica ${target.topic}-${target.partition} could not fetch from leader ${worker.leaderId}; retrying`,
      cause,
    });
    worker.partitionFailuresReported.add(target.key);
  }
}

function delay(timeoutMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, timeoutMs);
    signal?.addEventListener('abort', finish, { once: true });
  });
}
