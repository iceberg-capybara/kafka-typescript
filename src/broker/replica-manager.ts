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
import type { KafkaLogManager } from '../storage/log-manager.js';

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
  readonly tls?: KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
}

interface ReplicaWorker {
  readonly key: string;
  readonly topic: string;
  readonly partition: number;
  readonly leaderId: number;
  readonly controller: AbortController;
  task: Promise<void>;
  connection: KafkaConnection | undefined;
  fetchApiVersion: number | undefined;
}

const reconcileIntervalMs = 200;
const retryDelayMs = 250;
const fetchMaxWaitMs = 500;
const replicaDebug = debuglog('kafka:replica');
const interBrokerSaslApiVersions: readonly KafkaApiVersion[] = [
  { apiKey: saslHandshakeApiKey, minVersion: 0, maxVersion: 1 },
  { apiKey: saslAuthenticateApiKey, minVersion: 0, maxVersion: 0 },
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
    const desired = new Map<string, { readonly topic: string; readonly partition: number; readonly leaderId: number }>();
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
        desired.set(key, { topic: topic.name, partition, leaderId: partitionMetadata.leaderId });
      }
    }

    for (const [key, worker] of this.workers) {
      const target = desired.get(key);
      if (target && target.leaderId === worker.leaderId) {
        desired.delete(key);
        continue;
      }
      worker.controller.abort();
      worker.connection?.close();
      this.workers.delete(key);
    }

    for (const [key, target] of desired) {
      const worker: ReplicaWorker = {
        key,
        ...target,
        controller: new AbortController(),
        task: Promise.resolve(),
        connection: undefined,
        fetchApiVersion: undefined,
      };
      worker.task = this.runWorker(worker).finally(() => {
        if (this.workers.get(worker.key) === worker) {
          this.workers.delete(worker.key);
        }
      });
      this.workers.set(key, worker);
    }
  }

  private async runWorker(worker: ReplicaWorker): Promise<void> {
    const signal = worker.controller.signal;
    try {
      while (!signal.aborted && !this.closing) {
        const metadata = this.options.logManager.getTopicPartitionMetadata(worker.topic)[worker.partition];
        const log = this.options.logManager.getTopic(worker.topic)?.[worker.partition];
        if (!metadata || !log || metadata.leaderId !== worker.leaderId ||
          !metadata.replicas.includes(this.options.nodeId)) {
          return;
        }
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
              'replica %d connected to leader %d for %s-%d with Fetch v%d',
              this.options.nodeId,
              worker.leaderId,
              worker.topic,
              worker.partition,
              worker.fetchApiVersion,
            );
          }
          const fetchApiVersion = worker.fetchApiVersion;
          if (fetchApiVersion === undefined) {
            throw new Error('Kafka replica connection has no negotiated Fetch API version');
          }
          const topicId = this.options.logManager.getTopicId(worker.topic);
          if (fetchApiVersion >= 13 && topicId === undefined) {
            throw new Error(`Kafka replica topic ${worker.topic} has no topic ID`);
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
              topics: [{
                name: worker.topic,
                ...(topicId === undefined ? {} : { topicId }),
                partitions: [{
                  partitionIndex: worker.partition,
                  currentLeaderEpoch: metadata.leaderEpoch ?? -1,
                  fetchOffset: log.logEndOffset,
                  lastFetchedEpoch: log.latestLeaderEpoch ?? -1,
                  logStartOffset: log.logStartOffset,
                  maxBytes: this.options.maxBatchBytes,
                }],
              }],
            }),
            requestHeaderVersion: requestHeaderVersionForApi(fetchApiKey, fetchApiVersion),
            responseHeaderVersion: responseHeaderVersionForApi(fetchApiKey, fetchApiVersion),
          });
          const decoded = decodeFetchResponse(fetchApiVersion, response.body);
          const fetched = decoded.topics.find((topic) => fetchApiVersion >= 13
            ? topic.topicId === topicId
            : topic.name === worker.topic)?.partitions
            .find((partition) => partition.partitionIndex === worker.partition);
          if (!fetched) {
            throw new Error('Kafka replica Fetch response omitted its partition');
          }
          const currentMetadata = this.options.logManager.getTopicPartitionMetadata(worker.topic)[worker.partition];
          if (signal.aborted || this.closing || !currentMetadata ||
            currentMetadata.leaderId !== worker.leaderId ||
            currentMetadata.leaderEpoch !== metadata.leaderEpoch ||
            !currentMetadata.replicas.includes(this.options.nodeId)) {
            continue;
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
                worker.topic,
                worker.partition,
                fetched.logStartOffset,
              );
            } else if (truncationOffset < log.logEndOffset) {
              await log.truncateTo(truncationOffset);
              this.options.logManager.notifyRecordsAppended();
            }
            continue;
          }
          if (fetched.errorCode === 1) {
            if (fetched.logStartOffset >= 0n &&
              (fetched.logStartOffset > log.logEndOffset || fetched.highWatermark < log.logStartOffset)) {
              await this.options.logManager.truncateReplicaFullyAndStartAt(
                worker.topic,
                worker.partition,
                fetched.logStartOffset,
              );
              continue;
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
            continue;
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
        } catch (cause) {
          if (!signal.aborted && !this.closing) {
            replicaDebug(
              'replica %d fetch from leader %d for %s-%d failed: %O',
              this.options.nodeId,
              worker.leaderId,
              worker.topic,
              worker.partition,
              cause,
            );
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
