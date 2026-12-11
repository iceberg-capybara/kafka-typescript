import { KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { randomUUID } from 'node:crypto';
import { RE2JS } from 're2js';
import type { KafkaClient } from './kafka-client.js';
import type { KafkaBroker } from '../protocol/metadata.js';
import { type KafkaConsumerGroupTopicPartitions } from '../protocol/consumer-group.js';
import { brokerError, decodeFindCoordinatorResponseV0, encodeFindCoordinatorRequestV0, findCoordinatorApiKey, type KafkaCoordinator } from '../protocol/consumer.js';
import { coordinatorErrorCodes, defaultHeartbeatIntervalMs, isKafkaTransportFailure, partitionKey, throwIfAborted, validateConsumerPartitionKey, validateKafkaConsumerOptions, waitForAbort } from './kafka-consumer-shared.js';
import type { KafkaConsumerOptions, KafkaConsumerPartition, KafkaConsumerRebalanceListener } from './kafka-consumer-shared.js';

export abstract class KafkaConsumerBase {
  protected abstract loadPositions(retryUnknownTopicId?: boolean, signal?: AbortSignal): Promise<void>;
  protected readonly connectionScope: object = {};

  protected readonly groupId: string;

  protected readonly groupProtocol: 'classic' | 'consumer';

  protected readonly rebalanceListener: KafkaConsumerRebalanceListener | undefined;

  protected readonly groupInstanceId: string | null;

  protected readonly rackId: string | null;

  protected readonly groupRemoteAssignor: string | null;

  protected readonly sessionTimeoutMs: number;

  protected readonly rebalanceTimeoutMs: number;

  protected readonly joinGroupMinimumTimeoutMs: number;

  protected readonly heartbeatIntervalMs: number;

  protected readonly fetchMaxWaitMs: number;

  protected readonly fetchMinBytes: number;

  protected readonly fetchMaxBytes: number;

  protected readonly partitionFetchMaxBytes: number;

  protected readonly autoOffsetReset: 'earliest' | 'latest';

  protected readonly isolationLevel: 'read_uncommitted' | 'read_committed';

  protected readonly autoCommitIntervalMs: number | undefined;

  protected lastSuccessfulCommitMs = Date.now();

  protected subscribedTopics: readonly string[] = [];

  protected subscribedTopicRegex: string | null = null;

  protected lastReportedConsumerGroupTopicRegex: string | null | undefined;

  protected currentCoordinator: KafkaCoordinator | undefined;

  protected memberId = '';

  protected generationId = -1;

  protected memberEpoch = 0;

  protected consumerGroupAssignment: KafkaConsumerGroupTopicPartitions[] = [];

  protected unresolvedConsumerGroupAssignment: KafkaConsumerGroupTopicPartitions[] = [];

  protected consumerGroupJoined = false;

  protected consumerHeartbeatIntervalMs = defaultHeartbeatIntervalMs;

  protected currentAssignment: readonly KafkaConsumerPartition[] = [];

  protected assignmentRevision = 0;

  protected readonly positions = new Map<string, bigint>();

  protected readonly positionLeaderEpochs = new Map<string, number>();

  protected readonly seekRevisions = new Map<string, number>();

  protected readonly pausedPartitions = new Set<string>();

  protected readonly abortedProducerOffsets = new Map<string, Map<bigint, bigint>>();

  protected needsRejoin = true;

  protected closed = false;

  protected closing = false;

  protected rebalanceCallbackDepth = 0;

  protected lostCallbackDepth = 0;

  protected pendingConsumerGroupAssignment: readonly KafkaConsumerGroupTopicPartitions[] | undefined;

  protected pendingLostPartitions: readonly KafkaConsumerPartition[] = [];

  protected heartbeatTimer: ReturnType<typeof setInterval> | undefined;

  protected heartbeatTask: Promise<void> | undefined;

  protected heartbeatError: Error | undefined;

  protected pollQueue: Promise<void> = Promise.resolve();

  constructor(protected readonly client: KafkaClient, options: KafkaConsumerOptions) {
    const validated = validateKafkaConsumerOptions(options);
    this.groupId = validated.groupId;
    this.groupProtocol = validated.groupProtocol;
    this.rebalanceListener = validated.rebalanceListener;
    this.groupInstanceId = validated.groupInstanceId;
    this.rackId = validated.rackId;
    this.groupRemoteAssignor = validated.groupRemoteAssignor;
    if (this.groupProtocol === 'consumer') {
      this.memberId = randomUUID();
    }
    this.sessionTimeoutMs = validated.sessionTimeoutMs;
    this.rebalanceTimeoutMs = validated.rebalanceTimeoutMs;
    this.joinGroupMinimumTimeoutMs = validated.joinGroupMinimumTimeoutMs;
    this.heartbeatIntervalMs = validated.heartbeatIntervalMs;
    this.fetchMaxWaitMs = validated.fetchMaxWaitMs;
    this.fetchMinBytes = validated.fetchMinBytes;
    this.fetchMaxBytes = validated.fetchMaxBytes;
    this.partitionFetchMaxBytes = validated.partitionFetchMaxBytes;
    this.autoOffsetReset = validated.autoOffsetReset;
    this.isolationLevel = validated.isolationLevel;
    this.autoCommitIntervalMs = validated.autoCommitIntervalMs;
  }

  get assignment(): readonly KafkaConsumerPartition[] {
    return this.currentAssignment;
  }

  async seek(partition: KafkaConsumerPartition, offset: bigint, leaderEpoch = -1): Promise<void> {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot seek partitions that have been lost');
    }
    const key = validateConsumerPartitionKey(partition);
    if (typeof offset !== 'bigint' || offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka consumer seek offset must be a non-negative INT64');
    }
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka consumer seek leader epoch must be -1 or a non-negative INT32');
    }
    const seekPosition = (): void => {
      this.assertOpen();
      if (!this.currentAssignment.some(({ topic, partition: partitionIndex }) =>
        partitionKey(topic, partitionIndex) === key)) {
        throw new KafkaProtocolError(
          `Kafka consumer cannot seek unassigned partition ${partition.topic}-${partition.partition}`,
        );
      }
      this.positions.set(key, offset);
      this.positionLeaderEpochs.set(key, leaderEpoch);
      this.seekRevisions.set(key, (this.seekRevisions.get(key) ?? 0) + 1);
      this.abortedProducerOffsets.delete(key);
    };
    if (this.rebalanceCallbackDepth > 0) {
      seekPosition();
      return;
    }
    const operation = this.pollQueue.then(seekPosition);
    this.pollQueue = operation.then(() => undefined, () => undefined);
    await operation;
  }

  pause(partitions: readonly KafkaConsumerPartition[]): void {
    this.updatePausedPartitions(partitions, true);
  }

  resume(partitions: readonly KafkaConsumerPartition[]): void {
    this.updatePausedPartitions(partitions, false);
  }

  protected updatePausedPartitions(partitions: readonly KafkaConsumerPartition[], pause: boolean): void {
    this.assertOpen();
    if (!Array.isArray(partitions)) {
      throw new KafkaProtocolError('Kafka consumer partitions must be an array');
    }
    const keys = partitions.map(validateConsumerPartitionKey);
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    for (let index = 0; index < keys.length; index += 1) {
      const key = keys[index];
      if (key !== undefined && !assignedKeys.has(key)) {
        const partition = partitions[index];
        throw new KafkaProtocolError(
          `Kafka consumer cannot ${pause ? 'pause' : 'resume'} unassigned partition ` +
          `${partition?.topic ?? ''}-${partition?.partition ?? -1}`,
        );
      }
    }
    for (const key of keys) {
      if (pause) {
        this.pausedPartitions.add(key);
      } else {
        this.pausedPartitions.delete(key);
      }
    }
  }

  subscribe(topics: readonly string[]): void {
    this.assertOpen();
    const uniqueTopics = [...new Set(topics)];
    if (uniqueTopics.length === 0 || uniqueTopics.some((topic) => !topic)) {
      throw new KafkaProtocolError('Subscribe to at least one non-empty Kafka topic');
    }
    const previous = [...this.subscribedTopics].sort();
    const next = [...uniqueTopics].sort();
    const changed = this.subscribedTopicRegex !== null || previous.length !== next.length ||
      previous.some((topic, index) => topic !== next[index]);
    this.subscribedTopics = next;
    this.subscribedTopicRegex = null;
    if (changed) {
      this.needsRejoin = true;
    }
  }

  subscribePattern(pattern: string): void {
    this.assertOpen();
    if (this.groupProtocol !== 'consumer') {
      throw new KafkaProtocolError('subscribePattern requires groupProtocol consumer');
    }
    try {
      RE2JS.compile(pattern);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka topic subscription pattern must be a valid RE2 expression', { cause });
    }
    const changed = this.subscribedTopicRegex !== pattern || this.subscribedTopics.length > 0;
    this.subscribedTopics = [];
    this.subscribedTopicRegex = pattern;
    if (changed) {
      this.needsRejoin = true;
    }
  }

  protected async findCoordinator(
    deadline = Date.now() + this.sessionTimeoutMs,
    signal?: AbortSignal,
  ): Promise<KafkaCoordinator> {
    let backoffMs = 25;
    let lastCoordinatorError: Error | undefined;
    for (let attempt = 0; ; attempt += 1) {
      if (attempt > 0 && Date.now() >= deadline) {
        break;
      }
      let response: Awaited<ReturnType<KafkaClient['requestBootstrapBroker']>>;
      try {
        response = await this.client.requestBootstrapBroker(
          findCoordinatorApiKey,
          { minimum: 0, maximum: 0 },
          encodeFindCoordinatorRequestV0(this.groupId),
          signal === undefined ? {} : { signal },
        );
      } catch (cause) {
        throwIfAborted(signal);
        if (!isKafkaTransportFailure(cause)) {
          throw cause;
        }
        lastCoordinatorError = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka coordinator lookup failed', { cause });
        const remainingMs = deadline - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        await waitForAbort(
          new Promise<void>((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs))),
          signal,
        );
        backoffMs = Math.min(backoffMs * 2, 1_000);
        continue;
      }
      const result = decodeFindCoordinatorResponseV0(response.body);
      if (result.errorCode === 0) {
        return result.coordinator;
      }
      if (!coordinatorErrorCodes.has(result.errorCode)) {
        throw brokerError(result.errorCode, 'FindCoordinator');
      }
      lastCoordinatorError = brokerError(result.errorCode, 'FindCoordinator');
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      await waitForAbort(
        new Promise<void>((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs))),
        signal,
      );
      backoffMs = Math.min(backoffMs * 2, 1_000);
    }
    throw lastCoordinatorError ?? new KafkaProtocolError('Kafka coordinator lookup timed out');
  }

  protected async resolveTopicIds(
    topicNames: readonly string[],
    signal?: AbortSignal,
  ): Promise<ReadonlyMap<string, string>> {
    const uniqueTopicNames = [...new Set(topicNames)];
    if (uniqueTopicNames.length === 0) {
      return new Map();
    }
    const snapshot = this.client.metadataSnapshot;
    const snapshotIds = new Map((snapshot?.topics ?? []).flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.name, topic.topicId] as const]));
    if (uniqueTopicNames.every((topicName) => snapshotIds.has(topicName))) {
      return snapshotIds;
    }
    const metadata = await waitForAbort(this.client.fetchMetadata(uniqueTopicNames), signal);
    return new Map(metadata.topics.flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.name, topic.topicId] as const]));
  }

  protected requestBroker(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    signal?: AbortSignal,
  ) {
    return this.client.requestBroker(
      broker,
      apiKey,
      supportedVersions,
      body,
      {
        connectionScope: this.connectionScope,
        ...(signal === undefined ? {} : { signal }),
      },
    );
  }

  protected requestBrokerWithVersion(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    minimumTimeoutMs?: number,
    signal?: AbortSignal,
  ) {
    return this.client.requestBrokerWithVersion(
      broker,
      apiKey,
      supportedVersions,
      bodyForVersion,
      {
        connectionScope: this.connectionScope,
        ...(minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs }),
        ...(signal === undefined ? {} : { signal }),
      },
    );
  }

  protected async requestCoordinator(apiKey: number, version: number, body: Uint8Array) {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator();
    }
    return this.requestBroker(
      this.currentCoordinator,
      apiKey,
      { minimum: version, maximum: version },
      body,
    );
  }

  protected async requestCoordinatorWithVersion(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    signal?: AbortSignal,
  ) {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator(undefined, signal);
    }
    return this.requestBrokerWithVersion(
      this.currentCoordinator,
      apiKey,
      supportedVersions,
      bodyForVersion,
      undefined,
      signal,
    );
  }

  protected assertOpen(): void {
    if (this.closed || (this.closing && this.rebalanceCallbackDepth === 0)) {
      throw new KafkaTransportError('Kafka consumer is closed');
    }
  }
}
