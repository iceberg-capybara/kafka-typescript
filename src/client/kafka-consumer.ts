import {
  coordinatorLoadInProgress,
  coordinatorNotAvailable,
  fencedLeaderEpoch,
  leaderNotAvailable,
  memberIdRequired,
  networkException,
  notCoordinator,
  notLeaderOrFollower,
  unknownLeaderEpoch,
  unknownTopicId,
} from '../protocol/error-codes.js';
import {
  KafkaBrokerError,
  KafkaProtocolError,
  KafkaTransportError,
} from '../errors.js';
import { randomUUID } from 'node:crypto';
import { RE2JS } from 're2js';
import type { KafkaClient } from './kafka-client.js';
import type { KafkaBroker, KafkaMetadata } from '../protocol/metadata.js';
import {
  consumerGroupHeartbeatApiKey,
  decodeConsumerGroupHeartbeatResponse,
  encodeConsumerGroupHeartbeatRequest,
  type KafkaConsumerGroupTopicPartitions,
  type KafkaConsumerGroupHeartbeatResponse,
} from '../protocol/consumer-group.js';
import {
  brokerError,
  decodeConsumerAssignment,
  decodeConsumerSubscription,
  decodeFetchResponse,
  decodeFindCoordinatorResponseV0,
  decodeHeartbeatResponse,
  decodeHeartbeatResponseV0,
  decodeJoinGroupResponse,
  decodeLeaveGroupResponse,
  decodeListOffsetsResponse,
  decodeOffsetCommitResponse,
  decodeOffsetFetchResponse,
  decodeSyncGroupResponse,
  decodeSyncGroupResponseV0,
  encodeConsumerAssignmentV0,
  encodeConsumerSubscriptionV0,
  encodeFetchRequest,
  encodeFindCoordinatorRequestV0,
  encodeHeartbeatRequest,
  encodeHeartbeatRequestV0,
  encodeJoinGroupRequest,
  encodeLeaveGroupRequest,
  encodeListOffsetsRequest,
  encodeOffsetCommitRequest,
  encodeOffsetFetchRequest,
  encodeSyncGroupRequest,
  encodeSyncGroupRequestV0,
  fetchApiKey,
  findCoordinatorApiKey,
  heartbeatApiKey,
  joinGroupApiKey,
  leaveGroupApiKey,
  listOffsetsApiKey,
  offsetCommitApiKey,
  offsetFetchApiKey,
  syncGroupApiKey,
  type KafkaCoordinator,
  type KafkaTopicPartitions,
} from '../protocol/consumer.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';

const protocolName = 'range';
const defaultSessionTimeoutMs = 30_000;
const defaultHeartbeatIntervalMs = 3_000;
const defaultConsumerRebalanceTimeoutMs = 300_000;
const defaultFetchMaxWaitMs = 1_000;
const defaultFetchMinBytes = 1;
const defaultFetchMaxBytes = 50 * 1024 * 1024;
const defaultPartitionFetchMaxBytes = 1024 * 1024;

const retriableFetchErrorCodes = new Set([
  leaderNotAvailable,
  notLeaderOrFollower,
  networkException,
  fencedLeaderEpoch,
  unknownLeaderEpoch,
  unknownTopicId,
]);

const coordinatorErrorCodes = new Set([
  coordinatorLoadInProgress,
  coordinatorNotAvailable,
  notCoordinator,
]);

function isKafkaTransportFailure(cause: unknown): boolean {
  if (cause instanceof KafkaTransportError) {
    return true;
  }
  return cause instanceof AggregateError && cause.errors.length > 0 &&
    cause.errors.every(isKafkaTransportFailure);
}

export interface KafkaConsumerOptions {
  readonly groupId: string;
  readonly groupProtocol?: 'classic' | 'consumer';
  readonly rebalanceListener?: KafkaConsumerRebalanceListener;
  readonly groupInstanceId?: string;
  readonly rackId?: string;
  readonly groupRemoteAssignor?: string;
  readonly sessionTimeoutMs?: number;
  readonly rebalanceTimeoutMs?: number;
  readonly heartbeatIntervalMs?: number;
  readonly fetchMaxWaitMs?: number;
  readonly fetchMinBytes?: number;
  readonly fetchMaxBytes?: number;
  readonly partitionFetchMaxBytes?: number;
  readonly autoOffsetReset?: 'earliest' | 'latest';
  readonly isolationLevel?: 'read_uncommitted' | 'read_committed';
  readonly autoCommitIntervalMs?: number;
}

export interface KafkaConsumerPollOptions {
  readonly signal?: AbortSignal;
}

export type KafkaConsumerRebalanceCallback = (
  partitions: readonly KafkaConsumerPartition[],
) => void | Promise<void>;

export interface KafkaConsumerRebalanceListener {
  readonly onPartitionsRevoked?: KafkaConsumerRebalanceCallback;
  readonly onPartitionsAssigned?: KafkaConsumerRebalanceCallback;
  readonly onPartitionsLost?: KafkaConsumerRebalanceCallback;
}

export interface KafkaConsumerPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface KafkaConsumerOffsetCommit extends KafkaConsumerPartition {
  readonly offset: bigint;
  readonly leaderEpoch?: number;
  readonly metadata?: string | null;
}

export interface KafkaConsumerHeader {
  readonly key: string;
  readonly value: Uint8Array | null;
}

export interface KafkaConsumerRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly leaderEpoch: number;
  readonly timestamp: bigint;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly KafkaConsumerHeader[];
}

interface AssignedFetchPartition {
  readonly topic: string;
  readonly partition: number;
  readonly fetchOffset: bigint;
  readonly currentLeaderEpoch: number;
  readonly lastFetchedEpoch: number;
}

export class KafkaConsumer implements AsyncIterable<KafkaConsumerRecord> {
  private readonly connectionScope: object = {};
  private readonly groupId: string;
  private readonly groupProtocol: 'classic' | 'consumer';
  private readonly rebalanceListener: KafkaConsumerRebalanceListener | undefined;
  private readonly groupInstanceId: string | null;
  private readonly rackId: string | null;
  private readonly groupRemoteAssignor: string | null;
  private readonly sessionTimeoutMs: number;
  private readonly rebalanceTimeoutMs: number;
  private readonly joinGroupMinimumTimeoutMs: number;
  private readonly heartbeatIntervalMs: number;
  private readonly fetchMaxWaitMs: number;
  private readonly fetchMinBytes: number;
  private readonly fetchMaxBytes: number;
  private readonly partitionFetchMaxBytes: number;
  private readonly autoOffsetReset: 'earliest' | 'latest';
  private readonly isolationLevel: 'read_uncommitted' | 'read_committed';
  private readonly autoCommitIntervalMs: number | undefined;
  private lastSuccessfulCommitMs = Date.now();
  private subscribedTopics: readonly string[] = [];
  private subscribedTopicRegex: string | null = null;
  private lastReportedConsumerGroupTopicRegex: string | null | undefined;
  private currentCoordinator: KafkaCoordinator | undefined;
  private memberId = '';
  private generationId = -1;
  private memberEpoch = 0;
  private consumerGroupAssignment: KafkaConsumerGroupTopicPartitions[] = [];
  private unresolvedConsumerGroupAssignment: KafkaConsumerGroupTopicPartitions[] = [];
  private consumerGroupJoined = false;
  private consumerHeartbeatIntervalMs = defaultHeartbeatIntervalMs;
  private currentAssignment: readonly KafkaConsumerPartition[] = [];
  private assignmentRevision = 0;
  private readonly positions = new Map<string, bigint>();
  private readonly positionLeaderEpochs = new Map<string, number>();
  private readonly seekRevisions = new Map<string, number>();
  private readonly pausedPartitions = new Set<string>();
  private readonly abortedProducerOffsets = new Map<string, Map<bigint, bigint>>();
  private needsRejoin = true;
  private closed = false;
  private closing = false;
  private rebalanceCallbackDepth = 0;
  private lostCallbackDepth = 0;
  private pendingConsumerGroupAssignment: readonly KafkaConsumerGroupTopicPartitions[] | undefined;
  private pendingLostPartitions: readonly KafkaConsumerPartition[] = [];
  private heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  private heartbeatTask: Promise<void> | undefined;
  private heartbeatError: Error | undefined;
  private pollQueue: Promise<void> = Promise.resolve();

  constructor(private readonly client: KafkaClient, options: KafkaConsumerOptions) {
    if (!options.groupId) {
      throw new KafkaProtocolError('Kafka consumer group ID must not be empty');
    }
    this.groupId = options.groupId;
    this.groupProtocol = options.groupProtocol ?? 'classic';
    if (options.rebalanceListener !== undefined &&
      (typeof options.rebalanceListener !== 'object' || options.rebalanceListener === null ||
        Array.isArray(options.rebalanceListener))) {
      throw new KafkaProtocolError('rebalanceListener must be an object');
    }
    for (const event of ['onPartitionsRevoked', 'onPartitionsAssigned', 'onPartitionsLost'] as const) {
      const callback = options.rebalanceListener?.[event];
      if (callback !== undefined && typeof callback !== 'function') {
        throw new KafkaProtocolError(`rebalanceListener.${event} must be a function`);
      }
    }
    this.rebalanceListener = options.rebalanceListener;
    if (this.groupProtocol !== 'classic' && this.groupProtocol !== 'consumer') {
      throw new KafkaProtocolError('groupProtocol must be classic or consumer');
    }
    if (this.groupProtocol === 'consumer' &&
      (options.sessionTimeoutMs !== undefined || options.heartbeatIntervalMs !== undefined)) {
      throw new KafkaProtocolError(
        'sessionTimeoutMs and heartbeatIntervalMs are broker-controlled with groupProtocol consumer',
      );
    }
    this.groupInstanceId = optionalNonEmptyString(options.groupInstanceId, 'groupInstanceId');
    this.rackId = optionalNonEmptyString(options.rackId, 'rackId');
    this.groupRemoteAssignor = optionalNonEmptyString(options.groupRemoteAssignor, 'groupRemoteAssignor');
    if (this.groupProtocol === 'classic' && this.groupRemoteAssignor !== null) {
      throw new KafkaProtocolError('groupRemoteAssignor requires groupProtocol consumer');
    }
    if (this.groupProtocol === 'classic' && this.rackId !== null) {
      throw new KafkaProtocolError('rackId requires groupProtocol consumer');
    }
    if (this.groupProtocol === 'consumer') {
      this.memberId = randomUUID();
    }
    this.sessionTimeoutMs = positiveOption(
      options.sessionTimeoutMs ?? defaultSessionTimeoutMs,
      'sessionTimeoutMs',
    );
    this.rebalanceTimeoutMs = positiveOption(
      options.rebalanceTimeoutMs ?? (this.groupProtocol === 'consumer'
        ? defaultConsumerRebalanceTimeoutMs
        : options.sessionTimeoutMs ?? defaultSessionTimeoutMs),
      'rebalanceTimeoutMs',
    );
    this.joinGroupMinimumTimeoutMs = Math.min(0x7fff_ffff, this.rebalanceTimeoutMs + 5_000);
    this.heartbeatIntervalMs = positiveOption(
      options.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs,
      'heartbeatIntervalMs',
    );
    if (this.heartbeatIntervalMs >= this.sessionTimeoutMs) {
      throw new KafkaProtocolError('heartbeatIntervalMs must be less than sessionTimeoutMs');
    }
    this.fetchMaxWaitMs = nonNegativeOption(
      options.fetchMaxWaitMs ?? defaultFetchMaxWaitMs,
      'fetchMaxWaitMs',
    );
    this.fetchMinBytes = nonNegativeOption(
      options.fetchMinBytes ?? defaultFetchMinBytes,
      'fetchMinBytes',
    );
    this.fetchMaxBytes = nonNegativeOption(
      options.fetchMaxBytes ?? defaultFetchMaxBytes,
      'fetchMaxBytes',
    );
    this.partitionFetchMaxBytes = nonNegativeOption(
      options.partitionFetchMaxBytes ?? defaultPartitionFetchMaxBytes,
      'partitionFetchMaxBytes',
    );
    this.autoOffsetReset = options.autoOffsetReset ?? 'latest';
    if (this.autoOffsetReset !== 'earliest' && this.autoOffsetReset !== 'latest') {
      throw new KafkaProtocolError('autoOffsetReset must be earliest or latest');
    }
    this.isolationLevel = options.isolationLevel ?? 'read_uncommitted';
    if (this.isolationLevel !== 'read_uncommitted' && this.isolationLevel !== 'read_committed') {
      throw new KafkaProtocolError('isolationLevel must be read_uncommitted or read_committed');
    }
    this.autoCommitIntervalMs = options.autoCommitIntervalMs === undefined
      ? undefined
      : positiveOption(options.autoCommitIntervalMs, 'autoCommitIntervalMs');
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

  private updatePausedPartitions(partitions: readonly KafkaConsumerPartition[], pause: boolean): void {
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

  poll(options: KafkaConsumerPollOptions = {}): Promise<readonly KafkaConsumerRecord[]> {
    const { signal } = options;
    this.assertOpen();
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot poll while a rebalance callback is running');
    }
    const operation = this.pollQueue.then(async () => {
      throwIfAborted(signal);
      this.assertOpen();
      await waitForAbort(this.client.connect(), signal);
      throwIfAborted(signal);
      if (this.subscribedTopics.length === 0 && this.subscribedTopicRegex === null) {
        throw new KafkaProtocolError('Subscribe to Kafka topics before polling');
      }
      await waitForAbort(this.heartbeatTask ?? Promise.resolve(), signal);
      throwIfAborted(signal);
      await this.drainPendingRebalanceCallbacks();
      throwIfAborted(signal);
      if (this.heartbeatError) {
        const error = this.heartbeatError;
        this.heartbeatError = undefined;
        throw error;
      }
      if (this.needsRejoin) {
        if (this.groupProtocol === 'consumer') {
          await this.synchronizeConsumerGroup(signal);
        } else {
          await this.joinAndSync(signal);
        }
      }
      while (this.currentAssignment.some(({ topic, partition }) =>
        !this.positions.has(partitionKey(topic, partition)))) {
        const assignmentRevision = this.assignmentRevision;
        await this.loadPositions(true, signal);
        if (assignmentRevision === this.assignmentRevision && this.currentAssignment.some(({ topic, partition }) =>
          !this.positions.has(partitionKey(topic, partition)))) {
          throw new KafkaTransportError('Kafka consumer could not load positions for its assigned partitions');
        }
      }
      await this.maybeAutoCommit(signal);
      return this.fetchAssignedPartitions(signal);
    });
    this.pollQueue = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async *records(options: KafkaConsumerPollOptions = {}): AsyncGenerator<KafkaConsumerRecord> {
    while (!this.closed && !this.closing) {
      let polled: readonly KafkaConsumerRecord[];
      try {
        polled = await this.poll(options);
      } catch (cause) {
        if (this.closed || this.closing) {
          return;
        }
        throw cause;
      }
      for (const record of polled) {
        yield record;
      }
    }
  }

  [Symbol.asyncIterator](): AsyncGenerator<KafkaConsumerRecord> {
    return this.records();
  }

  async commit(offsets?: readonly KafkaConsumerOffsetCommit[]): Promise<void> {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot commit offsets for partitions that have been lost');
    }
    if (this.rebalanceCallbackDepth === 0) {
      await this.pollQueue;
    }
    return this.commitOffsets(offsets);
  }

  private async commitOffsets(
    offsets?: readonly KafkaConsumerOffsetCommit[],
    signal?: AbortSignal,
  ): Promise<void> {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot commit offsets for partitions that have been lost');
    }
    if ((this.groupProtocol === 'classic' && this.generationId < 0) || this.memberId.length === 0 ||
      (this.groupProtocol === 'consumer' && this.memberEpoch <= 0)) {
      throw new KafkaTransportError('Join a Kafka consumer group before committing offsets');
    }
    if (offsets !== undefined && !Array.isArray(offsets)) {
      throw new KafkaProtocolError('Kafka consumer commit offsets must be an array');
    }
    if (offsets === undefined && this.positions.size === 0) {
      return;
    }
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    const seenKeys = new Set<string>();
    const offsetsByTopic = new Map<string, Array<{
      partitionIndex: number;
      offset: bigint;
      committedLeaderEpoch: number;
      metadata?: string | null;
    }>>();
    const offsetsToCommit: KafkaConsumerOffsetCommit[] = offsets === undefined
      ? this.currentAssignment.flatMap((assignment) => {
        const key = partitionKey(assignment.topic, assignment.partition);
        const offset = this.positions.get(key);
        return offset === undefined ? [] : [{
          ...assignment,
          offset,
          leaderEpoch: this.positionLeaderEpochs.get(key) ?? -1,
        }];
      })
      : [...offsets];
    for (const entry of offsetsToCommit) {
      const key = validateConsumerPartitionKey(entry);
      if (!assignedKeys.has(key)) {
        throw new KafkaProtocolError(
          `Kafka consumer cannot commit unassigned partition ${entry.topic}-${entry.partition}`,
        );
      }
      if (typeof entry.offset !== 'bigint' || entry.offset < 0n || entry.offset > 0x7fff_ffff_ffff_ffffn) {
        throw new KafkaProtocolError('Kafka consumer committed offsets must be non-negative INT64 values');
      }
      const leaderEpoch = entry.leaderEpoch ?? -1;
      if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > 0x7fff_ffff) {
        throw new KafkaProtocolError('Kafka consumer committed leader epoch must be -1 or a non-negative INT32');
      }
      if (entry.metadata !== undefined && entry.metadata !== null && typeof entry.metadata !== 'string') {
        throw new KafkaProtocolError('Kafka consumer committed metadata must be a string or null');
      }
      if (seenKeys.has(key)) {
        throw new KafkaProtocolError(`Kafka consumer commit contains duplicate partition ${entry.topic}-${entry.partition}`);
      }
      seenKeys.add(key);
      const partitions = offsetsByTopic.get(entry.topic) ?? [];
      partitions.push({
        partitionIndex: entry.partition,
        offset: entry.offset,
        committedLeaderEpoch: leaderEpoch,
        ...(entry.metadata === undefined ? {} : { metadata: entry.metadata }),
      });
      offsetsByTopic.set(entry.topic, partitions);
    }
    if (offsetsByTopic.size === 0) {
      return;
    }
    const topicNames = [...offsetsByTopic.keys()];
    const topicIds = await this.resolveTopicIds(topicNames, signal);
    const canUseTopicIds = topicNames.every((topic) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    const { response, apiVersion } = await this.requestCoordinatorWithVersion(
      offsetCommitApiKey,
      {
        minimum: this.groupProtocol === 'consumer' ? 9 : this.groupInstanceId === null ? 2 : 7,
        maximum: canUseTopicIds ? 10 : 9,
      },
      (version) => encodeOffsetCommitRequest(version, {
          groupId: this.groupId,
          generationId: this.groupProtocol === 'consumer' ? this.memberEpoch : this.generationId,
          memberId: this.memberId,
          groupInstanceId: this.groupInstanceId,
          topics: [...offsetsByTopic.entries()].map(([name, partitions]) => ({
            name,
            ...(version >= 10 ? { topicId: topicIds.get(name)! } : {}),
            partitions,
          })),
        }),
      signal,
    );
    const commitResult = decodeOffsetCommitResponse(apiVersion, response.body);
    for (const topic of commitResult.topics) {
      const topicName = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
      if (topicName === undefined) {
        throw new KafkaProtocolError(`OffsetCommit response contains an unknown topic ID ${topic.topicId}`);
      }
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          await this.handleCoordinatorError(partition.errorCode);
          throw brokerError(partition.errorCode, `offset commit for ${topicName} partition ${partition.partitionIndex}`);
        }
      }
    }
    this.lastSuccessfulCommitMs = Date.now();
  }

  private async maybeAutoCommit(signal?: AbortSignal): Promise<void> {
    if (this.autoCommitIntervalMs === undefined || this.positions.size === 0 ||
      Date.now() - this.lastSuccessfulCommitMs < this.autoCommitIntervalMs) {
      return;
    }
    await this.commitOffsets(undefined, signal);
  }

  async close(): Promise<void> {
    if (this.closed || this.closing) {
      return;
    }
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot close the consumer while a rebalance callback is running');
    }
    this.closing = true;
    let operationFailed = false;
    let operationError: unknown;
    let callbackFailed = false;
    let callbackError: unknown;
    let leaveFailed = false;
    let leaveError: unknown;
    const retainsClassicStaticMembership = this.groupProtocol === 'classic' && this.groupInstanceId !== null;
    try {
      this.stopHeartbeats();
      try {
        await this.heartbeatTask;
        await this.pollQueue;
      } catch (error) {
        operationFailed = true;
        operationError = error;
      }
      if (!operationFailed) {
        try {
          await this.drainPendingRebalanceCallbacks();
        } catch (error) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      if (!operationFailed && !retainsClassicStaticMembership && this.currentAssignment.length > 0) {
        try {
          await this.notifyRebalanceListener('onPartitionsRevoked', this.currentAssignment);
        } catch (error) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      try {
        if (this.groupProtocol === 'consumer') {
          await this.leaveConsumerGroup();
        } else if (!retainsClassicStaticMembership && this.currentCoordinator &&
          this.memberId.length > 0 && this.generationId >= 0) {
          const { response, apiVersion } = await this.requestBrokerWithVersion(
            this.currentCoordinator,
            leaveGroupApiKey,
            { minimum: 0, maximum: 5 },
            (version) => encodeLeaveGroupRequest(version, {
              groupId: this.groupId,
              members: [{ memberId: this.memberId }],
            }),
          );
          const leaveGroupResponse = decodeLeaveGroupResponse(apiVersion, response.body);
          const errorCode = leaveGroupResponse.errorCode || leaveGroupResponse.members[0]?.errorCode || 0;
          if (errorCode !== 0 && errorCode !== 25) {
            throw brokerError(errorCode, 'LeaveGroup');
          }
        }
      } catch (error) {
        leaveFailed = true;
        leaveError = error;
      }
    } finally {
      this.closed = true;
      this.closing = false;
      this.client.releaseConsumerConnections?.(this.connectionScope);
      this.currentAssignment = [];
      this.consumerGroupAssignment = [];
      this.unresolvedConsumerGroupAssignment = [];
      this.pendingConsumerGroupAssignment = undefined;
      this.pendingLostPartitions = [];
      this.positions.clear();
      this.positionLeaderEpochs.clear();
      this.seekRevisions.clear();
      this.pausedPartitions.clear();
      this.abortedProducerOffsets.clear();
    }
    if (leaveFailed) {
      throw leaveError;
    }
    if (operationFailed) {
      throw operationError;
    }
    if (callbackFailed) {
      throw callbackError;
    }
  }

  private async joinAndSync(signal?: AbortSignal): Promise<void> {
    this.stopHeartbeats();
    await waitForAbort(this.heartbeatTask ?? Promise.resolve(), signal);
    throwIfAborted(signal);
    this.heartbeatTask = undefined;
    let callbackFailed = false;
    let callbackError: unknown;
    const previouslyAssigned = this.currentAssignment;
    if (previouslyAssigned.length > 0) {
      try {
        await this.notifyRebalanceListener('onPartitionsRevoked', previouslyAssigned);
        throwIfAborted(signal);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    this.assignmentRevision += 1;
    this.currentAssignment = [];
    this.positions.clear();
    this.positionLeaderEpochs.clear();
    this.seekRevisions.clear();
    this.pausedPartitions.clear();
    this.abortedProducerOffsets.clear();
    const retryDeadline = Date.now() + this.sessionTimeoutMs;
    let retryBackoffMs = 25;
    let lastCoordinatorError: Error | undefined;
    let joined: ReturnType<typeof decodeJoinGroupResponse> | undefined;
    let memberIdRetryUsed = false;
    while (true) {
      if (!this.currentCoordinator) {
        this.currentCoordinator = await this.findCoordinator(retryDeadline, signal);
      }
      const coordinator = this.currentCoordinator;
      if (!coordinator) {
        throw new KafkaTransportError('Kafka group coordinator is unavailable');
      }
      const requestJoinGroup = () => this.requestBrokerWithVersion(
        coordinator,
        joinGroupApiKey,
        { minimum: this.groupInstanceId === null ? 1 : 5, maximum: 5 },
        (apiVersion) => encodeJoinGroupRequest(apiVersion, {
          groupId: this.groupId,
          sessionTimeoutMs: this.sessionTimeoutMs,
          rebalanceTimeoutMs: this.rebalanceTimeoutMs,
          memberId: this.memberId,
          groupInstanceId: this.groupInstanceId,
          protocolType: 'consumer',
          protocols: [{
            name: protocolName,
            metadata: encodeConsumerSubscriptionV0(this.subscribedTopics),
          }],
        }),
        this.joinGroupMinimumTimeoutMs,
        signal,
      );
      let joinResult: Awaited<ReturnType<typeof requestJoinGroup>> | undefined;
      try {
        joinResult = await requestJoinGroup();
      } catch (cause) {
        throwIfAborted(signal);
        if (!isKafkaTransportFailure(cause)) {
          throw cause;
        }
        this.currentCoordinator = undefined;
        lastCoordinatorError = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka JoinGroup request failed', { cause });
        const remainingMs = retryDeadline - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        await waitForAbort(
          new Promise<void>((resolve) => setTimeout(resolve, Math.min(retryBackoffMs, remainingMs))),
          signal,
        );
        retryBackoffMs = Math.min(retryBackoffMs * 2, 1_000);
        continue;
      }
      if (!joinResult) {
        continue;
      }
      const { response: joinResponse, apiVersion: joinApiVersion } = joinResult;
      joined = decodeJoinGroupResponse(joinApiVersion, joinResponse.body);
      if (joined.errorCode === memberIdRequired && !memberIdRetryUsed && joined.memberId.length > 0) {
        memberIdRetryUsed = true;
        this.memberId = joined.memberId;
        continue;
      }
      if (coordinatorErrorCodes.has(joined.errorCode)) {
        lastCoordinatorError = brokerError(joined.errorCode, 'JoinGroup');
        await this.handleCoordinatorError(joined.errorCode);
        joined = undefined;
        const remainingMs = retryDeadline - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        await waitForAbort(
          new Promise<void>((resolve) => setTimeout(resolve, Math.min(retryBackoffMs, remainingMs))),
          signal,
        );
        retryBackoffMs = Math.min(retryBackoffMs * 2, 1_000);
        continue;
      }
      break;
    }
    if (!joined) {
      if (lastCoordinatorError) {
        throw lastCoordinatorError;
      }
      throw new KafkaProtocolError('Kafka JoinGroup did not return a response');
    }
    if (joined.errorCode !== 0) {
      await this.handleCoordinatorError(joined.errorCode);
      throw brokerError(joined.errorCode, 'JoinGroup');
    }
    if (joined.protocolName !== protocolName) {
      throw new KafkaProtocolError(`Kafka selected unsupported consumer protocol ${joined.protocolName}`);
    }
    this.memberId = joined.memberId;
    this.generationId = joined.generationId;
    const coordinator = this.currentCoordinator;
    if (!coordinator) {
      throw new KafkaTransportError('Kafka group coordinator is unavailable after JoinGroup');
    }

    let assignments: Array<{ memberId: string; assignment: Uint8Array }> = [];
    if (joined.leader === joined.memberId) {
      const subscriptions = new Map<string, readonly string[]>();
      for (const member of joined.members) {
        subscriptions.set(member.memberId, decodeConsumerSubscription(member.metadata).topics);
      }
      const topics = [...new Set([...subscriptions.values()].flat())];
      const metadata = await waitForAbort(this.client.fetchMetadata(topics), signal);
      const planned = assignRangePartitions(metadata, subscriptions);
      assignments = [...planned.entries()].map(([memberId, memberTopics]) => ({
        memberId,
        assignment: encodeConsumerAssignmentV0(memberTopics),
      }));
    }
    let synced: { readonly errorCode: number; readonly assignment: Uint8Array };
    if (this.groupInstanceId === null) {
      const syncResponse = await this.requestBroker(
        coordinator,
        syncGroupApiKey,
        { minimum: 0, maximum: 0 },
        encodeSyncGroupRequestV0({
          groupId: this.groupId,
          generationId: this.generationId,
          memberId: this.memberId,
          assignments,
        }),
        signal,
      );
      synced = decodeSyncGroupResponseV0(syncResponse.body);
    } else {
      const { response: syncResponse, apiVersion } = await this.requestBrokerWithVersion(
        coordinator,
        syncGroupApiKey,
        { minimum: 3, maximum: 3 },
        (version) => encodeSyncGroupRequest(version, {
          groupId: this.groupId,
          generationId: this.generationId,
          memberId: this.memberId,
          groupInstanceId: this.groupInstanceId,
          assignments,
        }),
        undefined,
        signal,
      );
      const decodedSync = decodeSyncGroupResponse(apiVersion, syncResponse.body);
      synced = { errorCode: decodedSync.errorCode, assignment: decodedSync.assignment };
    }
    if (synced.errorCode !== 0) {
      await this.handleCoordinatorError(synced.errorCode);
      throw brokerError(synced.errorCode, 'SyncGroup');
    }
    this.currentAssignment = decodeConsumerAssignment(synced.assignment)
      .flatMap(({ topic, partitions }) => partitions.map((partition) => ({ topic, partition })));
    this.assignmentRevision += 1;
    this.needsRejoin = false;
    this.startHeartbeats();
    try {
      await this.notifyRebalanceListener('onPartitionsAssigned', this.currentAssignment);
      throwIfAborted(signal);
    } catch (error) {
      if (!callbackFailed) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    await this.loadPositions(true, signal);
    if (callbackFailed) {
      throw callbackError;
    }
  }

  private async runConsumerGroupHeartbeats(allowCallbacks = true): Promise<void> {
    if (!allowCallbacks && this.pendingConsumerGroupAssignment !== undefined) {
      return;
    }
    for (let attempt = 0; attempt < 5; attempt += 1) {
      if (allowCallbacks && this.unresolvedConsumerGroupAssignment.length > 0) {
        await this.refreshConsumerGroupAssignment();
      }
      const previouslyReportedAssignment = this.consumerGroupAssignment;
      const subscribedTopicNames = this.subscribedTopics;
      const subscribedTopicRegex = this.subscribedTopicRegex;
      const requestTopicRegex = subscribedTopicRegex ??
        (this.lastReportedConsumerGroupTopicRegex === null || this.lastReportedConsumerGroupTopicRegex === undefined
          ? null
          : '');
      let response: KafkaConsumerGroupHeartbeatResponse;
      try {
        response = await this.requestConsumerGroupHeartbeat({
          groupId: this.groupId,
          memberId: this.memberId,
          memberEpoch: this.memberEpoch,
          instanceId: this.groupInstanceId,
          rackId: this.rackId,
          rebalanceTimeoutMs: this.rebalanceTimeoutMs,
          subscribedTopicNames: subscribedTopicRegex === null ? subscribedTopicNames : [],
          subscribedTopicRegex: requestTopicRegex,
          serverAssignor: this.groupRemoteAssignor,
          topicPartitions: this.consumerGroupAssignment,
        });
      } catch (cause) {
        this.currentCoordinator = undefined;
        throw cause;
      }
      if (response.errorCode !== 0) {
        if (coordinatorErrorCodes.has(response.errorCode)) {
          this.currentCoordinator = undefined;
          continue;
        }
        if ([25, 69, 110].includes(response.errorCode)) {
          await this.resetConsumerGroupMembership(allowCallbacks);
          continue;
        }
        if (response.errorCode === 113) {
          this.needsRejoin = true;
          if (attempt < 4) {
            continue;
          }
        }
        throw brokerError(
          response.errorCode,
          response.errorMessage ?? 'ConsumerGroupHeartbeat',
        );
      }
      if (response.memberId === null || response.memberId.length === 0 || response.memberEpoch < 0) {
        throw new KafkaProtocolError('ConsumerGroupHeartbeat returned invalid member metadata');
      }
      if (response.heartbeatIntervalMs < 1) {
        throw new KafkaProtocolError('ConsumerGroupHeartbeat returned an invalid heartbeat interval');
      }
      this.memberId = response.memberId;
      this.memberEpoch = response.memberEpoch;
      this.consumerGroupJoined = true;
      this.lastReportedConsumerGroupTopicRegex = subscribedTopicRegex;
      if (response.assignment !== null) {
        if (!allowCallbacks) {
          this.pendingConsumerGroupAssignment = response.assignment.topicPartitions.map(({ topicId, partitions }) => ({
            topicId,
            partitions: [...partitions],
          }));
          this.needsRejoin = true;
          return;
        }
        await this.setConsumerGroupAssignment(response.assignment.topicPartitions);
      }
      const assignmentChanged = !consumerGroupAssignmentsEqual(
        previouslyReportedAssignment,
        this.consumerGroupAssignment,
      );
      this.needsRejoin = subscribedTopicNames !== this.subscribedTopics ||
        subscribedTopicRegex !== this.subscribedTopicRegex || assignmentChanged;
      if (this.consumerHeartbeatIntervalMs !== response.heartbeatIntervalMs || !this.heartbeatTimer) {
        this.consumerHeartbeatIntervalMs = response.heartbeatIntervalMs;
        this.startHeartbeats(this.consumerHeartbeatIntervalMs);
      }
      if (!this.needsRejoin) {
        return;
      }
    }
    throw new KafkaProtocolError('Consumer group assignment did not converge after five heartbeats');
  }

  private async requestConsumerGroupHeartbeat(
    request: Parameters<typeof encodeConsumerGroupHeartbeatRequest>[1],
  ) {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator();
    }
    const minimumVersion = request.subscribedTopicRegex === null ? 0 : 1;
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      this.currentCoordinator,
      consumerGroupHeartbeatApiKey,
      { minimum: minimumVersion, maximum: 1 },
      (version) => encodeConsumerGroupHeartbeatRequest(version, request),
    );
    return decodeConsumerGroupHeartbeatResponse(apiVersion, response.body);
  }

  private async refreshConsumerGroupAssignment(): Promise<void> {
    if (this.unresolvedConsumerGroupAssignment.length === 0) {
      return;
    }
    const metadata = await this.fetchSubscriptionMetadata();
    const topicsById = new Map(metadata.topics.flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.topicId, topic.name] as const]));
    const resolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    const unresolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    const addedPartitions: KafkaConsumerPartition[] = [];
    for (const topic of this.unresolvedConsumerGroupAssignment) {
      const name = topicsById.get(topic.topicId);
      if (name === undefined) {
        unresolvedTopics.push(topic);
        continue;
      }
      resolvedTopics.push(topic);
      for (const partition of topic.partitions) {
        addedPartitions.push({ topic: name, partition });
      }
    }
    this.unresolvedConsumerGroupAssignment = unresolvedTopics;
    this.consumerGroupAssignment = mergeConsumerGroupAssignments([
      ...this.consumerGroupAssignment,
      ...resolvedTopics,
    ]);
    const previouslyAssigned = this.currentAssignment;
    const assignedPartitions = deduplicateConsumerAssignments([
      ...this.currentAssignment,
      ...addedPartitions,
    ]);
    this.replaceConsumerGroupNameAssignment(assignedPartitions);
    const newlyAssigned = partitionDifference(assignedPartitions, previouslyAssigned);
    if (newlyAssigned.length > 0) {
      await this.notifyRebalanceListener('onPartitionsAssigned', newlyAssigned);
    }
  }

  private async setConsumerGroupAssignment(
    targetAssignment: readonly KafkaConsumerGroupTopicPartitions[],
  ): Promise<void> {
    if (targetAssignment.length === 0) {
      let callbackFailed = false;
      let callbackError: unknown;
      const previouslyAssigned = this.currentAssignment;
      if (previouslyAssigned.length > 0) {
        try {
          await this.notifyRebalanceListener('onPartitionsRevoked', previouslyAssigned);
        } catch (error) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      this.consumerGroupAssignment = [];
      this.unresolvedConsumerGroupAssignment = [];
      this.replaceConsumerGroupNameAssignment([]);
      try {
        await this.notifyRebalanceListener('onPartitionsAssigned', []);
      } catch (error) {
        if (!callbackFailed) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      if (callbackFailed) {
        throw callbackError;
      }
      return;
    }
    const metadata = await this.fetchSubscriptionMetadata();
    const topicsById = new Map(metadata.topics.flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.topicId, topic.name] as const]));
    const assignedPartitions: KafkaConsumerPartition[] = [];
    const resolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    const unresolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    for (const topic of targetAssignment) {
      const name = topicsById.get(topic.topicId);
      if (name === undefined) {
        unresolvedTopics.push({ topicId: topic.topicId, partitions: [...topic.partitions] });
        continue;
      }
      resolvedTopics.push({ topicId: topic.topicId, partitions: [...topic.partitions] });
      for (const partition of topic.partitions) {
        assignedPartitions.push({ topic: name, partition });
      }
    }
    const nextAssignment = deduplicateConsumerAssignments(assignedPartitions);
    const previouslyAssigned = this.currentAssignment;
    const revokedPartitions = partitionDifference(previouslyAssigned, nextAssignment);
    let callbackFailed = false;
    let callbackError: unknown;
    if (revokedPartitions.length > 0) {
      try {
        await this.notifyRebalanceListener('onPartitionsRevoked', revokedPartitions);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    this.consumerGroupAssignment = mergeConsumerGroupAssignments(resolvedTopics);
    this.unresolvedConsumerGroupAssignment = unresolvedTopics;
    this.replaceConsumerGroupNameAssignment(nextAssignment);
    try {
      await this.notifyRebalanceListener(
        'onPartitionsAssigned',
        partitionDifference(nextAssignment, previouslyAssigned),
      );
    } catch (error) {
      if (!callbackFailed) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    if (callbackFailed) {
      throw callbackError;
    }
  }

  private async fetchSubscriptionMetadata(): Promise<KafkaMetadata> {
    if (this.subscribedTopicRegex !== null) {
      return this.client.fetchMetadata();
    }
    const topics = [...new Set([
      ...this.subscribedTopics,
      ...this.currentAssignment.map(({ topic }) => topic),
    ])];
    return this.client.fetchMetadata(topics);
  }

  private replaceConsumerGroupNameAssignment(assignment: readonly KafkaConsumerPartition[]): void {
    if (!consumerAssignmentsEqual(this.currentAssignment, assignment)) {
      this.assignmentRevision += 1;
    }
    this.currentAssignment = assignment;
    const assignedKeys = new Set(assignment.map(({ topic, partition }) => partitionKey(topic, partition)));
    for (const key of this.positions.keys()) {
      if (!assignedKeys.has(key)) {
        this.positions.delete(key);
        this.positionLeaderEpochs.delete(key);
        this.seekRevisions.delete(key);
        this.abortedProducerOffsets.delete(key);
      }
    }
    for (const key of this.pausedPartitions) {
      if (!assignedKeys.has(key)) {
        this.pausedPartitions.delete(key);
      }
    }
  }

  private async drainPendingRebalanceCallbacks(): Promise<void> {
    const lostPartitions = this.pendingLostPartitions;
    this.pendingLostPartitions = [];
    if (lostPartitions.length > 0) {
      await this.notifyRebalanceListener('onPartitionsLost', lostPartitions);
    }
    const assignment = this.pendingConsumerGroupAssignment;
    this.pendingConsumerGroupAssignment = undefined;
    if (assignment !== undefined) {
      await this.setConsumerGroupAssignment(assignment);
      this.needsRejoin = true;
    }
  }

  private async notifyRebalanceListener(
    event: keyof KafkaConsumerRebalanceListener,
    partitions: readonly KafkaConsumerPartition[],
  ): Promise<void> {
    const callback = this.rebalanceListener?.[event];
    if (!callback) {
      return;
    }
    const snapshot = Object.freeze(partitions.map(({ topic, partition }) =>
      Object.freeze({ topic, partition })));
    this.rebalanceCallbackDepth += 1;
    if (event === 'onPartitionsLost') {
      this.lostCallbackDepth += 1;
    }
    try {
      await callback.call(this.rebalanceListener, snapshot);
    } finally {
      this.rebalanceCallbackDepth -= 1;
      if (event === 'onPartitionsLost') {
        this.lostCallbackDepth -= 1;
      }
    }
  }

  private async loseCurrentAssignment(allowCallbacks = true): Promise<void> {
    const previouslyAssigned = this.currentAssignment;
    let callbackFailed = false;
    let callbackError: unknown;
    if (previouslyAssigned.length > 0 && allowCallbacks) {
      try {
        await this.notifyRebalanceListener('onPartitionsLost', previouslyAssigned);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    } else if (previouslyAssigned.length > 0) {
      this.pendingLostPartitions = deduplicateConsumerAssignments([
        ...this.pendingLostPartitions,
        ...previouslyAssigned,
      ]);
    }
    this.assignmentRevision += 1;
    this.currentAssignment = [];
    this.positions.clear();
    this.positionLeaderEpochs.clear();
    this.seekRevisions.clear();
    this.pausedPartitions.clear();
    this.abortedProducerOffsets.clear();
    if (callbackFailed) {
      throw callbackError;
    }
  }

  private async resetConsumerGroupMembership(allowCallbacks = true): Promise<void> {
    const previouslyAssigned = this.currentAssignment;
    let callbackFailed = false;
    let callbackError: unknown;
    if (previouslyAssigned.length > 0 && allowCallbacks) {
      try {
        await this.notifyRebalanceListener('onPartitionsLost', previouslyAssigned);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    } else if (previouslyAssigned.length > 0) {
      this.pendingLostPartitions = deduplicateConsumerAssignments([
        ...this.pendingLostPartitions,
        ...previouslyAssigned,
      ]);
    }
    this.memberEpoch = 0;
    this.consumerGroupAssignment = [];
    this.unresolvedConsumerGroupAssignment = [];
    this.replaceConsumerGroupNameAssignment([]);
    this.needsRejoin = true;
    if (callbackFailed) {
      throw callbackError;
    }
  }

  private async leaveConsumerGroup(): Promise<void> {
    if (this.memberId.length === 0 || !this.consumerGroupJoined) {
      return;
    }
    const response = await this.requestConsumerGroupHeartbeat({
      groupId: this.groupId,
      memberId: this.memberId,
      memberEpoch: -1,
      instanceId: this.groupInstanceId,
      rackId: null,
      rebalanceTimeoutMs: -1,
      subscribedTopicNames: null,
      subscribedTopicRegex: null,
      serverAssignor: null,
      topicPartitions: null,
    });
    if (response.errorCode !== 0 && response.errorCode !== 25 && response.errorCode !== 69) {
      throw brokerError(response.errorCode, response.errorMessage ?? 'ConsumerGroupHeartbeat leave');
    }
    this.memberEpoch = 0;
    this.consumerGroupJoined = false;
  }

  private async findCoordinator(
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

  private async resolveTopicIds(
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

  private async loadPositions(retryUnknownTopicId = true, signal?: AbortSignal): Promise<void> {
    if (!this.currentCoordinator || this.currentAssignment.length === 0) {
      return;
    }
    const assignmentRevision = this.assignmentRevision;
    const assignedByTopic = groupAssignment(this.currentAssignment);
    const topicIds = await this.resolveTopicIds(assignedByTopic.map(({ topic }) => topic), signal);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    const canUseTopicIds = assignedByTopic.every(({ topic }) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      this.currentCoordinator,
      offsetFetchApiKey,
      {
        minimum: this.groupProtocol === 'consumer' ? 9 : 1,
        maximum: canUseTopicIds ? 10 : 9,
      },
      (version) => this.groupProtocol === 'consumer'
        ? encodeOffsetFetchRequest(version, {
          groups: [{
            groupId: this.groupId,
            memberId: this.memberId,
            memberEpoch: this.memberEpoch,
            topics: assignedByTopic.map((topic) => ({
              ...topic,
              ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
            })),
          }],
        })
        : encodeOffsetFetchRequest(version, {
          groupId: this.groupId,
          topics: assignedByTopic.map((topic) => ({
            ...topic,
            ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
          })),
      }),
      undefined,
      signal,
    );
    const offsets = decodeOffsetFetchResponse(apiVersion, response.body);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    let offsetTopics = offsets.topics;
    let groupErrorCode = offsets.errorCode;
    if (apiVersion >= 8) {
      const offsetGroup = offsets.groups?.find(({ groupId }) => groupId === this.groupId);
      if (!offsetGroup) {
        throw new KafkaProtocolError(`OffsetFetch response omitted group ${this.groupId}`);
      }
      offsetTopics = offsetGroup.topics;
      groupErrorCode = offsetGroup.errorCode;
    }
    if (groupErrorCode !== 0) {
      await this.handleCoordinatorError(groupErrorCode);
      throw brokerError(groupErrorCode, 'OffsetFetch');
    }
    const committedOffsets = new Map<string, { readonly offset: bigint; readonly leaderEpoch: number }>();
    for (const topic of offsetTopics) {
      const topicName = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
      if (topicName === undefined) {
        throw new KafkaProtocolError(`OffsetFetch response contains an unknown topic ID ${topic.topicId}`);
      }
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          if (partition.errorCode === unknownTopicId && apiVersion >= 10 && retryUnknownTopicId) {
            await waitForAbort(
              this.client.fetchMetadata(assignedByTopic.map(({ topic: name }) => name)),
              signal,
            );
            if (assignmentRevision !== this.assignmentRevision) {
              return;
            }
            return this.loadPositions(false, signal);
          }
          await this.handleCoordinatorError(partition.errorCode);
          throw brokerError(partition.errorCode, `OffsetFetch for ${topicName} partition ${partition.partitionIndex}`);
        }
        if (partition.committedOffset >= 0n) {
          committedOffsets.set(partitionKey(topicName, partition.partitionIndex), {
            offset: partition.committedOffset,
            leaderEpoch: partition.committedLeaderEpoch ?? -1,
          });
        }
      }
    }
    const topicsWithoutCommit: KafkaConsumerPartition[] = [];
    for (const assignment of this.currentAssignment) {
      const key = partitionKey(assignment.topic, assignment.partition);
      if (this.positions.has(key)) {
        continue;
      }
      const committedPosition = committedOffsets.get(key);
      if (committedPosition === undefined) {
        topicsWithoutCommit.push(assignment);
      } else {
        this.positions.set(key, committedPosition.offset);
        this.positionLeaderEpochs.set(key, committedPosition.leaderEpoch);
      }
    }
    if (topicsWithoutCommit.length > 0) {
      const resetPositions = await this.fetchResetPositions(topicsWithoutCommit, signal);
      if (assignmentRevision !== this.assignmentRevision) {
        return;
      }
      for (const [key, offset] of resetPositions) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
    }
  }

  private async fetchResetPositions(
    partitions: readonly KafkaConsumerPartition[],
    signal?: AbortSignal,
  ): Promise<Map<string, bigint>> {
    const metadata = await waitForAbort(
      this.client.fetchMetadata([...new Set(partitions.map(({ topic }) => topic))]),
      signal,
    );
    const topics = new Map(metadata.topics.map((topic) => [topic.name, topic]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const resetOffsets = await Promise.all(partitions.map(async (partition) => {
      const topic = topics.get(partition.topic);
      const partitionMetadata = topic?.partitions.find(({ partitionIndex }) =>
        partitionIndex === partition.partition);
      if (!partitionMetadata || partitionMetadata.leaderId < 0) {
        throw new KafkaBrokerError(5, `Kafka topic ${partition.topic} partition ${partition.partition} has no leader`, {
          topic: partition.topic,
          partition: partition.partition,
        });
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        broker,
        listOffsetsApiKey,
        { minimum: 1, maximum: 11 },
        (version) => encodeListOffsetsRequest(version, {
          replicaId: -1,
          isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
          timeoutMs: 30_000,
          topics: [{
            name: partition.topic,
            partitions: [{
              partitionIndex: partition.partition,
              currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
              timestamp: this.autoOffsetReset === 'earliest' ? -2n : -1n,
            }],
          }],
        }),
        undefined,
        signal,
      );
      const topicsResponse = decodeListOffsetsResponse(apiVersion, response.body).topics;
      const offsetResponse = topicsResponse.find(({ name }) => name === partition.topic)
        ?.partitions.find(({ partitionIndex }) => partitionIndex === partition.partition);
      if (!offsetResponse) {
        throw new KafkaProtocolError(
          `ListOffsets response omitted ${partition.topic} partition ${partition.partition}`,
        );
      }
      if (offsetResponse.errorCode !== 0) {
        throw brokerError(
          offsetResponse.errorCode,
          `ListOffsets for ${partition.topic} partition ${partition.partition}`,
        );
      }
      return [
        partitionKey(partition.topic, partition.partition),
        offsetResponse.offset < 0n ? 0n : offsetResponse.offset,
      ] as const;
    }));
    return new Map(resetOffsets);
  }

  private async fetchAssignedPartitions(signal?: AbortSignal): Promise<readonly KafkaConsumerRecord[]> {
    try {
      return await this.fetchAssignedPartitionsWithCurrentMetadata(signal);
    } catch (cause) {
      throwIfAborted(signal);
      if (!(cause instanceof KafkaTransportError) &&
        (!(cause instanceof KafkaBrokerError) || !retriableFetchErrorCodes.has(cause.errorCode))) {
        throw cause;
      }
      await waitForAbort(
        this.client.fetchMetadata([...new Set(this.currentAssignment.map(({ topic }) => topic))]),
        signal,
      );
      return this.fetchAssignedPartitionsWithCurrentMetadata(signal);
    }
  }

  private async fetchAssignedPartitionsWithCurrentMetadata(signal?: AbortSignal): Promise<readonly KafkaConsumerRecord[]> {
    const activeAssignment = this.currentAssignment.filter(({ topic, partition }) =>
      !this.pausedPartitions.has(partitionKey(topic, partition)));
    if (activeAssignment.length === 0) {
      return [];
    }
    const assignmentRevision = this.assignmentRevision;
    const metadata = this.client.metadataSnapshot;
    if (!metadata) {
      throw new KafkaTransportError('Kafka metadata is unavailable to the consumer');
    }
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const metadataTopics = new Map(metadata.topics
      .filter((topic): topic is typeof topic & { readonly name: string } => topic.name !== null)
      .map((topic) => [topic.name, topic]));
    const partitionsByBroker = new Map<number, {
      broker: KafkaBroker;
      partitions: AssignedFetchPartition[];
    }>();
    const seekRevisionsAtFetch = new Map<string, number>();
    for (const partition of activeAssignment) {
      const metadataTopic = metadataTopics.get(partition.topic);
      const partitionMetadata = metadataTopic?.partitions.find(({ partitionIndex }) =>
        partitionIndex === partition.partition);
      if (!partitionMetadata || partitionMetadata.leaderId < 0) {
        throw new KafkaBrokerError(5, `Kafka topic ${partition.topic} partition ${partition.partition} has no leader`, {
          topic: partition.topic,
          partition: partition.partition,
        });
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const key = partitionKey(partition.topic, partition.partition);
      const fetchOffset = this.positions.get(key);
      if (fetchOffset === undefined) {
        throw new KafkaProtocolError(`Kafka consumer has no position for ${partition.topic} partition ${partition.partition}`);
      }
      seekRevisionsAtFetch.set(key, this.seekRevisions.get(key) ?? 0);
      const entry = partitionsByBroker.get(broker.nodeId) ?? { broker, partitions: [] };
      entry.partitions.push({
        topic: partition.topic,
        partition: partition.partition,
        fetchOffset,
        currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
        lastFetchedEpoch: this.positionLeaderEpochs.get(key) ?? -1,
      });
      partitionsByBroker.set(broker.nodeId, entry);
    }

    const results = await Promise.all([...partitionsByBroker.values()].map(async ({ broker, partitions }) => {
      const topics = groupAssignedFetchPartitions(partitions);
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        broker,
        fetchApiKey,
        { minimum: 4, maximum: 18 },
        (version) => encodeFetchRequest(version, {
          maxWaitMs: this.fetchMaxWaitMs,
          minBytes: this.fetchMinBytes,
          maxBytes: this.fetchMaxBytes,
          isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
          clusterId: metadata.clusterId ?? null,
          topics: topics.map((topic) => {
            const topicMetadata = metadataTopics.get(topic.topic);
            return {
              name: topic.topic,
              ...(topicMetadata?.topicId === undefined ? {} : { topicId: topicMetadata.topicId }),
              partitions: topic.partitions.map((partition) => ({
                partitionIndex: partition.partition,
                currentLeaderEpoch: partition.currentLeaderEpoch,
                fetchOffset: partition.fetchOffset,
                lastFetchedEpoch: partition.lastFetchedEpoch,
                maxBytes: this.partitionFetchMaxBytes,
              })),
            };
          }),
        }),
        undefined,
        signal,
      );
      const decoded = decodeFetchResponse(apiVersion, response.body);
      if (decoded.errorCode !== 0) {
        throw brokerError(decoded.errorCode, 'Fetch');
      }
      const responseRecords: KafkaConsumerRecord[] = [];
      const nextOffsets = new Map<string, bigint>();
      const nextLeaderEpochs = new Map<string, number>();
      const resetPartitions: KafkaConsumerPartition[] = [];
      for (const requested of partitions) {
        const topicId = metadataTopics.get(requested.topic)?.topicId;
        const topicResponse = decoded.topics.find(({ name, topicId: responseTopicId }) =>
          name === requested.topic || (topicId !== undefined && responseTopicId === topicId));
        const partitionResponse = topicResponse?.partitions.find(({ partitionIndex }) =>
          partitionIndex === requested.partition);
        if (!partitionResponse) {
          throw new KafkaProtocolError(
            `Fetch response omitted ${requested.topic} partition ${requested.partition}`,
          );
        }
        const requestedKey = partitionKey(requested.topic, requested.partition);
        if ((this.seekRevisions.get(requestedKey) ?? 0) !== seekRevisionsAtFetch.get(requestedKey)) {
          continue;
        }
        if (partitionResponse.errorCode === 1) {
          resetPartitions.push({ topic: requested.topic, partition: requested.partition });
          continue;
        }
        if (partitionResponse.errorCode !== 0) {
          throw brokerError(
            partitionResponse.errorCode,
            `Fetch for ${requested.topic} partition ${requested.partition}`,
          );
        }
        if (partitionResponse.divergingEpoch) {
          const key = partitionKey(requested.topic, requested.partition);
          nextOffsets.set(key, partitionResponse.divergingEpoch.endOffset);
          nextLeaderEpochs.set(key, partitionResponse.divergingEpoch.epoch);
          continue;
        }
        if (!partitionResponse.records) {
          continue;
        }
        const decodedRecords = decodeRecordSetWithPosition(partitionResponse.records, {
          allowIncompleteLastBatch: true,
        });
        const partitionKeyValue = partitionKey(requested.topic, requested.partition);
        const pendingAborted = [...(partitionResponse.abortedTransactions ?? [])]
          .sort((left, right) => left.firstOffset < right.firstOffset ? -1 :
            left.firstOffset > right.firstOffset ? 1 : 0);
        const abortedProducerOffsets = this.abortedProducerOffsets.get(partitionKeyValue) ?? new Map();
        let nextAborted = 0;
        let nextRecord = 0;
        for (const batch of decodedRecords.batches) {
          while (nextAborted < pendingAborted.length) {
            const aborted = pendingAborted[nextAborted];
            if (!aborted || aborted.firstOffset > batch.baseOffset) {
              break;
            }
            abortedProducerOffsets.set(aborted.producerId, aborted.firstOffset);
            nextAborted += 1;
          }
          const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n;
          const abortedFirstOffset = abortedProducerOffsets.get(batch.producerId);
          const isAborted = batch.isTransactional && abortedFirstOffset !== undefined &&
            batch.baseOffset >= abortedFirstOffset;
          if (batch.isControlBatch) {
            if (batch.controlRecordType === 0) {
              const firstOffset = abortedProducerOffsets.get(batch.producerId);
              if (firstOffset !== undefined && batch.baseOffset >= firstOffset) {
                abortedProducerOffsets.delete(batch.producerId);
              }
            }
            continue;
          }
          if (this.isolationLevel === 'read_committed' && isAborted) {
            while (nextRecord < decodedRecords.records.length) {
              const record = decodedRecords.records[nextRecord];
              if (!record || record.offset >= batchEndOffset) {
                break;
              }
              nextRecord += 1;
            }
            continue;
          }
          while (nextRecord < decodedRecords.records.length) {
            const record = decodedRecords.records[nextRecord];
            if (!record) {
              nextRecord += 1;
              continue;
            }
            if (record.offset < batch.baseOffset) {
              nextRecord += 1;
              continue;
            }
            if (record.offset >= batchEndOffset) {
              break;
            }
            nextRecord += 1;
            if (record.offset < requested.fetchOffset) {
              continue;
            }
            responseRecords.push({
              topic: requested.topic,
              partition: requested.partition,
              offset: record.offset,
              leaderEpoch: batch.leaderEpoch,
              timestamp: record.timestamp,
              key: record.key,
              value: record.value,
              headers: record.headers,
            });
          }
        }
        if (pendingAborted.length > nextAborted) {
          for (; nextAborted < pendingAborted.length; nextAborted += 1) {
            const aborted = pendingAborted[nextAborted];
            if (aborted) {
              abortedProducerOffsets.set(aborted.producerId, aborted.firstOffset);
            }
          }
        }
        if (abortedProducerOffsets.size > 0) {
          this.abortedProducerOffsets.set(partitionKeyValue, abortedProducerOffsets);
        } else {
          this.abortedProducerOffsets.delete(partitionKeyValue);
        }
        const nextOffset = decodedRecords.nextOffset ?? requested.fetchOffset;
        if (nextOffset > requested.fetchOffset) {
          const key = partitionKey(requested.topic, requested.partition);
          nextOffsets.set(key, nextOffset);
          let latestBatch: typeof decodedRecords.batches[number] | undefined;
          let latestBatchEndOffset = requested.fetchOffset;
          for (const batch of decodedRecords.batches) {
            const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n;
            if (batchEndOffset > latestBatchEndOffset) {
              latestBatch = batch;
              latestBatchEndOffset = batchEndOffset;
            }
          }
          if (latestBatch) {
            nextLeaderEpochs.set(key, latestBatch.leaderEpoch);
          }
        }
      }
      return { records: responseRecords, nextOffsets, nextLeaderEpochs, resetPartitions };
    }));
    if (assignmentRevision !== this.assignmentRevision) {
      return [];
    }

    const resetPartitions = results.flatMap(({ resetPartitions: reset }) => reset);
    const resetOffsets = resetPartitions.length > 0
      ? await this.fetchResetPositions(resetPartitions, signal)
      : new Map<string, bigint>();
    if (assignmentRevision !== this.assignmentRevision) {
      return [];
    }
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    for (const [key, offset] of resetOffsets) {
      if (assignedKeys.has(key) &&
        (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
    }
    for (const result of results) {
      for (const [key, offset] of result.nextOffsets) {
        if (assignedKeys.has(key) &&
          (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
          this.positions.set(key, offset);
        }
      }
      for (const [key, leaderEpoch] of result.nextLeaderEpochs) {
        if (assignedKeys.has(key) &&
          (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
          this.positionLeaderEpochs.set(key, leaderEpoch);
        }
      }
    }
    return results.flatMap(({ records }) => records)
      .filter(({ topic, partition }) => {
        const key = partitionKey(topic, partition);
        return assignedKeys.has(key) &&
          (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key);
      })
      .sort((left, right) => left.topic.localeCompare(right.topic) ||
        left.partition - right.partition || (left.offset < right.offset ? -1 : left.offset > right.offset ? 1 : 0));
  }

  private startHeartbeats(intervalMs = this.heartbeatIntervalMs): void {
    this.stopHeartbeats();
    if (this.closed || this.closing) {
      return;
    }
    this.heartbeatTimer = setInterval(() => {
      if (this.closed || this.closing) {
        return;
      }
      if (!this.heartbeatTask && this.pendingConsumerGroupAssignment === undefined) {
        void this.runHeartbeatNow(false);
      }
    }, intervalMs);
  }

  private runHeartbeatNow(allowCallbacks = true): Promise<void> {
    if (this.heartbeatTask) {
      return this.heartbeatTask;
    }
    const heartbeat = this.groupProtocol === 'consumer'
      ? this.runConsumerGroupHeartbeats(allowCallbacks)
      : this.sendHeartbeat(allowCallbacks);
    const task = heartbeat.catch((cause: unknown) => {
      this.heartbeatError = cause instanceof Error
        ? cause
        : new KafkaTransportError('Kafka consumer heartbeat failed', { cause });
      this.needsRejoin = true;
    }).finally(() => {
      if (this.heartbeatTask === task) {
        this.heartbeatTask = undefined;
      }
    });
    this.heartbeatTask = task;
    return task;
  }

  private async synchronizeConsumerGroup(signal?: AbortSignal): Promise<void> {
    await waitForAbort(this.runHeartbeatNow(true), signal);
    throwIfAborted(signal);
    if (this.heartbeatError) {
      const error = this.heartbeatError;
      this.heartbeatError = undefined;
      throw error;
    }
  }

  private stopHeartbeats(): void {
    if (this.heartbeatTimer !== undefined) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
  }

  private async sendHeartbeat(allowCallbacks = true): Promise<void> {
    if (!this.currentCoordinator || this.memberId.length === 0 || this.generationId < 0 || this.closed) {
      return;
    }
    try {
      let errorCode: number;
      if (this.groupInstanceId === null) {
        const response = await this.requestBroker(
          this.currentCoordinator,
          heartbeatApiKey,
          { minimum: 0, maximum: 0 },
          encodeHeartbeatRequestV0({
            groupId: this.groupId,
            generationId: this.generationId,
            memberId: this.memberId,
          }),
        );
        errorCode = decodeHeartbeatResponseV0(response.body);
      } else {
        const { response, apiVersion } = await this.requestBrokerWithVersion(
          this.currentCoordinator,
          heartbeatApiKey,
          { minimum: 3, maximum: 4 },
          (version) => encodeHeartbeatRequest(version, {
            groupId: this.groupId,
            generationId: this.generationId,
            memberId: this.memberId,
            groupInstanceId: this.groupInstanceId,
          }),
        );
        errorCode = decodeHeartbeatResponse(apiVersion, response.body).errorCode;
      }
      if (errorCode === 0) {
        return;
      }
      if (errorCode === 27) {
        this.needsRejoin = true;
        return;
      }
      if (errorCode === 22 || errorCode === 25) {
        await this.handleCoordinatorError(errorCode, allowCallbacks);
        return;
      }
      if (errorCode === 82 && this.groupInstanceId !== null) {
        this.memberId = '';
        this.generationId = -1;
        this.needsRejoin = false;
        await this.loseCurrentAssignment(allowCallbacks);
        this.heartbeatError = brokerError(errorCode, 'Heartbeat');
        return;
      }
      if (coordinatorErrorCodes.has(errorCode)) {
        this.currentCoordinator = undefined;
        this.needsRejoin = true;
        return;
      }
      this.heartbeatError = brokerError(errorCode, 'Heartbeat');
    } catch (cause) {
      this.heartbeatError = cause instanceof Error
        ? cause
        : new KafkaTransportError('Kafka consumer heartbeat failed', { cause });
      this.needsRejoin = true;
    }
  }

  private async handleCoordinatorError(errorCode: number, allowCallbacks = true): Promise<void> {
    if (this.groupProtocol === 'consumer') {
      if (coordinatorErrorCodes.has(errorCode)) {
        this.currentCoordinator = undefined;
        this.needsRejoin = true;
      } else if ([25, 69, 110].includes(errorCode)) {
        await this.resetConsumerGroupMembership(allowCallbacks);
      } else if (errorCode === 113) {
        this.needsRejoin = true;
      }
      return;
    }
    if (coordinatorErrorCodes.has(errorCode)) {
      this.currentCoordinator = undefined;
      this.needsRejoin = true;
    } else if (errorCode === 22 || errorCode === 25) {
      this.memberId = '';
      this.generationId = -1;
      this.needsRejoin = true;
      await this.loseCurrentAssignment(allowCallbacks);
    } else if (errorCode === 82 && this.groupInstanceId !== null) {
      this.memberId = '';
      this.generationId = -1;
      this.needsRejoin = false;
      await this.loseCurrentAssignment(allowCallbacks);
    } else if (errorCode === 27) {
      this.needsRejoin = true;
    }
  }

  private requestBroker(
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

  private requestBrokerWithVersion(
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

  private async requestCoordinator(apiKey: number, version: number, body: Uint8Array) {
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

  private async requestCoordinatorWithVersion(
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

  private assertOpen(): void {
    if (this.closed || (this.closing && this.rebalanceCallbackDepth === 0)) {
      throw new KafkaTransportError('Kafka consumer is closed');
    }
  }
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted');
  }
}

function waitForAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return operation;
  }
  if (signal.aborted) {
    void operation.catch(() => undefined);
    return Promise.reject(signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted'));
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then((value) => {
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, (cause: unknown) => {
      signal.removeEventListener('abort', onAbort);
      reject(cause);
    });
  });
}

function positiveOption(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a positive INT32`);
  }
  return value;
}

function optionalNonEmptyString(value: string | undefined, name: string): string | null {
  if (value === undefined) {
    return null;
  }
  if (value.length === 0) {
    throw new KafkaProtocolError(`${name} must not be empty`);
  }
  return value;
}

function nonNegativeOption(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a non-negative INT32`);
  }
  return value;
}

function partitionKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function validateConsumerPartitionKey(partition: KafkaConsumerPartition): string {
  if (typeof partition !== 'object' || partition === null || Array.isArray(partition) ||
    typeof partition.topic !== 'string' || partition.topic.length === 0) {
    throw new KafkaProtocolError('Kafka consumer partition topic must be a non-empty string');
  }
  if (!Number.isSafeInteger(partition.partition) || partition.partition < 0 ||
    partition.partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka consumer partition index must be a non-negative INT32');
  }
  return partitionKey(partition.topic, partition.partition);
}

function partitionDifference(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): KafkaConsumerPartition[] {
  const rightKeys = new Set(right.map(({ topic, partition }) => partitionKey(topic, partition)));
  return left.filter(({ topic, partition }) => !rightKeys.has(partitionKey(topic, partition)));
}

function groupAssignment(assignment: readonly KafkaConsumerPartition[]): KafkaTopicPartitions[] {
  const groups = new Map<string, number[]>();
  for (const partition of assignment) {
    const partitions = groups.get(partition.topic) ?? [];
    partitions.push(partition.partition);
    groups.set(partition.topic, partitions);
  }
  return [...groups.entries()].map(([topic, partitions]) => ({
    topic,
    partitions: partitions.sort((left, right) => left - right),
  }));
}

function consumerGroupAssignmentsEqual(
  left: readonly KafkaConsumerGroupTopicPartitions[],
  right: readonly KafkaConsumerGroupTopicPartitions[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const normalize = (assignment: readonly KafkaConsumerGroupTopicPartitions[]) => assignment
    .map(({ topicId, partitions }) => ({
      topicId,
      partitions: [...partitions].sort((a, b) => a - b),
    }))
    .sort((a, b) => a.topicId.localeCompare(b.topicId));
  const normalizedLeft = normalize(left);
  const normalizedRight = normalize(right);
  return normalizedLeft.every((topic, index) => {
    const other = normalizedRight[index];
    return other !== undefined && topic.topicId === other.topicId &&
      topic.partitions.length === other.partitions.length &&
      topic.partitions.every((partition, partitionIndex) => partition === other.partitions[partitionIndex]);
  });
}

function mergeConsumerGroupAssignments(
  assignments: readonly KafkaConsumerGroupTopicPartitions[],
): KafkaConsumerGroupTopicPartitions[] {
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const { topicId, partitions } of assignments) {
    const topicPartitions = partitionsByTopic.get(topicId) ?? new Set<number>();
    for (const partition of partitions) {
      topicPartitions.add(partition);
    }
    partitionsByTopic.set(topicId, topicPartitions);
  }
  return [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([topicId, partitions]) => ({
      topicId,
      partitions: [...partitions].sort((left, right) => left - right),
    }));
}

function deduplicateConsumerAssignments(
  assignments: readonly KafkaConsumerPartition[],
): KafkaConsumerPartition[] {
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const { topic, partition } of assignments) {
    const topicPartitions = partitionsByTopic.get(topic) ?? new Set<number>();
    topicPartitions.add(partition);
    partitionsByTopic.set(topic, topicPartitions);
  }
  return [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .flatMap(([topic, partitions]) => [...partitions]
      .sort((left, right) => left - right)
      .map((partition) => ({ topic, partition })));
}

function consumerAssignmentsEqual(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const normalize = (assignment: readonly KafkaConsumerPartition[]) => assignment
    .map(({ topic, partition }) => ({ topic, partition }))
    .sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
  const normalizedLeft = normalize(left);
  const normalizedRight = normalize(right);
  return normalizedLeft.every((partition, index) => {
    const other = normalizedRight[index];
    return other !== undefined && partition.topic === other.topic && partition.partition === other.partition;
  });
}

function groupAssignedFetchPartitions(
  partitions: readonly AssignedFetchPartition[],
): Array<{ topic: string; partitions: AssignedFetchPartition[] }> {
  const groups = new Map<string, AssignedFetchPartition[]>();
  for (const partition of partitions) {
    const entries = groups.get(partition.topic) ?? [];
    entries.push(partition);
    groups.set(partition.topic, entries);
  }
  return [...groups.entries()].map(([topic, topicPartitions]) => ({
    topic,
    partitions: topicPartitions.sort((left, right) => left.partition - right.partition),
  }));
}

function assignRangePartitions(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
): Map<string, KafkaTopicPartitions[]> {
  const assignments = new Map<string, Map<string, number[]>>();
  for (const memberId of subscriptions.keys()) {
    assignments.set(memberId, new Map());
  }
  const subscribedTopics = [...new Set([...subscriptions.values()].flat())].sort();
  for (const topicName of subscribedTopics) {
    const consumers = [...subscriptions.entries()]
      .filter(([, topics]) => topics.includes(topicName))
      .map(([memberId]) => memberId)
      .sort();
    const topic = metadata.topics.find((candidate) =>
      candidate.name === topicName && candidate.errorCode === 0);
    if (!topic || topic.partitions.length === 0 || consumers.length === 0) {
      continue;
    }
    const partitions = topic.partitions
      .map(({ partitionIndex }) => partitionIndex)
      .sort((left, right) => left - right);
    const perConsumer = Math.floor(partitions.length / consumers.length);
    const remainder = partitions.length % consumers.length;
    let start = 0;
    consumers.forEach((memberId, index) => {
      const count = perConsumer + (index < remainder ? 1 : 0);
      const assigned = partitions.slice(start, start + count);
      start += count;
      if (assigned.length > 0) {
        assignments.get(memberId)?.set(topicName, assigned);
      }
    });
  }
  return new Map([...assignments.entries()].map(([memberId, topics]) => [
    memberId,
    [...topics.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([topic, partitions]) => ({
      topic,
      partitions,
    })),
  ]));
}

