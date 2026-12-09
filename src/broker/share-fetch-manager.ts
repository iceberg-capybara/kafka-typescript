import { KafkaProtocolError } from '../errors.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import type {
  KafkaShareAcknowledgePartitionResponse,
  KafkaShareAcknowledgeRequest,
  KafkaShareAcknowledgeResponse,
  KafkaShareAcknowledgeType,
  KafkaShareFetchPartitionResponse,
  KafkaShareFetchRequest,
  KafkaShareFetchResponse,
  KafkaShareNodeEndpoint,
} from '../protocol/share.js';
import type { KafkaShareStateRpcBatch } from '../protocol/share-state.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaShareCoordinatorAddress, KafkaSharePartitionIdentity } from './share-state-manager.js';
import { KafkaShareStateClient } from './share-state-client.js';

const unknownTopicOrPartition = 3;
const leaderNotAvailable = 5;
const notLeaderOrFollower = 6;
const coordinatorNotAvailable = 15;
const topicAuthorizationFailed = 29;
const invalidRequest = 42;
const messageTooLarge = 10;
const unknownTopicId = 100;
const invalidRecordState = 121;
const shareSessionNotFound = 122;
const invalidShareSessionEpoch = 123;
const shareSessionLimitReached = 133;
const initialSessionEpoch = 0;
const finalSessionEpoch = -1;
const defaultAcquisitionLockTimeoutMs = 30_000;
const defaultDeliveryCountLimit = 5;
const defaultMaximumInFlightRecords = 2_000;
const maximumShareSessions = 2_000;

interface ShareSessionPartition {
  readonly topicId: string;
  readonly partitionIndex: number;
}

interface ShareSession {
  readonly groupId: string;
  readonly memberId: string;
  readonly connectionId: string;
  readonly partitions: Map<string, ShareSessionPartition>;
  epoch: number;
}

interface ShareRecordLock {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly deliveryCount: number;
  readonly memberId: string;
  expiresAt: number;
}

interface SharePartitionRuntime {
  readonly identity: KafkaSharePartitionIdentity;
  readonly locks: ShareRecordLock[];
  leaderEpoch: number;
  stateEpoch: number;
  startOffset: bigint;
  deliveryCompleteCount: number;
  stateBatches: KafkaShareStateRpcBatch[];
  nextOffset: bigint;
}

interface SharePartitionLookup {
  readonly topicName: string;
  readonly metadata: KafkaTopicPartitionMetadata;
  readonly log: KafkaPartitionLog;
}

interface PartitionOutcome {
  readonly response: KafkaShareFetchPartitionResponse;
  readonly acquiredCount: number;
}

interface KafkaShareFetchResponseBudget {
  readonly maxFirstBatchBytes: number;
  readonly reserve: () => Promise<void>;
  readonly release: () => void;
}

interface AckOutcome {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly currentLeader: { readonly leaderId: number; readonly leaderEpoch: number };
}

interface AcknowledgementRange {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly acknowledgeType: KafkaShareAcknowledgeType;
}

interface LockedRange extends ShareRecordLock {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
}

export class KafkaShareFetchManager {
  private readonly sessions = new Map<string, ShareSession>();
  private readonly partitions = new Map<string, SharePartitionRuntime>();
  private readonly partitionKeysByGroup = new Map<string, Set<string>>();
  private readonly partitionTails = new Map<string, Promise<void>>();
  private readonly shareStateWaiters = new Set<() => void>();
  private shareStateGeneration = 0;

  constructor(
    private readonly nodeId: number,
    private readonly logManager: KafkaLogManager,
    private readonly stateClient: () => KafkaShareStateClient,
    private readonly brokers: () => readonly KafkaShareCoordinatorAddress[],
    private readonly recordLockDurationMs = defaultAcquisitionLockTimeoutMs,
    private readonly deliveryCountLimit = defaultDeliveryCountLimit,
    private readonly maximumInFlightRecords = defaultMaximumInFlightRecords,
  ) {}

  async fetch(
    apiVersion: number,
    request: KafkaShareFetchRequest,
    connectionId: string,
    signal: AbortSignal,
    isTopicAuthorized: (topicId: string) => boolean = () => true,
    responseBudget?: KafkaShareFetchResponseBudget,
  ): Promise<KafkaShareFetchResponse | null> {
    const requestError = this.validateFetchRequest(apiVersion, request);
    if (requestError !== 0) {
      return this.emptyFetchResponse(apiVersion, requestError, this.errorMessage(requestError));
    }
    const groupId = request.groupId;
    const memberId = request.memberId;
    if (groupId === null || memberId === null) {
      return this.emptyFetchResponse(apiVersion, invalidRequest, 'A group ID and member ID are required.');
    }
    const hasAcknowledgements = request.topics.some((topic) =>
      topic.partitions.some((partition) => partition.acknowledgementBatches.length > 0));
    const sessionResult = await this.updateFetchSession(groupId, memberId, connectionId, request, hasAcknowledgements);
    if (sessionResult.errorCode !== 0) {
      return this.emptyFetchResponse(
        apiVersion,
        sessionResult.errorCode,
        this.errorMessage(sessionResult.errorCode),
      );
    }
    const session = sessionResult.session;
    if (!session) {
      return this.emptyFetchResponse(apiVersion, 0, null);
    }

    const acknowledgeResults = new Map<string, AckOutcome>();
    for (const topic of request.topics) {
      for (const partition of topic.partitions) {
        if (partition.acknowledgementBatches.length === 0) {
          continue;
        }
        const key = sharePartitionKey(topic.topicId, partition.partitionIndex);
        if (!isTopicAuthorized(topic.topicId)) {
          acknowledgeResults.set(key, {
            partitionIndex: partition.partitionIndex,
            errorCode: topicAuthorizationFailed,
            errorMessage: 'The authenticated principal is not authorized to read this topic.',
            currentLeader: noLeader(),
          });
          continue;
        }
        acknowledgeResults.set(key, await this.acknowledgePartition(
          { groupId, topicId: topic.topicId, partition: partition.partitionIndex },
          memberId,
          partition.acknowledgementBatches,
          apiVersion,
          false,
        ));
      }
    }

    if (sessionResult.isFinal) {
      await this.releaseSession(session);
      return this.emptyFetchResponse(apiVersion, 0, null);
    }

    const responses = new Map<string, KafkaShareFetchPartitionResponse>();
    let responseReservationHeld = false;
    const fetchOneRound = async (): Promise<void> => {
      for (const partition of session.partitions.values()) {
        if (signal.aborted) {
          return;
        }
        const key = sharePartitionKey(partition.topicId, partition.partitionIndex);
        const prior = responses.get(key);
        if (!isTopicAuthorized(partition.topicId)) {
          responses.set(key, emptyPartition(
            partition.partitionIndex,
            noLeader(),
            acknowledgeResults.get(key),
            topicAuthorizationFailed,
          ));
          continue;
        }
        const remainingBytes = Math.max(0, request.maxBytes - responseBytes(responses));
        if (prior && prior.errorCode !== 0) {
          continue;
        }
        const ack = acknowledgeResults.get(key);
        if (request.isRenewAck === true || request.maxRecords === 0 || remainingBytes === 0) {
          const metadata = this.partitionMetadata(partition.topicId, partition.partitionIndex);
          const currentLeader = metadata ? this.currentLeader(metadata) : noLeader();
          responses.set(key, prior
            ? mergeFetchPartitionResponses(prior, emptyPartition(partition.partitionIndex, currentLeader, ack))
            : emptyPartition(partition.partitionIndex, currentLeader, ack));
          continue;
        }
        const remainingRecords = request.maxRecords === 0x7fff_ffff
          ? request.maxRecords
          : Math.max(0, request.maxRecords - (prior?.acquiredRecords.reduce(
            (total, record) => total + Number(record.lastOffset - record.firstOffset + 1n),
            0,
          ) ?? 0));
        if (remainingRecords === 0) {
          if (!prior) {
            const metadata = this.partitionMetadata(partition.topicId, partition.partitionIndex);
            responses.set(key, emptyPartition(
              partition.partitionIndex,
              metadata ? this.currentLeader(metadata) : noLeader(),
              ack,
            ));
          }
          continue;
        }
        if (responseBudget && !responseReservationHeld) {
          await responseBudget.reserve();
          responseReservationHeld = true;
        }
        const outcome = await this.fetchPartition(
          { groupId, topicId: partition.topicId, partition: partition.partitionIndex },
          memberId,
          remainingBytes,
          remainingRecords,
          request.batchSize,
          request.shareAcquireMode ?? 0,
          responseBudget?.maxFirstBatchBytes,
        );
        const response = {
          ...outcome.response,
          acknowledgeErrorCode: ack?.errorCode ?? prior?.acknowledgeErrorCode ?? 0,
          acknowledgeErrorMessage: ack?.errorMessage ?? prior?.acknowledgeErrorMessage ?? null,
        };
        responses.set(key, prior ? mergeFetchPartitionResponses(prior, response) : response);
      }
    };

    let logGeneration = this.logManager.dataGeneration;
    let shareStateGeneration = this.shareStateGeneration;
    await fetchOneRound();
    if (responseBytes(responses) === 0 && responseReservationHeld) {
      responseBudget?.release();
      responseReservationHeld = false;
    }
    const deadline = Date.now() + request.maxWaitMs;
    while (!signal.aborted && request.minBytes > 0 && Date.now() < deadline &&
      responseBytes(responses) < request.minBytes &&
      ![...responses.values()].every((response) => response.errorCode !== 0)) {
      const remainingWaitMs = deadline - Date.now();
      const nextLockExpiry = this.nextLockExpiry(session);
      const lockWaitMs = nextLockExpiry === undefined
        ? remainingWaitMs
        : Math.max(1, nextLockExpiry - Date.now());
      await this.waitForFetchChange(
        logGeneration,
        shareStateGeneration,
        Math.min(remainingWaitMs, lockWaitMs),
        signal,
      );
      if (signal.aborted || Date.now() >= deadline) {
        break;
      }
      logGeneration = this.logManager.dataGeneration;
      shareStateGeneration = this.shareStateGeneration;
      await fetchOneRound();
      if (responseBytes(responses) === 0 && responseReservationHeld) {
        responseBudget?.release();
        responseReservationHeld = false;
      }
    }
    if (signal.aborted) {
      return null;
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      acquisitionLockTimeoutMs: this.recordLockDurationMs,
      responses: groupFetchResponses(session.partitions, responses),
      nodeEndpoints: this.nodeEndpoints(responses.values()),
    };
  }

  async acknowledge(
    apiVersion: number,
    request: KafkaShareAcknowledgeRequest,
    isTopicAuthorized: (topicId: string) => boolean = () => true,
  ): Promise<KafkaShareAcknowledgeResponse> {
    if (request.groupId === null || request.groupId.length === 0 ||
      request.memberId === null || request.memberId.length === 0) {
      return this.emptyAcknowledgeResponse(apiVersion, invalidRequest, 'A group ID and member ID are required.');
    }
    const sessionResult = this.updateAcknowledgeSession(request.groupId, request.memberId, request.shareSessionEpoch);
    if (sessionResult.errorCode !== 0 || !sessionResult.session) {
      return this.emptyAcknowledgeResponse(
        apiVersion,
        sessionResult.errorCode,
        this.errorMessage(sessionResult.errorCode),
      );
    }
    const results: Array<{ readonly topicId: string; readonly outcome: AckOutcome }> = [];
    for (const topic of request.topics) {
      for (const partition of topic.partitions) {
        results.push({
          topicId: topic.topicId,
          outcome: isTopicAuthorized(topic.topicId)
            ? await this.acknowledgePartition(
              { groupId: request.groupId, topicId: topic.topicId, partition: partition.partitionIndex },
              request.memberId,
              partition.acknowledgementBatches,
              apiVersion,
              request.isRenewAck ?? false,
            )
            : {
              partitionIndex: partition.partitionIndex,
              errorCode: topicAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized to read this topic.',
              currentLeader: noLeader(),
            },
        });
      }
    }
    if (request.shareSessionEpoch === finalSessionEpoch) {
      await this.releaseSession(sessionResult.session);
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      acquisitionLockTimeoutMs: this.recordLockDurationMs,
      responses: groupAcknowledgeResponses(results),
      nodeEndpoints: this.nodeEndpointsFromLeaders(results.map(({ outcome }) => outcome.currentLeader)),
    };
  }

  async connectionClosed(connectionId: string): Promise<void> {
    const sessions = [...this.sessions.values()].filter((session) => session.connectionId === connectionId);
    await Promise.all(sessions.map(async (session) => this.releaseSession(session).catch(() => undefined)));
  }

  async close(): Promise<void> {
    const sessions = [...this.sessions.values()];
    await Promise.all(sessions.map(async (session) => this.releaseSession(session).catch(() => undefined)));
  }

  private validateFetchRequest(apiVersion: number, request: KafkaShareFetchRequest): number {
    if (apiVersion < 1 || apiVersion > 2 || request.groupId === null || request.groupId.length === 0 ||
      request.memberId === null || request.memberId.length === 0 || request.maxWaitMs < 0 ||
      request.minBytes < 0 || request.maxBytes < 0 || request.maxRecords < 0 || request.batchSize < 0) {
      return invalidRequest;
    }
    if (apiVersion >= 2 && request.shareAcquireMode !== undefined &&
      request.shareAcquireMode !== 0 && request.shareAcquireMode !== 1) {
      return invalidRequest;
    }
    if (apiVersion >= 2 && request.isRenewAck) {
      if (request.maxBytes !== 0 || request.minBytes !== 0 || request.maxRecords !== 0 || request.maxWaitMs !== 0) {
        return invalidRequest;
      }
      if (request.topics.some((topic) => topic.partitions.some((partition) =>
        partition.acknowledgementBatches.some((batch) =>
          batch.acknowledgeTypes.some((type) => type !== 4))))) {
        return invalidRequest;
      }
    }
    return 0;
  }

  private async updateFetchSession(
    groupId: string,
    memberId: string,
    connectionId: string,
    request: KafkaShareFetchRequest,
    hasAcknowledgements: boolean,
  ): Promise<{ readonly errorCode: number; readonly session?: ShareSession; readonly isFinal?: boolean }> {
    const key = shareSessionKey(groupId, memberId);
    if (request.shareSessionEpoch === initialSessionEpoch) {
      if (hasAcknowledgements) {
        return { errorCode: invalidRequest };
      }
      const previous = this.sessions.get(key);
      if (previous) {
        await this.releaseSession(previous);
      }
      if (this.sessions.size >= maximumShareSessions) {
        return { errorCode: shareSessionLimitReached };
      }
      const session: ShareSession = {
        groupId,
        memberId,
        connectionId,
        partitions: new Map(),
        epoch: 1,
      };
      if (!this.updateSessionPartitions(session, request.topics, request.forgottenTopicsData)) {
        return { errorCode: invalidRequest };
      }
      this.sessions.set(key, session);
      return { errorCode: 0, session };
    }
    const session = this.sessions.get(key);
    if (!session) {
      return { errorCode: shareSessionNotFound };
    }
    if (request.shareSessionEpoch === finalSessionEpoch) {
      return { errorCode: 0, session, isFinal: true };
    }
    if (session.epoch !== request.shareSessionEpoch) {
      return { errorCode: invalidShareSessionEpoch };
    }
    const forgottenKeys = new Set(request.forgottenTopicsData.flatMap((topic) =>
      topic.partitions.map((partitionIndex) => sharePartitionKey(topic.topicId, partitionIndex))));
    const forgottenPartitions = [...session.partitions.values()].filter((partition) =>
      forgottenKeys.has(sharePartitionKey(partition.topicId, partition.partitionIndex)));
    if (!this.updateSessionPartitions(session, request.topics, request.forgottenTopicsData)) {
      return { errorCode: invalidRequest };
    }
    session.epoch += 1;
    const forgottenError = await this.releaseSessionPartitions(session, forgottenPartitions);
    if (forgottenError !== 0) {
      return { errorCode: forgottenError };
    }
    return { errorCode: 0, session };
  }

  private updateAcknowledgeSession(
    groupId: string,
    memberId: string,
    epoch: number,
  ): { readonly errorCode: number; readonly session?: ShareSession } {
    if (epoch === initialSessionEpoch) {
      return { errorCode: invalidShareSessionEpoch };
    }
    const session = this.sessions.get(shareSessionKey(groupId, memberId));
    if (!session) {
      return { errorCode: shareSessionNotFound };
    }
    if (epoch !== finalSessionEpoch) {
      if (session.epoch !== epoch) {
        return { errorCode: invalidShareSessionEpoch };
      }
      session.epoch += 1;
    }
    return { errorCode: 0, session };
  }

  private updateSessionPartitions(
    session: ShareSession,
    topics: KafkaShareFetchRequest['topics'],
    forgottenTopics: KafkaShareFetchRequest['forgottenTopicsData'],
  ): boolean {
    const seen = new Set<string>();
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        const key = sharePartitionKey(topic.topicId, partition.partitionIndex);
        if (partition.partitionIndex < 0 || seen.has(key)) {
          return false;
        }
        seen.add(key);
        session.partitions.set(key, { topicId: topic.topicId, partitionIndex: partition.partitionIndex });
      }
    }
    for (const topic of forgottenTopics) {
      for (const partitionIndex of topic.partitions) {
        session.partitions.delete(sharePartitionKey(topic.topicId, partitionIndex));
      }
    }
    return true;
  }

  private async fetchPartition(
    identity: KafkaSharePartitionIdentity,
    memberId: string,
    maxBytes: number,
    maxRecords: number,
    batchSize: number,
    shareAcquireMode: number,
    maxFirstBatchBytes = Number.MAX_SAFE_INTEGER,
  ): Promise<PartitionOutcome> {
    const key = runtimeKey(identity);
    return this.enqueue(key, async () => {
      const lookup = this.lookupPartition(identity.topicId, identity.partition);
      if (!lookup) {
        const unknownId = this.logManager.getTopicName(identity.topicId) === undefined;
        return {
          response: emptyPartition(
            identity.partition,
            noLeader(),
            undefined,
            unknownId ? unknownTopicId : unknownTopicOrPartition,
          ),
          acquiredCount: 0,
        };
      }
      const leader = this.currentLeader(lookup.metadata);
      if (lookup.metadata.leaderId < 0) {
        return { response: emptyPartition(identity.partition, leader, undefined, leaderNotAvailable), acquiredCount: 0 };
      }
      if (lookup.metadata.leaderId !== this.nodeId) {
        return { response: emptyPartition(identity.partition, leader, undefined, notLeaderOrFollower), acquiredCount: 0 };
      }
      if (lookup.metadata.leaderEpoch === undefined || lookup.metadata.leaderEpoch < 0) {
        return { response: emptyPartition(identity.partition, leader, undefined, leaderNotAvailable), acquiredCount: 0 };
      }
      const runtimeResult = await this.loadPartition(identity, lookup);
      if (runtimeResult.errorCode !== 0 || !runtimeResult.runtime) {
        return {
          response: emptyPartition(identity.partition, leader, undefined, runtimeResult.errorCode),
          acquiredCount: 0,
        };
      }
      const runtime = runtimeResult.runtime;
      const expirationError = await this.expireLocks(runtime);
      if (expirationError !== 0) {
        return { response: emptyPartition(identity.partition, leader, undefined, expirationError), acquiredCount: 0 };
      }
      if (maxRecords <= 0 || maxBytes <= 0) {
        return { response: emptyPartition(identity.partition, leader), acquiredCount: 0 };
      }
      if (runtime.startOffset < lookup.log.logStartOffset) {
        const staleOffsets = archiveUnavailableOffsets(
          runtime.startOffset,
          lookup.log.logStartOffset - 1n,
          runtime.locks,
          this.deliveryCountLimit,
        );
        if (staleOffsets.length > 0) {
          const errorCode = await this.persistState(runtime, staleOffsets);
          if (errorCode !== 0) {
            return { response: emptyPartition(identity.partition, leader, undefined, errorCode), acquiredCount: 0 };
          }
        }
      }
      const inFlightRecordCount = runtime.locks.reduce((total, lock) =>
        total + Number(lock.lastOffset - lock.firstOffset + 1n), 0);
      const acquisitionLimit = Math.min(
        maxRecords,
        Math.max(0, this.maximumInFlightRecords - inFlightRecordCount),
      );
      if (acquisitionLimit === 0) {
        return { response: emptyPartition(identity.partition, leader), acquiredCount: 0 };
      }
      const availableOffset = this.nextAvailableOffset(runtime);
      const offset = availableOffset ?? runtime.nextOffset;
      if (offset < lookup.log.logStartOffset) {
        runtime.nextOffset = lookup.log.logStartOffset;
      }
      const fetchOffset = offset < lookup.log.logStartOffset ? lookup.log.logStartOffset : offset;
      const fetched = await lookup.log.fetch(
        fetchOffset,
        Math.max(1, maxBytes),
        true,
        1,
        lookup.log.highWatermark,
        maxFirstBatchBytes,
      );
      if (fetched.oversizedBatch) {
        return {
          response: emptyPartition(identity.partition, leader, undefined, messageTooLarge),
          acquiredCount: 0,
        };
      }
      if (!fetched.records || fetched.records.byteLength === 0) {
        return { response: emptyPartition(identity.partition, leader), acquiredCount: 0 };
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      const recordBatchBytes = splitRecordBatches(fetched.records);
      if (decoded.batches.length === 0) {
        return { response: emptyPartition(identity.partition, leader), acquiredCount: 0 };
      }
      if (decoded.batches.length !== recordBatchBytes.length) {
        throw new KafkaProtocolError('Kafka share fetch record batch metadata does not match its payload');
      }
      const recordLimitMode = shareAcquireMode === 1;
      const pendingLocks: ShareRecordLock[] = [];
      const pendingAcquisitionRanges: KafkaShareFetchPartitionResponse['acquiredRecords'][number][] = [];
      const archived: KafkaShareStateRpcBatch[] = [];
      const acquiredBatchIndices = new Set<number>();
      let acquiredCount = 0;
      let scanOffset = fetchOffset;
      let expectedOffset = fetchOffset;

      for (let batchIndex = 0; batchIndex < decoded.batches.length; batchIndex += 1) {
        const batch = decoded.batches[batchIndex];
        if (!batch) {
          continue;
        }
        const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta);
        if (batch.baseOffset > expectedOffset) {
          for (const archivedBatch of archiveUnavailableOffsets(
            expectedOffset,
            batch.baseOffset - 1n,
            runtime.locks,
            this.deliveryCountLimit,
          )) {
            archived.push(archivedBatch);
          }
        }
        if (batchEndOffset + 1n > expectedOffset) {
          expectedOffset = batchEndOffset + 1n;
        }
        const batchStartOffset = [batch.baseOffset, fetchOffset, runtime.startOffset]
          .reduce((maximum, offset) => offset > maximum ? offset : maximum);
        if (batchEndOffset < batchStartOffset) {
          scanOffset = batchEndOffset + 1n > scanOffset ? batchEndOffset + 1n : scanOffset;
          continue;
        }
        if (acquiredCount >= acquisitionLimit) {
          scanOffset = batchStartOffset;
          break;
        }

        let offset = batchStartOffset;
        const belongsToAbortedTransaction = batch.isTransactional &&
          fetched.abortedTransactions?.some((transaction) => transaction.producerId === batch.producerId &&
            batch.baseOffset >= transaction.firstOffset && batch.baseOffset < transaction.markerOffset) === true;
        if (batch.isControlBatch || batch.recordCount === 0 || belongsToAbortedTransaction) {
          archived.push({
            firstOffset: batchStartOffset,
            lastOffset: batchEndOffset,
            deliveryState: 4,
            deliveryCount: this.deliveryCountLimit,
          });
          scanOffset = batchEndOffset + 1n > scanOffset ? batchEndOffset + 1n : scanOffset;
          continue;
        }

        while (offset <= batchEndOffset) {
          const lock = runtime.locks.find((range) => range.firstOffset <= offset && range.lastOffset >= offset);
          const state = runtime.stateBatches.find((range) => range.firstOffset <= offset && range.lastOffset >= offset);
          const boundary = nextShareRangeBoundary(offset, batchEndOffset, runtime.stateBatches, runtime.locks);
          const rangeEnd = boundary - 1n;
          if (lock || (state && state.deliveryState !== 0)) {
            offset = boundary;
            continue;
          }
          if (recordLimitMode && acquiredCount >= acquisitionLimit) {
            scanOffset = offset;
            break;
          }

          const deliveryCount = (state?.deliveryCount ?? 0) + 1;
          if (deliveryCount > this.deliveryCountLimit) {
            archived.push({
              firstOffset: offset,
              lastOffset: rangeEnd,
              deliveryState: 4,
              deliveryCount: this.deliveryCountLimit,
            });
            offset = boundary;
            continue;
          }

          const maxRangeCount = recordLimitMode
            ? Math.min(acquisitionLimit - acquiredCount, Number(rangeEnd - offset + 1n))
            : Number(rangeEnd - offset + 1n);
          const acquiredEnd = offset + BigInt(maxRangeCount) - 1n;
          const selectedEnd = acquiredEnd < rangeEnd ? acquiredEnd : rangeEnd;
          pendingLocks.push({
            firstOffset: offset,
            lastOffset: selectedEnd,
            deliveryCount,
            memberId,
            expiresAt: Date.now() + this.recordLockDurationMs,
          });
          pendingAcquisitionRanges.push({ firstOffset: offset, lastOffset: selectedEnd, deliveryCount });
          acquiredBatchIndices.add(batchIndex);
          acquiredCount += maxRangeCount;
          offset = selectedEnd + 1n;
        }

        scanOffset = offset > scanOffset ? offset : scanOffset;
        if (recordLimitMode && acquiredCount >= acquisitionLimit) {
          break;
        }
      }

      if (archived.length > 0) {
        const writeResult = await this.persistState(runtime, coalesceStateBatches(archived));
        if (writeResult !== 0) {
          return { response: emptyPartition(identity.partition, leader, undefined, writeResult), acquiredCount: 0 };
        }
      }
      for (const pendingLock of pendingLocks) {
        runtime.locks.push(pendingLock);
      }
      if (scanOffset > runtime.nextOffset) {
        runtime.nextOffset = scanOffset;
      }
      const records = concatByteArrays([...acquiredBatchIndices]
        .sort((left, right) => left - right)
        .map((index) => recordBatchBytes[index] ?? new Uint8Array()));
      const acquiredRecords = groupAcquiredRanges(
        pendingAcquisitionRanges,
        decoded.batches.map((batch) => batch.baseOffset),
        recordLimitMode,
        batchSize,
      );
      return {
        response: {
          ...emptyPartition(identity.partition, leader),
          records,
          acquiredRecords,
        },
        acquiredCount,
      };
    });
  }

  private async acknowledgePartition(
    identity: KafkaSharePartitionIdentity,
    memberId: string,
    batches: readonly {
      readonly firstOffset: bigint;
      readonly lastOffset: bigint;
      readonly acknowledgeTypes: readonly KafkaShareAcknowledgeType[];
    }[],
    apiVersion: number,
    isRenewAck: boolean,
  ): Promise<AckOutcome> {
    const lookup = this.lookupPartition(identity.topicId, identity.partition);
    if (!lookup) {
      return {
        partitionIndex: identity.partition,
        errorCode: this.logManager.getTopicName(identity.topicId) === undefined
          ? unknownTopicId
          : unknownTopicOrPartition,
        errorMessage: null,
        currentLeader: noLeader(),
      };
    }
    const currentLeader = this.currentLeader(lookup.metadata);
    if (lookup.metadata.leaderId < 0) {
      return { partitionIndex: identity.partition, errorCode: leaderNotAvailable, errorMessage: null, currentLeader };
    }
    if (lookup.metadata.leaderId !== this.nodeId) {
      return { partitionIndex: identity.partition, errorCode: notLeaderOrFollower, errorMessage: null, currentLeader };
    }
    const runtime = this.partitions.get(runtimeKey(identity));
    if (!runtime) {
      return { partitionIndex: identity.partition, errorCode: invalidRecordState, errorMessage: null, currentLeader };
    }
    return this.enqueue(runtimeKey(identity), async () => {
      const expirationError = await this.expireLocks(runtime);
      if (expirationError !== 0) {
        return { partitionIndex: identity.partition, errorCode: expirationError, errorMessage: null, currentLeader };
      }
      const completions: KafkaShareStateRpcBatch[] = [];
      const renewals: LockedRange[] = [];
      for (const batch of batches) {
        const count = batch.lastOffset - batch.firstOffset + 1n;
        if (batch.firstOffset < 0n || batch.lastOffset < batch.firstOffset ||
          batch.acknowledgeTypes.length === 0 ||
          (batch.acknowledgeTypes.length !== 1 && count !== BigInt(batch.acknowledgeTypes.length))) {
          return { partitionIndex: identity.partition, errorCode: invalidRecordState, errorMessage: null, currentLeader };
        }
        const ranges = acknowledgementRanges(batch.firstOffset, batch.lastOffset, batch.acknowledgeTypes);
        if (ranges.length === 0) {
          return { partitionIndex: identity.partition, errorCode: invalidRequest, errorMessage: null, currentLeader };
        }
        for (const range of ranges) {
          const type = range.acknowledgeType;
          if (type < 0 || type > 4 || (apiVersion < 2 && type === 4) ||
            (isRenewAck && type !== 4)) {
            return { partitionIndex: identity.partition, errorCode: invalidRequest, errorMessage: null, currentLeader };
          }
          const lockedRanges = findLockedRanges(runtime.locks, memberId, range.firstOffset, range.lastOffset);
          if (!lockedRanges) {
            return { partitionIndex: identity.partition, errorCode: invalidRecordState, errorMessage: null, currentLeader };
          }
          if (type === 4) {
            for (const lockedRange of lockedRanges) {
              renewals.push(lockedRange);
            }
            continue;
          }
          const state: 0 | 2 | 4 = type === 1 ? 2 : type === 2 ? 0 : 4;
          for (const lockedRange of lockedRanges) {
            completions.push({
              firstOffset: lockedRange.firstOffset,
              lastOffset: lockedRange.lastOffset,
              deliveryState: state,
              deliveryCount: lockedRange.deliveryCount,
            });
          }
        }
      }
      if (completions.length > 0) {
        const errorCode = await this.persistState(runtime, coalesceStateBatches(completions));
        if (errorCode !== 0) {
          return { partitionIndex: identity.partition, errorCode, errorMessage: null, currentLeader };
        }
        for (const completion of completions) {
          this.removeLockRange(runtime, memberId, completion.firstOffset, completion.lastOffset);
        }
      }
      const renewedUntil = Date.now() + this.recordLockDurationMs;
      for (const renewal of renewals) {
        this.renewLockRange(runtime, memberId, renewal.firstOffset, renewal.lastOffset, renewedUntil);
      }
      return { partitionIndex: identity.partition, errorCode: 0, errorMessage: null, currentLeader };
    });
  }

  private async loadPartition(
    identity: KafkaSharePartitionIdentity,
    lookup: SharePartitionLookup,
  ): Promise<{ readonly errorCode: number; readonly runtime?: SharePartitionRuntime }> {
    const key = runtimeKey(identity);
    const current = this.partitions.get(key);
    const leaderEpoch = lookup.metadata.leaderEpoch ?? -1;
    if (current && current.leaderEpoch === leaderEpoch) {
      return { errorCode: 0, runtime: current };
    }
    const client = this.stateClient();
    let persisted = await client.readState(identity, leaderEpoch);
    if (persisted.errorCode === invalidRequest) {
      const initialized = await client.initializeState(identity, 0, -1n);
      if (initialized.errorCode !== 0) {
        return { errorCode: initialized.errorCode };
      }
      persisted = await client.readState(identity, leaderEpoch);
    }
    if (persisted.errorCode !== 0) {
      return { errorCode: persisted.errorCode };
    }
    const startOffset = persisted.startOffset < lookup.log.logStartOffset
      ? lookup.log.logStartOffset
      : persisted.startOffset;
    const runtime: SharePartitionRuntime = {
      identity,
      locks: [],
      leaderEpoch,
      stateEpoch: persisted.stateEpoch,
      startOffset,
      deliveryCompleteCount: completedOffsetCount(persisted.stateBatches, startOffset),
      stateBatches: persisted.stateBatches.map((batch) => ({ ...batch })),
      nextOffset: 0n,
    };
    runtime.nextOffset = this.computeNextOffset(runtime);
    if (persisted.startOffset !== startOffset) {
      const errorCode = await this.persistState(runtime, []);
      if (errorCode !== 0) {
        return { errorCode };
      }
    }
    this.partitions.set(key, runtime);
    const partitionKeys = this.partitionKeysByGroup.get(identity.groupId) ?? new Set<string>();
    partitionKeys.add(key);
    this.partitionKeysByGroup.set(identity.groupId, partitionKeys);
    return { errorCode: 0, runtime };
  }

  private async persistState(
    runtime: SharePartitionRuntime,
    updates: readonly KafkaShareStateRpcBatch[],
  ): Promise<number> {
    const mergedBatches = mergeLocalStateBatches(runtime.stateBatches, updates, runtime.startOffset);
    const startOffset = advanceShareStartOffset(runtime.startOffset, mergedBatches);
    const stateBatches = stateBatchesFromOffset(mergedBatches, startOffset);
    const deliveryCompleteCount = completedOffsetCount(stateBatches, startOffset);
    const result = await this.stateClient().writeState(runtime.identity, {
      partition: runtime.identity.partition,
      stateEpoch: runtime.stateEpoch,
      leaderEpoch: runtime.leaderEpoch,
      startOffset,
      deliveryCompleteCount,
      stateBatches: updates,
    });
    if (result.errorCode !== 0) {
      return result.errorCode;
    }
    runtime.stateBatches = stateBatches;
    runtime.startOffset = startOffset;
    runtime.deliveryCompleteCount = deliveryCompleteCount;
    runtime.nextOffset = this.computeNextOffset(runtime);
    this.notifyShareStateChanged();
    return 0;
  }

  private lookupPartition(topicId: string, partitionIndex: number): SharePartitionLookup | undefined {
    const topicName = this.logManager.getTopicName(topicId);
    if (!topicName) {
      return undefined;
    }
    const metadata = this.logManager.getTopicPartitionMetadata(topicName)[partitionIndex];
    const log = this.logManager.getTopic(topicName)?.[partitionIndex];
    if (!metadata || !log || partitionIndex < 0) {
      return undefined;
    }
    return { topicName, metadata, log };
  }

  private partitionMetadata(topicId: string, partitionIndex: number): KafkaTopicPartitionMetadata | undefined {
    const topicName = this.logManager.getTopicName(topicId);
    return topicName ? this.logManager.getTopicPartitionMetadata(topicName)[partitionIndex] : undefined;
  }

  private currentLeader(metadata: KafkaTopicPartitionMetadata): { readonly leaderId: number; readonly leaderEpoch: number } {
    return { leaderId: metadata.leaderId, leaderEpoch: metadata.leaderEpoch ?? -1 };
  }

  private nextAvailableOffset(runtime: SharePartitionRuntime): bigint | undefined {
    const batches = [...runtime.stateBatches].sort((left, right) =>
      left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0);
    for (const batch of batches) {
      if (batch.deliveryState !== 0 || batch.lastOffset < runtime.startOffset) {
        continue;
      }
      let offset = batch.firstOffset < runtime.startOffset ? runtime.startOffset : batch.firstOffset;
      while (offset <= batch.lastOffset) {
        const lock = runtime.locks.find((range) => range.firstOffset <= offset && range.lastOffset >= offset);
        if (!lock) {
          return offset;
        }
        offset = lock.lastOffset + 1n;
      }
    }
    return undefined;
  }

  private nextLockExpiry(session: ShareSession): number | undefined {
    let earliest: number | undefined;
    for (const partition of session.partitions.values()) {
      const runtime = this.partitions.get(runtimeKey({
        groupId: session.groupId,
        topicId: partition.topicId,
        partition: partition.partitionIndex,
      }));
      for (const lock of runtime?.locks ?? []) {
        if (lock.expiresAt > Date.now() && (earliest === undefined || lock.expiresAt < earliest)) {
          earliest = lock.expiresAt;
        }
      }
    }
    return earliest;
  }

  private async waitForFetchChange(
    logGeneration: number,
    shareStateGeneration: number,
    timeoutMs: number,
    signal: AbortSignal,
  ): Promise<void> {
    if (signal.aborted) {
      return;
    }
    const waitController = new AbortController();
    const abortWait = (): void => waitController.abort();
    signal.addEventListener('abort', abortWait, { once: true });
    try {
      await Promise.race([
        this.logManager.waitForDataAfter(logGeneration, timeoutMs, waitController.signal),
        this.waitForShareStateAfter(shareStateGeneration, timeoutMs, waitController.signal),
      ]);
    } finally {
      signal.removeEventListener('abort', abortWait);
      waitController.abort();
    }
  }

  private waitForShareStateAfter(
    generation: number,
    timeoutMs: number,
    signal: AbortSignal,
  ): Promise<void> {
    if (generation !== this.shareStateGeneration || timeoutMs <= 0 || signal.aborted) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const finish = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        this.shareStateWaiters.delete(finish);
        signal.removeEventListener('abort', finish);
        resolve();
      };
      this.shareStateWaiters.add(finish);
      signal.addEventListener('abort', finish, { once: true });
      timer = setTimeout(finish, timeoutMs);
      if (generation !== this.shareStateGeneration || signal.aborted) {
        finish();
      }
    });
  }

  private notifyShareStateChanged(): void {
    this.shareStateGeneration += 1;
    for (const waiter of this.shareStateWaiters) {
      waiter();
    }
    this.shareStateWaiters.clear();
  }

  private computeNextOffset(runtime: SharePartitionRuntime): bigint {
    let offset = runtime.startOffset;
    const batches = [...runtime.stateBatches].sort((left, right) =>
      left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0);
    for (const batch of batches) {
      if (batch.lastOffset < offset) {
        continue;
      }
      if (batch.firstOffset > offset) {
        return offset;
      }
      if (batch.deliveryState === 0) {
        return offset;
      }
      offset = batch.lastOffset + 1n;
    }
    return offset;
  }

  private async expireLocks(runtime: SharePartitionRuntime): Promise<number> {
    const now = Date.now();
    const expired = runtime.locks.filter((lock) => lock.expiresAt <= now);
    if (expired.length === 0) {
      return 0;
    }
    const updates = coalesceStateBatches(expired.map((lock) => ({
      firstOffset: lock.firstOffset,
      lastOffset: lock.lastOffset,
      deliveryState: 0,
      deliveryCount: lock.deliveryCount,
    })));
    const errorCode = await this.persistState(runtime, updates);
    if (errorCode !== 0) {
      return errorCode;
    }
    const expiredSet = new Set(expired);
    runtime.locks.splice(0, runtime.locks.length, ...runtime.locks.filter((lock) => !expiredSet.has(lock)));
    for (const lock of expired) {
      if (runtime.nextOffset > lock.firstOffset) {
        runtime.nextOffset = lock.firstOffset;
      }
    }
    return 0;
  }

  private removeLockRange(
    runtime: SharePartitionRuntime,
    memberId: string,
    firstOffset: bigint,
    lastOffset: bigint,
  ): void {
    runtime.locks.splice(0, runtime.locks.length, ...rewriteLockRange(
      runtime.locks,
      memberId,
      firstOffset,
      lastOffset,
      undefined,
    ));
  }

  private renewLockRange(
    runtime: SharePartitionRuntime,
    memberId: string,
    firstOffset: bigint,
    lastOffset: bigint,
    expiresAt: number,
  ): void {
    runtime.locks.splice(0, runtime.locks.length, ...rewriteLockRange(
      runtime.locks,
      memberId,
      firstOffset,
      lastOffset,
      expiresAt,
    ));
  }

  private async releaseSession(session: ShareSession): Promise<void> {
    this.sessions.delete(shareSessionKey(session.groupId, session.memberId));
    await this.releaseSessionPartitions(session, [...session.partitions.values()]);
    this.removeIdlePartitionsForEmptyGroup(session.groupId);
  }

  private removeIdlePartitionsForEmptyGroup(groupId: string): void {
    if ([...this.sessions.values()].some((session) => session.groupId === groupId)) {
      return;
    }
    const partitionKeys = this.partitionKeysByGroup.get(groupId);
    if (!partitionKeys) {
      return;
    }
    const now = Date.now();
    for (const key of [...partitionKeys]) {
      const runtime = this.partitions.get(key);
      if (!runtime || runtime.locks.some((lock) => lock.expiresAt > now)) {
        continue;
      }
      this.removePartitionRuntime(key, runtime);
    }
  }

  private removePartitionRuntime(key: string, runtime: SharePartitionRuntime): void {
    this.partitions.delete(key);
    const partitionKeys = this.partitionKeysByGroup.get(runtime.identity.groupId);
    partitionKeys?.delete(key);
    if (partitionKeys?.size === 0) {
      this.partitionKeysByGroup.delete(runtime.identity.groupId);
    }
  }

  private async releaseSessionPartitions(
    session: ShareSession,
    partitions: readonly ShareSessionPartition[],
  ): Promise<number> {
    let firstError = 0;
    for (const partition of partitions) {
      const runtime = this.partitions.get(runtimeKey({
        groupId: session.groupId,
        topicId: partition.topicId,
        partition: partition.partitionIndex,
      }));
      if (!runtime) {
        continue;
      }
      const errorCode = await this.enqueue(runtimeKey(runtime.identity), async () => {
        const owned = runtime.locks.filter((lock) => lock.memberId === session.memberId);
        if (owned.length === 0) {
          return 0;
        }
        const updates = coalesceStateBatches(owned.map((lock) => ({
          firstOffset: lock.firstOffset,
          lastOffset: lock.lastOffset,
          deliveryState: 0,
          deliveryCount: lock.deliveryCount,
        })));
        const persistError = await this.persistState(runtime, updates);
        if (persistError !== 0) {
          return persistError;
        }
        for (const lock of owned) {
          this.removeLockRange(runtime, session.memberId, lock.firstOffset, lock.lastOffset);
        }
        return 0;
      }).catch(() => coordinatorNotAvailable);
      if (firstError === 0 && errorCode !== 0) {
        firstError = errorCode;
      }
    }
    return firstError;
  }

  private enqueue<Value>(key: string, action: () => Promise<Value>): Promise<Value> {
    const previous = this.partitionTails.get(key) ?? Promise.resolve();
    const result = previous.then(action);
    const tail = result.then(() => undefined, () => undefined);
    this.partitionTails.set(key, tail);
    void tail.then(() => {
      if (this.partitionTails.get(key) === tail) {
        this.partitionTails.delete(key);
      }
    });
    return result;
  }

  private nodeEndpoints(responses: Iterable<KafkaShareFetchPartitionResponse>): KafkaShareNodeEndpoint[] {
    return this.nodeEndpointsFromLeaders([...responses].map(({ currentLeader }) => currentLeader));
  }

  private nodeEndpointsFromLeaders(
    leaders: readonly { readonly leaderId: number; readonly leaderEpoch: number }[],
  ): KafkaShareNodeEndpoint[] {
    const leaderIds = new Set(leaders.map(({ leaderId }) => leaderId).filter((nodeId) => nodeId >= 0));
    return this.brokers()
      .filter((broker) => leaderIds.has(broker.nodeId) && broker.port > 0)
      .map((broker) => ({ nodeId: broker.nodeId, host: broker.host, port: broker.port, rack: null }));
  }

  private emptyFetchResponse(apiVersion: number, errorCode: number, errorMessage: string | null): KafkaShareFetchResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
      acquisitionLockTimeoutMs: apiVersion >= 1 ? this.recordLockDurationMs : 0,
      responses: [],
      nodeEndpoints: [],
    };
  }

  private emptyAcknowledgeResponse(
    apiVersion: number,
    errorCode: number,
    errorMessage: string | null,
  ): KafkaShareAcknowledgeResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
      acquisitionLockTimeoutMs: apiVersion >= 2 ? this.recordLockDurationMs : 0,
      responses: [],
      nodeEndpoints: [],
    };
  }

  private errorMessage(errorCode: number): string {
    if (errorCode === shareSessionNotFound) {
      return 'The share session was not found.';
    }
    if (errorCode === invalidShareSessionEpoch) {
      return 'The share session epoch is invalid.';
    }
    if (errorCode === shareSessionLimitReached) {
      return 'The share session limit has been reached.';
    }
    if (errorCode === coordinatorNotAvailable) {
      return 'The share coordinator is not available.';
    }
    return 'The share request is invalid.';
  }
}

function shareSessionKey(groupId: string, memberId: string): string {
  return groupId + '\u0000' + memberId;
}

function sharePartitionKey(topicId: string, partitionIndex: number): string {
  return topicId + '\u0000' + partitionIndex;
}

function runtimeKey(identity: KafkaSharePartitionIdentity): string {
  return identity.groupId + '\u0000' + identity.topicId + '\u0000' + identity.partition;
}

function noLeader(): { readonly leaderId: number; readonly leaderEpoch: number } {
  return { leaderId: -1, leaderEpoch: -1 };
}

function emptyPartition(
  partitionIndex: number,
  currentLeader: { readonly leaderId: number; readonly leaderEpoch: number },
  ack?: AckOutcome,
  errorCode = 0,
): KafkaShareFetchPartitionResponse {
  return {
    partitionIndex,
    errorCode,
    errorMessage: errorCode === 0 ? null : 'The share partition request failed.',
    acknowledgeErrorCode: ack?.errorCode ?? 0,
    acknowledgeErrorMessage: ack?.errorMessage ?? null,
    currentLeader,
    records: new Uint8Array(),
    acquiredRecords: [],
  };
}

function splitRecordBatches(recordSet: Uint8Array): Uint8Array[] {
  const batches: Uint8Array[] = [];
  let offset = 0;
  while (offset < recordSet.byteLength) {
    if (recordSet.byteLength - offset < 12) {
      throw new KafkaProtocolError('Kafka share fetch received an incomplete record batch header');
    }
    const header = new DataView(recordSet.buffer, recordSet.byteOffset + offset, 12);
    const batchLength = header.getInt32(8, false);
    const totalLength = batchLength + 12;
    if (batchLength < 49 || totalLength > recordSet.byteLength - offset) {
      throw new KafkaProtocolError('Kafka share fetch received an incomplete record batch');
    }
    batches.push(recordSet.subarray(offset, offset + totalLength));
    offset += totalLength;
  }
  return batches;
}

function nextShareRangeBoundary(
  offset: bigint,
  lastOffset: bigint,
  stateBatches: readonly KafkaShareStateRpcBatch[],
  locks: readonly ShareRecordLock[],
): bigint {
  let boundary = lastOffset + 1n;
  for (const range of [...stateBatches, ...locks]) {
    if (range.firstOffset <= offset && range.lastOffset >= offset) {
      const afterRange = range.lastOffset + 1n;
      if (afterRange < boundary) {
        boundary = afterRange;
      }
    } else if (range.firstOffset > offset && range.firstOffset < boundary) {
      boundary = range.firstOffset;
    }
  }
  return boundary;
}

function archiveUnavailableOffsets(
  firstOffset: bigint,
  lastOffset: bigint,
  locks: readonly ShareRecordLock[],
  deliveryCount: number,
): KafkaShareStateRpcBatch[] {
  if (firstOffset > lastOffset) {
    return [];
  }
  const archived: KafkaShareStateRpcBatch[] = [];
  let offset = firstOffset;
  const overlappingLocks = [...locks]
    .filter((lock) => lock.lastOffset >= firstOffset && lock.firstOffset <= lastOffset)
    .sort((left, right) => left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0);
  for (const lock of overlappingLocks) {
    if (lock.lastOffset < offset) {
      continue;
    }
    if (lock.firstOffset > offset) {
      archived.push({
        firstOffset: offset,
        lastOffset: lock.firstOffset - 1n,
        deliveryState: 4,
        deliveryCount,
      });
    }
    offset = lock.lastOffset + 1n;
    if (offset > lastOffset) {
      return archived;
    }
  }
  if (offset <= lastOffset) {
    archived.push({ firstOffset: offset, lastOffset, deliveryState: 4, deliveryCount });
  }
  return archived;
}

function groupAcquiredRanges(
  ranges: readonly KafkaShareFetchPartitionResponse['acquiredRecords'][number][],
  batchBaseOffsets: readonly bigint[],
  recordLimitMode: boolean,
  batchSize: number,
): KafkaShareFetchPartitionResponse['acquiredRecords'] {
  const merged: KafkaShareFetchPartitionResponse['acquiredRecords'][number][] = [];
  for (const range of ranges) {
    const previous = merged.at(-1);
    if (previous && previous.lastOffset + 1n === range.firstOffset &&
      previous.deliveryCount === range.deliveryCount) {
      merged[merged.length - 1] = { ...previous, lastOffset: range.lastOffset };
    } else {
      merged.push({ ...range });
    }
  }
  const result: KafkaShareFetchPartitionResponse['acquiredRecords'][number][] = [];
  for (const range of merged) {
    const rangeCount = range.lastOffset - range.firstOffset + 1n;
    if (recordLimitMode || batchSize <= 0 || rangeCount <= BigInt(batchSize)) {
      result.push(range);
      continue;
    }
    let firstOffset = range.firstOffset;
    for (const batchBaseOffset of batchBaseOffsets) {
      if (batchBaseOffset <= firstOffset || batchBaseOffset > range.lastOffset) {
        continue;
      }
      if (batchBaseOffset - firstOffset >= BigInt(batchSize)) {
        result.push({ ...range, firstOffset, lastOffset: batchBaseOffset - 1n });
        firstOffset = batchBaseOffset;
      }
    }
    result.push({ ...range, firstOffset });
  }
  return result;
}

function acknowledgementRanges(
  firstOffset: bigint,
  lastOffset: bigint,
  acknowledgeTypes: readonly KafkaShareAcknowledgeType[],
): AcknowledgementRange[] {
  if (acknowledgeTypes.length === 1) {
    const acknowledgeType = acknowledgeTypes[0];
    return acknowledgeType === undefined
      ? []
      : [{ firstOffset, lastOffset, acknowledgeType }];
  }
  const ranges: AcknowledgementRange[] = [];
  let rangeFirstOffset = firstOffset;
  let rangeType = acknowledgeTypes[0];
  for (let index = 1; index <= acknowledgeTypes.length; index += 1) {
    const nextType = acknowledgeTypes[index];
    if (nextType === rangeType) {
      continue;
    }
    if (rangeType === undefined) {
      return [];
    }
    ranges.push({
      firstOffset: rangeFirstOffset,
      lastOffset: firstOffset + BigInt(index) - 1n,
      acknowledgeType: rangeType,
    });
    rangeFirstOffset = firstOffset + BigInt(index);
    rangeType = nextType;
  }
  return ranges;
}

function findLockedRanges(
  locks: readonly ShareRecordLock[],
  memberId: string,
  firstOffset: bigint,
  lastOffset: bigint,
): LockedRange[] | undefined {
  const overlapping = locks
    .filter((lock) => lock.lastOffset >= firstOffset && lock.firstOffset <= lastOffset)
    .sort((left, right) => left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0);
  const ranges: LockedRange[] = [];
  let nextOffset = firstOffset;
  for (const lock of overlapping) {
    if (lock.lastOffset < nextOffset) {
      continue;
    }
    if (lock.firstOffset > nextOffset || lock.memberId !== memberId) {
      return undefined;
    }
    const rangeLastOffset = lock.lastOffset < lastOffset ? lock.lastOffset : lastOffset;
    ranges.push({ ...lock, firstOffset: nextOffset, lastOffset: rangeLastOffset });
    nextOffset = rangeLastOffset + 1n;
    if (nextOffset > lastOffset) {
      return ranges;
    }
  }
  return undefined;
}

function rewriteLockRange(
  locks: readonly ShareRecordLock[],
  memberId: string,
  firstOffset: bigint,
  lastOffset: bigint,
  expiresAt: number | undefined,
): ShareRecordLock[] {
  const result: ShareRecordLock[] = [];
  for (const lock of locks) {
    if (lock.memberId !== memberId || lock.lastOffset < firstOffset || lock.firstOffset > lastOffset) {
      result.push(lock);
      continue;
    }
    const changedFirstOffset = lock.firstOffset < firstOffset ? firstOffset : lock.firstOffset;
    const changedLastOffset = lock.lastOffset > lastOffset ? lastOffset : lock.lastOffset;
    if (lock.firstOffset < changedFirstOffset) {
      result.push({ ...lock, lastOffset: changedFirstOffset - 1n });
    }
    if (expiresAt !== undefined) {
      result.push({ ...lock, firstOffset: changedFirstOffset, lastOffset: changedLastOffset, expiresAt });
    }
    if (changedLastOffset < lock.lastOffset) {
      result.push({ ...lock, firstOffset: changedLastOffset + 1n });
    }
  }
  return result;
}

function replaceStateRange(
  batches: readonly KafkaShareStateRpcBatch[],
  firstOffset: bigint,
  lastOffset: bigint,
  deliveryState: 0 | 2 | 4,
  deliveryCount: number,
): KafkaShareStateRpcBatch[] {
  const result: KafkaShareStateRpcBatch[] = [];
  let inserted = false;
  for (const batch of batches) {
    if (batch.lastOffset < firstOffset) {
      result.push(batch);
      continue;
    }
    if (batch.firstOffset > lastOffset) {
      if (!inserted) {
        result.push({ firstOffset, lastOffset, deliveryState, deliveryCount });
        inserted = true;
      }
      result.push(batch);
      continue;
    }
    if (batch.firstOffset < firstOffset) {
      result.push({ ...batch, lastOffset: firstOffset - 1n });
    }
    if (!inserted) {
      result.push({ firstOffset, lastOffset, deliveryState, deliveryCount });
      inserted = true;
    }
    if (batch.lastOffset > lastOffset) {
      result.push({ ...batch, firstOffset: lastOffset + 1n });
    }
  }
  if (!inserted) {
    result.push({ firstOffset, lastOffset, deliveryState, deliveryCount });
  }
  return coalesceStateBatches(result);
}

function coalesceStateBatches(
  batches: readonly KafkaShareStateRpcBatch[],
): KafkaShareStateRpcBatch[] {
  const sorted = [...batches].sort((left, right) =>
    left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0);
  const result: KafkaShareStateRpcBatch[] = [];
  for (const batch of sorted) {
    const previous = result.at(-1);
    if (previous && previous.lastOffset + 1n === batch.firstOffset &&
      previous.deliveryState === batch.deliveryState && previous.deliveryCount === batch.deliveryCount) {
      result[result.length - 1] = { ...previous, lastOffset: batch.lastOffset };
    } else {
      result.push({ ...batch });
    }
  }
  return result;
}

function mergeLocalStateBatches(
  existing: readonly KafkaShareStateRpcBatch[],
  updates: readonly KafkaShareStateRpcBatch[],
  startOffset: bigint,
): KafkaShareStateRpcBatch[] {
  let result = [...existing];
  for (const update of updates) {
    result = replaceStateRange(
      result,
      update.firstOffset,
      update.lastOffset,
      update.deliveryState,
      update.deliveryCount,
    );
  }
  return result.filter((batch) => startOffset < 0n || batch.lastOffset >= startOffset);
}

function advanceShareStartOffset(
  currentStartOffset: bigint,
  batches: readonly KafkaShareStateRpcBatch[],
): bigint {
  let startOffset = currentStartOffset;
  const sorted = [...batches].sort((left, right) =>
    left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0);
  for (const batch of sorted) {
    if (batch.lastOffset < startOffset) {
      continue;
    }
    if (batch.firstOffset > startOffset || (batch.deliveryState !== 2 && batch.deliveryState !== 4)) {
      return startOffset;
    }
    startOffset = batch.lastOffset + 1n;
  }
  return startOffset;
}

function stateBatchesFromOffset(
  batches: readonly KafkaShareStateRpcBatch[],
  startOffset: bigint,
): KafkaShareStateRpcBatch[] {
  return batches.flatMap((batch) => {
    if (batch.lastOffset < startOffset) {
      return [];
    }
    return [batch.firstOffset < startOffset ? { ...batch, firstOffset: startOffset } : batch];
  });
}

function completedOffsetCount(
  batches: readonly KafkaShareStateRpcBatch[],
  startOffset: bigint,
): number {
  const total = batches.reduce((count, batch) => {
    if (batch.deliveryState !== 2 && batch.deliveryState !== 4) {
      return count;
    }
    const first = startOffset > batch.firstOffset ? startOffset : batch.firstOffset;
    return first > batch.lastOffset
      ? count
      : Math.min(0x7fff_ffff, count + Number(batch.lastOffset - first + 1n));
  }, 0);
  return total;
}

function groupFetchResponses(
  sessionPartitions: ReadonlyMap<string, ShareSessionPartition>,
  responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
): KafkaShareFetchResponse['responses'] {
  const topics = new Map<string, Map<number, KafkaShareFetchPartitionResponse>>();
  for (const [key, partition] of responses) {
    const sessionPartition = sessionPartitions.get(key);
    if (!sessionPartition) {
      continue;
    }
    const entries = topics.get(sessionPartition.topicId) ?? new Map();
    entries.set(partition.partitionIndex, partition);
    topics.set(sessionPartition.topicId, entries);
  }
  return [...topics].map(([topicId, entries]) => ({
    topicId,
    partitions: [...entries.values()],
  }));
}

function mergeFetchPartitionResponses(
  prior: KafkaShareFetchPartitionResponse,
  next: KafkaShareFetchPartitionResponse,
): KafkaShareFetchPartitionResponse {
  return {
    ...next,
    errorCode: prior.errorCode || next.errorCode,
    errorMessage: prior.errorCode !== 0 ? prior.errorMessage : next.errorMessage,
    acknowledgeErrorCode: prior.acknowledgeErrorCode || next.acknowledgeErrorCode,
    acknowledgeErrorMessage: prior.acknowledgeErrorCode !== 0
      ? prior.acknowledgeErrorMessage
      : next.acknowledgeErrorMessage,
    records: concatBytes(prior.records, next.records),
    acquiredRecords: [...prior.acquiredRecords, ...next.acquiredRecords],
  };
}

function concatBytes(left: Uint8Array, right: Uint8Array): Uint8Array {
  if (left.byteLength === 0) {
    return right;
  }
  if (right.byteLength === 0) {
    return left;
  }
  const result = new Uint8Array(left.byteLength + right.byteLength);
  result.set(left, 0);
  result.set(right, left.byteLength);
  return result;
}

function concatByteArrays(parts: readonly Uint8Array[]): Uint8Array {
  const result = new Uint8Array(parts.reduce((total, part) => total + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

function responseBytes(responses: Map<string, KafkaShareFetchPartitionResponse>): number {
  return [...responses.values()].reduce((total, response) => total + response.records.byteLength, 0);
}

function groupAcknowledgeResponses(
  results: readonly { readonly topicId: string; readonly outcome: AckOutcome }[],
): KafkaShareAcknowledgeResponse['responses'] {
  const topics = new Map<string, Map<number, KafkaShareAcknowledgePartitionResponse>>();
  for (const { topicId, outcome } of results) {
    const partitions = topics.get(topicId) ?? new Map();
    partitions.set(outcome.partitionIndex, {
      partitionIndex: outcome.partitionIndex,
      errorCode: outcome.errorCode,
      errorMessage: outcome.errorMessage,
      currentLeader: outcome.currentLeader,
    });
    topics.set(topicId, partitions);
  }
  return [...topics].map(([topicId, partitions]) => ({
    topicId,
    partitions: [...partitions.values()],
  }));
}
