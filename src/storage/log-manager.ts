import { randomBytes } from 'node:crypto';
import { access, mkdir, open, readFile, readdir, realpath, rename, rm, unlink, type FileHandle } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join } from 'node:path';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';
import { invalidRequest, kafkaStorageError, replicaNotAvailable, staleBrokerEpoch, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import {
  kafka44ApiVersionsFeatureState,
  kafka44FeatureCapabilityMap,
  kafka44SnapshotFeatureLevels,
  type KafkaApiVersionsFeatureState,
} from '../protocol/features.js';
import {
  decodeKafkaMetadataRecord,
  encodeKafkaMetadataRecord,
  type KafkaMetadataRecord,
  type KafkaAccessControlEntryRecord,
  type KafkaBrokerRegistrationChangeRecord,
  type KafkaBrokerRegistrationRecord,
  type KafkaControllerRegistrationRecord,
  type KafkaClientMetricsConfigRecord,
  type KafkaClientQuotaRecord,
  type KafkaDelegationTokenRecord,
  type KafkaFeatureLevelRecord,
  type KafkaPartitionChangeRecord,
  type KafkaPartitionRecord,
  type KafkaRemoveAccessControlEntryRecord,
  type KafkaRemoveDelegationTokenRecord,
  type KafkaRemoveUserScramCredentialRecord,
  type KafkaRemoveTopicRecord,
  type KafkaUserScramCredentialRecord,
  type KafkaUnregisterControllerRecord,
} from '../protocol/metadata-record.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import { encodeKafkaLeaderChangeControlRecord } from '../raft/control-record.js';
import { KafkaAppendSyncCoordinator } from './append-sync-coordinator.js';
import {
  decodeKafkaVotersRecord,
  encodeKafkaControlRecordKey,
  encodeKafkaVotersRecord,
  kafkaVotersControlRecordType,
  validateKafkaBootstrapVoters,
  type KafkaBootstrapVoter,
} from './bootstrap-snapshot.js';
import {
  decodeKafkaMetadataSnapshotFile,
  encodeKafkaMetadataSnapshotBatches,
} from './metadata-snapshot.js';
import {
  KafkaPartitionLog,
  type KafkaFetchedBatches,
  type KafkaPartitionLogRuntimeConfig,
} from './partition-log.js';
import {
  generateKafkaUuid,
  loadKafkaStorageDirectoryIdentity,
  loadKafkaStorageIdentity,
  type KafkaStorageDirectoryIdentity,
  type KafkaStorageIdentity,
} from './storage-format.js';

interface PersistedTopic {
  readonly name: string;
  readonly partitionCount: number;
}

interface PersistedMetadataV1 {
  readonly version: 1;
  readonly topics: readonly PersistedTopic[];
}

interface PersistedMetadata {
  readonly version: 2;
  readonly clusterId: string;
  readonly topics: readonly PersistedTopic[];
}

interface KafkaLocalDirectoryAssignment {
  readonly topicId: string;
  readonly partition: number;
  readonly directoryId: string;
  readonly pathSuffix: string;
}

interface KafkaPendingDirectoryMove {
  readonly topicId: string;
  readonly topic: string;
  readonly partition: number;
  readonly sourceDirectoryId: string;
  readonly destinationDirectoryId: string;
  readonly pathSuffix: string;
}

interface PersistedDirectoryState {
  readonly version: 1;
  readonly assignments: readonly KafkaLocalDirectoryAssignment[];
  readonly moves: readonly KafkaPendingDirectoryMove[];
}

interface KafkaDirectoryMoveWorker {
  readonly controller: AbortController;
  task: Promise<void>;
}

interface KafkaBrokerRegistrationHistoryEntry {
  readonly record: KafkaBrokerRegistrationRecord | null;
  readonly endOffset: bigint;
  readonly isRegistrationRecord: boolean;
}

interface KafkaControllerRegistrationHistoryEntry {
  readonly record: KafkaControllerRegistrationRecord | null;
  readonly endOffset: bigint;
}

interface KafkaFeatureLevelHistoryEntry {
  readonly record: KafkaFeatureLevelRecord;
  readonly endOffset: bigint;
}

interface KafkaClientMetricsConfigHistoryEntry {
  readonly record: KafkaClientMetricsConfigRecord | null;
  readonly endOffset: bigint;
}

export interface KafkaLogManagerOptions {
  readonly logDirectory: string;
  readonly logDirectories?: readonly string[];
  readonly nodeId: number;
  readonly maxBatchBytes: number;
  readonly producerIdExpirationMs?: number;
  readonly logSegmentBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logRetentionMs?: bigint;
  readonly logRetentionBytes?: bigint;
  readonly minInSyncReplicas?: number;
  readonly logRetentionCheckIntervalMs?: number;
  readonly logAppendSyncIntervalMs?: number;
  readonly metadataSnapshotMaxRecordBytesBetweenSnapshots?: bigint;
  readonly metadataSnapshotMaxIntervalMs?: bigint;
  readonly defaultPartitions: number;
  readonly brokerIds?: readonly number[];
  readonly defaultReplicationFactor?: number;
  readonly onLog?: KafkaLogHandler;
}

export interface KafkaMetadataSnapshotChunk {
  readonly size: bigint;
  readonly position: bigint;
  readonly records: Uint8Array | null;
}

export type KafkaMetadataSnapshotChunkReader = (
  position: bigint,
  maxBytes: number,
) => Promise<KafkaMetadataSnapshotChunk>;

export interface KafkaLogDirectoryView {
  readonly path: string;
  readonly directoryId: string;
  readonly partitions: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly log: KafkaPartitionLog;
    readonly isFuture: boolean;
  }[];
}

export interface KafkaTopicCreationResult {
  readonly partitions: readonly KafkaPartitionLog[];
  readonly created: boolean;
  readonly committed: boolean;
}

export type KafkaTopicPartitionExpansionResult =
  | { readonly status: 'expanded' | 'validated'; readonly partitionCount: number; readonly committed: true }
  | { readonly status: 'missing' }
  | { readonly status: 'invalid-count'; readonly currentCount: number }
  | { readonly status: 'invalid-assignment'; readonly message: string }
  | { readonly status: 'too-many' }
  | { readonly status: 'timeout'; readonly partitionCount: number };

export type KafkaTopicDeletionResult =
  | { readonly status: 'deleted'; readonly topicId: string }
  | { readonly status: 'missing' }
  | { readonly status: 'unknown-topic-id' }
  | { readonly status: 'timeout'; readonly topicId: string };

export interface KafkaTopicPartitionMetadata {
  readonly partition: number;
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly replicas: readonly number[];
  readonly isr: readonly number[];
  readonly addingReplicas: readonly number[];
  readonly removingReplicas: readonly number[];
}

export type KafkaPartitionChangeResult =
  | { readonly status: 'updated'; readonly record: KafkaPartitionRecord }
  | { readonly status: 'stale'; readonly record: KafkaPartitionRecord }
  | { readonly status: 'missing' }
  | { readonly status: 'timeout'; readonly record: KafkaPartitionRecord };

export interface KafkaPartitionChangeRequest {
  readonly topicId: string;
  readonly partitionId: number;
  readonly expectedLeaderEpoch: number;
  readonly expectedPartitionEpoch: number;
  readonly isr?: readonly number[];
  readonly leader?: number;
  readonly replicas?: readonly number[];
  readonly directories?: readonly string[];
  readonly addingReplicas?: readonly number[];
  readonly removingReplicas?: readonly number[];
  readonly leaderRecoveryState?: number;
}

interface KafkaScramCredentialHistoryEntry {
  readonly record: KafkaUserScramCredentialRecord | null;
  readonly endOffset: bigint;
}

interface KafkaAclHistoryEntry {
  readonly record: KafkaAccessControlEntryRecord | null;
  readonly endOffset: bigint;
}

interface KafkaClientQuotaHistoryEntry {
  readonly record: KafkaClientQuotaRecord;
  readonly endOffset: bigint;
}

interface KafkaDelegationTokenHistoryEntry {
  readonly record: KafkaDelegationTokenRecord | null;
  readonly endOffset: bigint;
}

interface KafkaTopicMetadataHistoryEntry {
  readonly topicId: string | null;
  readonly configs: ReadonlyMap<string, string>;
  readonly endOffset: bigint;
}

interface KafkaCommittedTopicMetadata {
  readonly topicId: string;
  readonly configs: ReadonlyMap<string, string>;
  readonly endOffset: bigint;
}

interface KafkaPartitionMetadataHistoryEntry {
  readonly record: KafkaPartitionRecord;
  readonly endOffset: bigint;
}

const legacyMetadataFile = 'metadata.json';
const defaultLogSegmentBytes = 1024 * 1024 * 1024;
const defaultLogSegmentMs = 604_800_000n;
const defaultLogRetentionMs = 604_800_000n;
const defaultLogRetentionBytes = -1n;
const defaultLogDeleteRetentionMs = 86_400_000n;
const defaultMinCleanableDirtyRatio = 0.5;
const defaultMinCompactionLagMs = 0n;
const defaultMaxCompactionLagMs = 0x7fff_ffff_ffff_ffffn;
const defaultRetentionCheckIntervalMs = 300_000;
const defaultMetadataSnapshotMaxRecordBytesBetweenSnapshots = 20n * 1024n * 1024n;
const defaultMetadataSnapshotMaxIntervalMs = 3_600_000n;
const maxConcurrentPartitionLogRecoveries = 4;
const unassignedDirectoryId = 'AAAAAAAAAAAAAAAAAAAAAA';
const directoryMoveStateFilename = 'log-directory-state.json';
const directoryMoveCheckIntervalMs = 200;
const producerIdBlockSize = 1_000;
const maxProducerId = 0x7fff_ffff_ffff_ffffn;
const internalTopicsWithoutDeleteRetention = new Set([
  '__consumer_offsets',
  '__transaction_state',
  '__share_group_state',
]);
const internalTopicsWithDefaultCompaction = new Set([
  '__consumer_offsets',
  '__transaction_state',
]);

function compactCommittedHistory<T extends { readonly endOffset: bigint }>(
  history: T[],
  committedOffset: bigint,
): T[] {
  let low = 0;
  let high = history.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    const entry = history[middle];
    if (entry && entry.endOffset <= committedOffset) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  const latestCommittedIndex = low - 1;
  return latestCommittedIndex > 0 ? history.slice(latestCommittedIndex) : history;
}

export class KafkaLogManager {
  private readonly appendSyncCoordinator: KafkaAppendSyncCoordinator;
  private readonly topics = new Map<string, readonly (KafkaPartitionLog | undefined)[]>();
  private readonly topicLogIds = new Map<string, string>();
  private readonly topicIds = new Map<string, string>();
  private readonly topicNamesById = new Map<string, string>();
  private readonly partitionCounts = new Map<string, number>();
  private readonly partitionMetadata = new Map<string, Map<number, KafkaPartitionRecord>>();
  private readonly unavailablePartitionPaths = new Map<string, string>();
  private readonly topicMetadataEndOffsets = new Map<string, bigint>();
  private readonly topicConfigs = new Map<string, Map<string, string>>();
  private readonly topicMetadataHistory = new Map<string, KafkaTopicMetadataHistoryEntry[]>();
  private readonly clientMetricsConfigHistory = new Map<
    string,
    Map<string, KafkaClientMetricsConfigHistoryEntry[]>
  >();
  private readonly partitionMetadataHistory = new Map<
    string,
    Map<number, KafkaPartitionMetadataHistoryEntry[]>
  >();
  private readonly scramCredentialHistory = new Map<string, KafkaScramCredentialHistoryEntry[]>();
  private readonly aclHistory = new Map<string, KafkaAclHistoryEntry[]>();
  private readonly clientQuotaHistory = new Map<string, KafkaClientQuotaHistoryEntry[]>();
  private clientQuotaRecordsCache: {
    readonly offset: bigint;
    readonly records: readonly KafkaClientQuotaRecord[];
  } | undefined;
  private readonly delegationTokenHistory = new Map<string, KafkaDelegationTokenHistoryEntry[]>();
  private readonly brokerRegistrationState = new Map<number, KafkaBrokerRegistrationRecord>();
  private readonly brokerRegistrationHistory = new Map<number, KafkaBrokerRegistrationHistoryEntry[]>();
  private readonly controllerRegistrationHistory = new Map<number, KafkaControllerRegistrationHistoryEntry[]>();
  private readonly featureLevelsBaseValue: Map<string, number> = new Map<string, number>(kafka44SnapshotFeatureLevels);
  private readonly featureLevelHistory = new Map<string, KafkaFeatureLevelHistoryEntry[]>();
  private featureLevelsEpochBaseValue = 0n;
  private readonly pendingTopicDeletes = new Map<string, { readonly name: string; readonly offset: bigint }>();
  private readonly localDirectoryAssignments = new Map<string, KafkaLocalDirectoryAssignment>();
  private readonly pendingDirectoryMoves = new Map<string, KafkaPendingDirectoryMove>();
  private readonly futureLogs = new Map<string, KafkaPartitionLog>();
  private readonly directoryMoveWorkers = new Map<string, KafkaDirectoryMoveWorker>();
  private readonly directoryMoveRequestTails = new Map<string, Promise<void>>();
  private readonly dataWaiters = new Set<() => void>();
  private topicCreationTail: Promise<void> = Promise.resolve();
  private producerIdAllocationTail: Promise<void> = Promise.resolve();
  private topicDeletionCleanupTail: Promise<void> = Promise.resolve();
  private directoryStateTail: Promise<void> = Promise.resolve();
  private metadataLog: KafkaPartitionLog | undefined;
  private controllerVotersValue: readonly KafkaBootstrapVoter[];
  private voterSetRecordOffsetValue = -1n;
  private dataGenerationValue = 0;
  private leaderEpochValue = 0;
  private metadataLogHighWatermarkValue = 0n;
  private committedMetadataViewOffset = 0n;
  private readonly pendingTopicReconciliationOffsets = new Set<bigint>();
  private nextProducerIdValue = 0n;
  private closed = false;
  private retentionTimer: NodeJS.Timeout | undefined;
  private retentionTask: Promise<void> | undefined;
  private retentionWarningAt = 0;
  private metadataSnapshotValue: {
    readonly endOffset: bigint;
    readonly epoch: number;
    readonly lastContainedLogTimestamp: bigint;
    readonly path: string;
    readonly sizeBytes: bigint;
    readonly bytesAtCreation: bigint;
  } | undefined;
  private metadataSnapshotTask: Promise<boolean> | undefined;
  private metadataSnapshotCheckStartedAt = BigInt(Date.now());

  private constructor(
    private readonly options: KafkaLogManagerOptions,
    private readonly identity: KafkaStorageIdentity,
    private readonly storageDirectories: readonly KafkaStorageDirectoryIdentity[],
  ) {
    this.controllerVotersValue = identity.controllerVoters;
    this.appendSyncCoordinator = new KafkaAppendSyncCoordinator(options.logAppendSyncIntervalMs ?? 1);
  }

  static async open(options: KafkaLogManagerOptions): Promise<KafkaLogManager> {
    if (options.logDirectories !== undefined && (!Array.isArray(options.logDirectories) ||
      options.logDirectories.length > 999 || options.logDirectories.some((directory) =>
        typeof directory !== 'string' || directory.length === 0))) {
      throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
    }
    await mkdir(options.logDirectory, { recursive: true });
    const identity = await loadKafkaStorageIdentity(options.logDirectory);
    if (identity.nodeId !== options.nodeId) {
      throw new KafkaProtocolError(
        `Kafka node ID ${options.nodeId} does not match the formatted storage node ID ${identity.nodeId}`,
      );
    }
    const configuredDirectories = [options.logDirectory, ...(options.logDirectories ?? [])];
    if (configuredDirectories.length > 1_000 || configuredDirectories.some((directory) =>
      typeof directory !== 'string' || directory.length === 0)) {
      throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
    }
    const storageDirectories: KafkaStorageDirectoryIdentity[] = [];
    const canonicalPaths = new Set<string>();
    const directoryIds = new Set<string>();
    const voterDirectoryIds = new Set(identity.controllerVoters.map((voter) => voter.directoryId));
    for (const [directoryIndex, directory] of configuredDirectories.entries()) {
      await mkdir(directory, { recursive: true });
      const canonicalPath = await realpath(directory);
      if (canonicalPaths.has(canonicalPath)) {
        throw new KafkaProtocolError(`Kafka log directory ${directory} is listed more than once`);
      }
      canonicalPaths.add(canonicalPath);
      const directoryIdentity = await loadKafkaStorageDirectoryIdentity(directory);
      if (directoryIdentity.clusterId !== identity.clusterId || directoryIdentity.nodeId !== identity.nodeId) {
        throw new KafkaProtocolError(`Kafka log directory ${directory} is formatted for a different cluster or node`);
      }
      if (directoryIds.has(directoryIdentity.directoryId)) {
        throw new KafkaProtocolError(`Kafka directory ID ${directoryIdentity.directoryId} is repeated`);
      }
      if (directoryIndex > 0 && voterDirectoryIds.has(directoryIdentity.directoryId)) {
        throw new KafkaProtocolError(
          `Kafka data directory ID ${directoryIdentity.directoryId} conflicts with a static controller voter`,
        );
      }
      directoryIds.add(directoryIdentity.directoryId);
      storageDirectories.push(directoryIdentity);
    }
    if (storageDirectories[0]?.directoryId !== identity.directoryId) {
      throw new KafkaProtocolError('Kafka primary log directory identity changed during startup');
    }
    const brokerIds = options.brokerIds ?? [options.nodeId];
    if (brokerIds.length === 0 || new Set(brokerIds).size !== brokerIds.length || !brokerIds.includes(options.nodeId)) {
      throw new KafkaProtocolError('Kafka broker membership must contain unique IDs and include this node');
    }
    const defaultReplicationFactor = options.defaultReplicationFactor ?? 1;
    if (!Number.isSafeInteger(defaultReplicationFactor) || defaultReplicationFactor < 1 ||
      defaultReplicationFactor > brokerIds.length) {
      throw new KafkaProtocolError('Kafka default replication factor must fit the configured broker set');
    }
    const producerIdExpirationMs = options.producerIdExpirationMs ?? 86_400_000;
    if (!Number.isSafeInteger(producerIdExpirationMs) || producerIdExpirationMs < 1 ||
      producerIdExpirationMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka producer ID expiration must be a positive INT32');
    }
    const retentionCheckIntervalMs = options.logRetentionCheckIntervalMs ?? defaultRetentionCheckIntervalMs;
    if ((options.logSegmentMs !== undefined && options.logSegmentMs < 1n) ||
      (options.logRetentionMs !== undefined && options.logRetentionMs < -1n) ||
      (options.logRetentionBytes !== undefined && options.logRetentionBytes < -1n) ||
      (options.logSegmentMs !== undefined && options.logSegmentMs > 0x7fff_ffff_ffff_ffffn) ||
      (options.logRetentionMs !== undefined && options.logRetentionMs > 0x7fff_ffff_ffff_ffffn) ||
      (options.logRetentionBytes !== undefined && options.logRetentionBytes > 0x7fff_ffff_ffff_ffffn) ||
      (options.minInSyncReplicas !== undefined &&
        (!Number.isSafeInteger(options.minInSyncReplicas) || options.minInSyncReplicas < 1 ||
          options.minInSyncReplicas > 0x7fff_ffff)) ||
      !Number.isSafeInteger(retentionCheckIntervalMs) || retentionCheckIntervalMs < 1 ||
      retentionCheckIntervalMs > 0x7fff_ffff ||
      (options.logAppendSyncIntervalMs !== undefined &&
        (!Number.isSafeInteger(options.logAppendSyncIntervalMs) || options.logAppendSyncIntervalMs < 0 ||
          options.logAppendSyncIntervalMs > 1000)) ||
      (options.metadataSnapshotMaxRecordBytesBetweenSnapshots !== undefined &&
        (options.metadataSnapshotMaxRecordBytesBetweenSnapshots < 1n ||
          options.metadataSnapshotMaxRecordBytesBetweenSnapshots > 0x7fff_ffff_ffff_ffffn)) ||
      (options.metadataSnapshotMaxIntervalMs !== undefined &&
        (options.metadataSnapshotMaxIntervalMs < 1n ||
          options.metadataSnapshotMaxIntervalMs > 0x7fff_ffff_ffff_ffffn))) {
      throw new KafkaProtocolError('Kafka log segment and retention settings are invalid');
    }
    const manager = new KafkaLogManager(options, identity, storageDirectories);
    try {
      await manager.loadDirectoryState();
      await manager.recover();
      await manager.resumePendingDirectoryMoves();
      await manager.cleanupRetentionOnce();
      manager.startRetentionCleanup();
    } catch (cause) {
      await manager.close().catch(() => undefined);
      throw cause;
    }
    return manager;
  }

  listTopics(): readonly { readonly name: string; readonly partitions: readonly (KafkaPartitionLog | undefined)[] }[] {
    return [...this.topicMetadataHistory.keys()]
      .filter((name) => this.isTopicMetadataCommitted(name))
      .sort((left, right) => left.localeCompare(right))
      .map((name) => ({ name, partitions: this.getTopic(name) ?? [] }));
  }

  getTopic(name: string): readonly (KafkaPartitionLog | undefined)[] | undefined {
    const topicMetadata = this.committedTopicMetadata(name);
    if (!topicMetadata) {
      return undefined;
    }
    const partitionRecords = this.committedPartitionRecordsForTopic(name, topicMetadata.topicId);
    const partitions = this.topics.get(name) ?? [];
    return Array.from({ length: partitionRecords.length }, (_, partition) => partitions[partition]);
  }

  truncateReplicaFullyAndStartAt(topic: string, partition: number, offset: bigint): Promise<void> {
    this.assertOpen();
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const currentPartitions = this.topics.get(topic);
      const source = currentPartitions?.[partition];
      if (!source || !Number.isSafeInteger(partition) || partition < 0) {
        throw new KafkaProtocolError(`Kafka replica log ${topic}-${partition} is unavailable`);
      }
      let redirectStarted = false;
      try {
        source.beginRedirect();
        redirectStarted = true;
        await source.waitForPendingOperations();
        const replacement = await source.truncateFullyAndStartAt(offset);
        const latestPartitions = this.topics.get(topic);
        if (!latestPartitions || latestPartitions[partition] !== source) {
          throw new KafkaProtocolError(`Kafka replica log ${topic}-${partition} changed during reset`);
        }
        const nextPartitions = [...latestPartitions];
        nextPartitions[partition] = replacement;
        this.topics.set(topic, nextPartitions);
        source.finishRedirect(replacement);
        this.notifyRecordsAppended();
      } catch (cause) {
        if (redirectStarted) {
          if (source.closed) {
            const latestPartitions = this.topics.get(topic);
            if (latestPartitions?.[partition] === source) {
              const nextPartitions = [...latestPartitions];
              nextPartitions[partition] = undefined;
              this.topics.set(topic, nextPartitions);
              this.notifyRecordsAppended();
            }
          }
          source.cancelRedirect();
        }
        throw cause;
      }
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  getTopicConfigs(name: string): ReadonlyMap<string, string> {
    return new Map(this.committedTopicMetadata(name)?.configs);
  }

  getClientMetricsConfigs(resourceName: string): ReadonlyMap<string, string> {
    const result = new Map<string, string>();
    for (const [name, history] of this.clientMetricsConfigHistory.get(resourceName) ?? []) {
      const entry = [...history].reverse().find(({ endOffset }) => endOffset <= this.committedMetadataViewOffset);
      if (entry?.record && entry.record.value !== null) {
        result.set(name, entry.record.value);
      }
    }
    return result;
  }

  listClientMetricsConfigResources(): readonly string[] {
    return [...this.clientMetricsConfigHistory.keys()]
      .filter((resourceName) => this.getClientMetricsConfigs(resourceName).size > 0)
      .sort((left, right) => left.localeCompare(right));
  }

  getTopicConfigSource(topicName: string, configName: string): number {
    if (this.committedTopicMetadata(topicName)?.configs.has(configName)) {
      return 1;
    }
    const brokerOptionIsSet = configName === 'segment.bytes'
      ? this.options.logSegmentBytes !== undefined
      : configName === 'segment.ms'
        ? this.options.logSegmentMs !== undefined
        : configName === 'retention.ms'
          ? this.options.logRetentionMs !== undefined
          : configName === 'retention.bytes'
            ? this.options.logRetentionBytes !== undefined
            : configName === 'min.insync.replicas' && this.options.minInSyncReplicas !== undefined;
    return brokerOptionIsSet ? 4 : 5;
  }

  getTopicConfigValues(topicName: string): ReadonlyMap<string, string> {
    const values = new Map<string, string>([
      ['cleanup.policy', internalTopicsWithDefaultCompaction.has(topicName) ? 'compact' : 'delete'],
      ['segment.bytes', String(this.options.logSegmentBytes ?? defaultLogSegmentBytes)],
      ['segment.ms', String(this.options.logSegmentMs ?? defaultLogSegmentMs)],
      ['retention.ms', String(this.options.logRetentionMs ?? defaultLogRetentionMs)],
      ['retention.bytes', String(this.options.logRetentionBytes ?? defaultLogRetentionBytes)],
      ['min.insync.replicas', String(this.options.minInSyncReplicas ?? 1)],
      ['delete.retention.ms', String(defaultLogDeleteRetentionMs)],
      ['min.cleanable.dirty.ratio', String(defaultMinCleanableDirtyRatio)],
      ['min.compaction.lag.ms', String(defaultMinCompactionLagMs)],
      ['max.compaction.lag.ms', String(defaultMaxCompactionLagMs)],
    ]);
    for (const [configName, value] of this.committedTopicMetadata(topicName)?.configs ?? []) {
      values.set(configName, value);
    }
    return values;
  }

  getScramCredential(name: string, mechanism: 1 | 2): KafkaUserScramCredentialRecord | undefined {
    const history = this.scramCredentialHistory.get(scramCredentialKey(name, mechanism));
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  getScramCredentials(names?: readonly string[]): readonly KafkaUserScramCredentialRecord[] {
    const selectedNames = names === undefined ? undefined : new Set(names);
    const credentials: KafkaUserScramCredentialRecord[] = [];
    for (const history of this.scramCredentialHistory.values()) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
          continue;
        }
        if (entry.record && (selectedNames === undefined || selectedNames.has(entry.record.name))) {
          credentials.push(entry.record);
        }
        break;
      }
    }
    return credentials.sort((left, right) => left.name.localeCompare(right.name) || left.mechanism - right.mechanism);
  }

  getAcl(id: string): KafkaAccessControlEntryRecord | undefined {
    const history = this.aclHistory.get(id);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  getAcls(): readonly KafkaAccessControlEntryRecord[] {
    const acls: KafkaAccessControlEntryRecord[] = [];
    for (const history of this.aclHistory.values()) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
          continue;
        }
        if (entry.record) {
          acls.push(entry.record);
        }
        break;
      }
    }
    return acls;
  }

  getClientQuotaRecords(): readonly KafkaClientQuotaRecord[] {
    const offset = this.committedMetadataViewOffset;
    if (this.clientQuotaRecordsCache?.offset === offset) {
      return this.clientQuotaRecordsCache.records;
    }
    const records: KafkaClientQuotaRecord[] = [];
    for (const history of this.clientQuotaHistory.values()) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
          continue;
        }
        if (!entry.record.remove) {
          records.push(entry.record);
        }
        break;
      }
    }
    records.sort((left, right) => clientQuotaRecordKey(left.entity, left.key)
      .localeCompare(clientQuotaRecordKey(right.entity, right.key)));
    this.clientQuotaRecordsCache = { offset, records };
    return records;
  }

  getDelegationToken(tokenId: string): KafkaDelegationTokenRecord | undefined {
    const history = this.delegationTokenHistory.get(tokenId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  getDelegationTokens(): readonly KafkaDelegationTokenRecord[] {
    return [...this.delegationTokenHistory.keys()]
      .sort((left, right) => left.localeCompare(right))
      .flatMap((tokenId) => {
        const record = this.getDelegationToken(tokenId);
        return record === undefined ? [] : [record];
      });
  }

  alterDelegationTokenRecords(
    records: readonly (KafkaDelegationTokenRecord | KafkaRemoveDelegationTokenRecord)[],
    timeoutMs = 30_000,
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      records.some((record) => record.type !== 'delegation-token' && record.type !== 'remove-delegation-token')) {
      throw new KafkaProtocolError('Kafka delegation token update has invalid records or commit timeout');
    }
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.appendMetadataRecords(records);
      const endOffset = this.metadataLogEndOffset;
      for (const record of records) {
        this.applyMetadataRecord(record, endOffset);
      }
      return endOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, timeoutMs) ? 'updated' : 'timeout');
  }

  alterClientQuotaRecords(
    records: readonly KafkaClientQuotaRecord[],
    timeoutMs: number,
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      records.some((record) => record.type !== 'client-quota')) {
      throw new KafkaProtocolError('Kafka client quota update has invalid records or commit timeout');
    }
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const firstOffset = this.metadataLogEndOffset;
      await this.appendMetadataRecords(records);
      records.forEach((record, index) => this.applyMetadataRecord(record, firstOffset + BigInt(index + 1)));
      return this.metadataLogEndOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, timeoutMs) ? 'updated' : 'timeout');
  }

  alterAclRecords(
    records: readonly (KafkaAccessControlEntryRecord | KafkaRemoveAccessControlEntryRecord)[],
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.appendMetadataRecords(records);
      const endOffset = this.metadataLogEndOffset;
      for (const record of records) {
        this.applyMetadataRecord(record, endOffset);
      }
      return endOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, 30_000) ? 'updated' : 'timeout');
  }

  alterScramCredentialRecords(
    records: readonly (KafkaUserScramCredentialRecord | KafkaRemoveUserScramCredentialRecord)[],
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.appendMetadataRecords(records);
      const endOffset = this.metadataLogEndOffset;
      for (const record of records) {
        this.applyMetadataRecord(record, endOffset);
      }
      return endOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, 30_000) ? 'updated' : 'timeout');
  }

  alterTopicConfigs(
    name: string,
    updates: ReadonlyMap<string, string | null>,
    validateOnly = false,
  ): Promise<'updated' | 'validated' | 'missing' | 'timeout'> {
    this.assertOpen();
    validateTopicName(name);
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      if (!this.isTopicMetadataCommitted(name)) {
        return { status: 'missing' } as const;
      }
      if (validateOnly) {
        return { status: 'validated' } as const;
      }
      if (updates.size === 0) {
        return { status: 'updated' } as const;
      }
      const records: KafkaMetadataRecord[] = [...updates].map(([configName, value]) => ({
        type: 'topic-config',
        topicName: name,
        name: configName,
        value,
      }));
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      await this.updateLocalTopicRuntimeConfig(name);
      return { status: 'pending', offset: this.metadataLogEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (result.status !== 'pending') {
        return result.status;
      }
      return await this.waitForMetadataHighWatermark(result.offset, 30_000) ? 'updated' : 'timeout';
    });
  }

  alterClientMetricsConfigs(
    resourceName: string,
    updates: ReadonlyMap<string, string | null>,
    validateOnly = false,
  ): Promise<'updated' | 'validated' | 'timeout'> {
    this.assertOpen();
    if (resourceName.length === 0 || [...updates.keys()].some((name) => name.length === 0)) {
      throw new KafkaProtocolError('Kafka client metrics configuration names must not be empty');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      if (validateOnly) {
        return { status: 'validated' } as const;
      }
      if (updates.size === 0) {
        return { status: 'updated' } as const;
      }
      const records: KafkaMetadataRecord[] = [...updates].map(([name, value]) => ({
        type: 'client-metrics-config',
        resourceName,
        name,
        value,
      }));
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      return { status: 'pending', offset: this.metadataLogEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (result.status !== 'pending') {
        return result.status;
      }
      return await this.waitForMetadataHighWatermark(result.offset, 30_000) ? 'updated' : 'timeout';
    });
  }

  getTopicPartitionMetadata(name: string): readonly KafkaTopicPartitionMetadata[] {
    const topicMetadata = this.committedTopicMetadata(name);
    if (!topicMetadata) {
      return [];
    }
    return this.committedPartitionRecordsForTopic(name, topicMetadata.topicId)
      .map((partition) => ({
        partition: partition.partitionId,
        leaderId: partition.leader,
        leaderEpoch: partition.leaderEpoch,
        replicas: partition.replicas,
        isr: partition.isr,
        addingReplicas: partition.addingReplicas,
        removingReplicas: partition.removingReplicas,
      }));
  }

  getConfiguredBrokerIds(): readonly number[] {
    return this.options.brokerIds ?? [this.identity.nodeId];
  }

  getBrokerRegistration(brokerId: number): KafkaBrokerRegistrationRecord | undefined {
    const history = this.brokerRegistrationHistory.get(brokerId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  getBrokerRegistrationRecordOffset(brokerId: number): bigint | undefined {
    const history = this.brokerRegistrationHistory.get(brokerId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry?.isRegistrationRecord && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.endOffset - 1n;
      }
    }
    return undefined;
  }

  getAppliedBrokerRegistration(brokerId: number): KafkaBrokerRegistrationRecord | undefined {
    return this.brokerRegistrationState.get(brokerId);
  }

  getBrokerRegistrations(): readonly KafkaBrokerRegistrationRecord[] {
    return [...this.brokerRegistrationHistory.keys()]
      .map((brokerId) => this.getBrokerRegistration(brokerId))
      .filter((record): record is KafkaBrokerRegistrationRecord => record !== undefined)
      .sort((left, right) => left.brokerId - right.brokerId);
  }

  getControllerRegistration(controllerId: number): KafkaControllerRegistrationRecord | undefined {
    const history = this.controllerRegistrationHistory.get(controllerId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  getControllerRegistrations(): readonly KafkaControllerRegistrationRecord[] {
    return [...this.controllerRegistrationHistory.keys()]
      .map((controllerId) => this.getControllerRegistration(controllerId))
      .filter((record): record is KafkaControllerRegistrationRecord => record !== undefined)
      .sort((left, right) => left.controllerId - right.controllerId);
  }

  getFeatureLevel(name: string): number {
    const history = this.featureLevelHistory.get(name);
    if (history) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
          return entry.record.featureLevel;
        }
      }
    }
    return this.featureLevelsBaseValue.get(name) ?? 0;
  }

  getFinalizedFeatureLevels(): ReadonlyMap<string, number> {
    const featureLevels = new Map(this.featureLevelsBaseValue);
    for (const name of this.featureLevelHistory.keys()) {
      const featureLevel = this.getFeatureLevel(name);
      if (featureLevel === 0) {
        featureLevels.delete(name);
      } else {
        featureLevels.set(name, featureLevel);
      }
    }
    const kraftVersion = kafka44FeatureCapabilityMap.get('kraft.version');
    if (kraftVersion !== undefined) {
      featureLevels.set('kraft.version', kraftVersion);
    }
    return featureLevels;
  }

  getApiVersionsFeatureState(): KafkaApiVersionsFeatureState {
    const finalizedFeatures = [...this.getFinalizedFeatureLevels()]
      .map(([name, versionLevel]) => ({ name, minVersionLevel: versionLevel, maxVersionLevel: versionLevel }));
    const finalizedFeaturesEpoch = [...this.featureLevelHistory.values()]
      .flat()
      .reduce((epoch, entry) => entry.endOffset <= this.committedMetadataViewOffset && entry.endOffset > epoch
        ? entry.endOffset
        : epoch, this.featureLevelsEpochBaseValue);
    return { ...kafka44ApiVersionsFeatureState, finalizedFeatures, finalizedFeaturesEpoch };
  }

  getTopicId(name: string): string | undefined {
    return this.committedTopicMetadata(name)?.topicId ?? undefined;
  }

  getTopicName(topicId: string): string | undefined {
    for (const name of this.topicMetadataHistory.keys()) {
      if (this.committedTopicMetadata(name)?.topicId === topicId) {
        return name;
      }
    }
    return undefined;
  }

  getCommittedPartitionRecords(): readonly KafkaPartitionRecord[] {
    const records: KafkaPartitionRecord[] = [];
    for (const [name] of this.topicMetadataHistory) {
      const topicMetadata = this.committedTopicMetadata(name);
      if (topicMetadata) {
        for (const record of this.committedPartitionRecordsForTopic(name, topicMetadata.topicId)) {
          records.push(record);
        }
      }
    }
    return records;
  }

  getPartitionRecord(topicId: string, partitionId: number): KafkaPartitionRecord | undefined {
    const name = this.getTopicName(topicId);
    return name === undefined ? undefined : this.committedPartitionRecord(name, partitionId, topicId);
  }

  get dataGeneration(): number {
    return this.dataGenerationValue;
  }

  get clusterId(): string {
    return this.identity.clusterId;
  }

  get storageIdentity(): KafkaStorageIdentity {
    return { ...this.identity, controllerVoters: this.controllerVotersValue };
  }

  get controllerVoters(): readonly KafkaBootstrapVoter[] {
    return this.controllerVotersValue;
  }

  get voterSetRecordOffset(): bigint {
    return this.voterSetRecordOffsetValue;
  }

  private configuredDirectoryForPartition(record: KafkaPartitionRecord, partition: number): string | undefined {
    const directoryId = partitionDirectoryId(record, this.identity.nodeId, this.identity.directoryId);
    if (directoryId !== unassignedDirectoryId) {
      return directoryId;
    }
    return this.storageDirectories[partition % this.storageDirectories.length]?.directoryId;
  }

  getLogDirectoryViews(): readonly KafkaLogDirectoryView[] {
    const partitionsByDirectory = new Map<string, Array<{
      readonly topic: string;
      readonly partition: number;
      readonly log: KafkaPartitionLog;
      readonly isFuture: boolean;
    }>>();
    for (const directory of this.storageDirectories) {
      partitionsByDirectory.set(directory.directoryId, []);
    }
    for (const [topic, partitions] of this.topics) {
      const records = this.partitionMetadata.get(topic);
      for (let partition = 0; partition < partitions.length; partition += 1) {
        const log = partitions[partition];
        const record = records?.get(partition);
        if (!log || !record) {
          continue;
        }
        const key = partitionDirectoryStateKey(record.topicId, partition);
        const directoryId = this.localDirectoryAssignments.get(key)?.directoryId ??
          this.configuredDirectoryForPartition(record, partition);
        if (!directoryId) {
          continue;
        }
        const directoryPartitions = partitionsByDirectory.get(directoryId);
        if (!directoryPartitions) {
          throw new KafkaProtocolError(
            `Kafka partition ${topic}-${partition} is assigned to unavailable directory ${directoryId}`,
          );
        }
        directoryPartitions.push({ topic, partition, log, isFuture: false });
      }
    }
    for (const [key, move] of this.pendingDirectoryMoves) {
      const log = this.futureLogs.get(key);
      if (!log) {
        continue;
      }
      const directoryPartitions = partitionsByDirectory.get(move.destinationDirectoryId);
      if (!directoryPartitions) {
        throw new KafkaProtocolError(
          `Kafka future partition ${move.topic}-${move.partition} targets unavailable directory ${move.destinationDirectoryId}`,
        );
      }
      directoryPartitions.push({ topic: move.topic, partition: move.partition, log, isFuture: true });
    }
    return this.storageDirectories.map((directory) => ({
      path: directory.path,
      directoryId: directory.directoryId,
      partitions: partitionsByDirectory.get(directory.directoryId) ?? [],
    }));
  }

  async alterReplicaLogDirectory(topic: string, partition: number, logDirectory: string): Promise<number> {
    const requestKey = JSON.stringify([topic, partition]);
    const previous = this.directoryMoveRequestTails.get(requestKey) ?? Promise.resolve();
    const operation = previous.then(() => this.alterReplicaLogDirectoryInOrder(topic, partition, logDirectory));
    const tail = operation.then(() => undefined, () => undefined);
    this.directoryMoveRequestTails.set(requestKey, tail);
    return operation.finally(() => {
      if (this.directoryMoveRequestTails.get(requestKey) === tail) {
        this.directoryMoveRequestTails.delete(requestKey);
      }
    });
  }

  private async alterReplicaLogDirectoryInOrder(
    topic: string,
    partition: number,
    logDirectory: string,
  ): Promise<number> {
    if (this.closed) {
      return kafkaStorageError;
    }
    try {
      validateTopicName(topic);
    } catch {
      return invalidRequest;
    }
    if (!Number.isSafeInteger(partition) || partition < 0 || partition > 0x7fff_ffff ||
      typeof logDirectory !== 'string' || !isAbsolute(logDirectory)) {
      return invalidRequest;
    }
    let destinationPath: string;
    try {
      destinationPath = await realpath(logDirectory);
    } catch {
      return kafkaStorageError;
    }
    if (this.closed) {
      return kafkaStorageError;
    }
    const destination = this.storageDirectories.find((directory) => directory.path === destinationPath);
    if (!destination) {
      return kafkaStorageError;
    }
    const record = this.partitionMetadata.get(topic)?.get(partition);
    if (!record || !this.isTopicMetadataCommitted(topic)) {
      return unknownTopicOrPartition;
    }
    const replicaIndex = record.replicas.indexOf(this.identity.nodeId);
    const currentLog = this.topics.get(topic)?.[partition];
    if (replicaIndex < 0) {
      return replicaNotAvailable;
    }
    const key = partitionDirectoryStateKey(record.topicId, partition);
    if (!currentLog) {
      if (this.closed) {
        return kafkaStorageError;
      }
      const previousAssignment = this.localDirectoryAssignments.get(key);
      this.localDirectoryAssignments.set(key, {
        topicId: record.topicId,
        partition,
        directoryId: destination.directoryId,
        pathSuffix: previousAssignment?.directoryId === destination.directoryId
          ? previousAssignment.pathSuffix
          : '',
      });
      try {
        await this.persistDirectoryState();
      } catch {
        if (previousAssignment) {
          this.localDirectoryAssignments.set(key, previousAssignment);
        } else {
          this.localDirectoryAssignments.delete(key);
        }
        return kafkaStorageError;
      }
      return replicaNotAvailable;
    }
    const pendingMove = this.pendingDirectoryMoves.get(key);
    if (pendingMove?.destinationDirectoryId === destination.directoryId) {
      return 0;
    }
    if (pendingMove) {
      try {
        await this.cancelDirectoryMove(key, pendingMove);
      } catch {
        return kafkaStorageError;
      }
    }
    const currentAssignment = this.localDirectoryAssignments.get(key);
    const sourceDirectoryId = currentAssignment?.directoryId ??
      this.configuredDirectoryForPartition(record, partition);
    if (!sourceDirectoryId) {
      return replicaNotAvailable;
    }
    if (sourceDirectoryId === destination.directoryId) {
      return 0;
    }
    if (this.closed) {
      return kafkaStorageError;
    }
    const move: KafkaPendingDirectoryMove = {
      topicId: record.topicId,
      topic,
      partition,
      sourceDirectoryId,
      destinationDirectoryId: destination.directoryId,
      pathSuffix: logDirectoryPathSuffix(destination.directoryId),
    };
    const futurePath = this.partitionPath(topic, partition, destination.directoryId, move.pathSuffix);
    try {
      await removeLogFiles(futurePath);
    } catch {
      return kafkaStorageError;
    }
    this.pendingDirectoryMoves.set(key, move);
    try {
      await this.persistDirectoryState();
      const futureLog = await this.openFutureReplica(move, currentLog);
      this.futureLogs.set(key, futureLog);
      this.startDirectoryMove(key, move);
      this.notifyRecordsAppended();
      return 0;
    } catch {
      this.pendingDirectoryMoves.delete(key);
      this.futureLogs.delete(key);
      await this.persistDirectoryState().catch(() => undefined);
      await removeLogFiles(futurePath).catch(() => undefined);
      return kafkaStorageError;
    }
  }

  get metadataLogEndOffset(): bigint {
    return this.metadataLog?.logEndOffset ?? 0n;
  }

  get metadataLogLastFetchedEpoch(): number {
    return this.metadataLog?.lastFetchedEpoch ?? 0;
  }

  get metadataLogStartOffset(): bigint {
    return this.metadataLog?.logStartOffset ?? 0n;
  }

  get metadataLogHighWatermark(): bigint {
    return this.metadataLogHighWatermarkValue;
  }

  get latestMetadataSnapshot(): {
    readonly endOffset: bigint;
    readonly epoch: number;
    readonly sizeBytes: bigint;
    readonly path: string;
  } | undefined {
    const snapshot = this.metadataSnapshotValue;
    if (!snapshot) {
      return undefined;
    }
    return {
      endOffset: snapshot.endOffset,
      epoch: snapshot.epoch,
      sizeBytes: snapshot.sizeBytes,
      path: snapshot.path,
    };
  }

  async readMetadataSnapshotChunk(
    snapshotId: { readonly endOffset: bigint; readonly epoch: number },
    position: bigint,
    maxBytes: number,
  ): Promise<{ readonly size: bigint; readonly position: bigint; readonly records: Uint8Array } | undefined> {
    this.assertOpen();
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
      throw new KafkaProtocolError('Kafka metadata snapshot maxBytes must be a non-negative INT32');
    }
    const snapshot = this.metadataSnapshotValue;
    if (!snapshot || snapshot.endOffset !== snapshotId.endOffset || snapshot.epoch !== snapshotId.epoch ||
      position < 0n || position >= snapshot.sizeBytes || position > BigInt(Number.MAX_SAFE_INTEGER)) {
      return undefined;
    }
    const remainingBytes = snapshot.sizeBytes - position;
    const length = remainingBytes > BigInt(maxBytes) ? maxBytes : Number(remainingBytes);
    const buffer = Buffer.alloc(length);
    let file: FileHandle | undefined;
    try {
      file = await open(snapshot.path, 'r');
      const result = await file.read(buffer, 0, length, Number(position));
      if (result.bytesRead !== length) {
        throw new KafkaProtocolError('Kafka metadata snapshot ended before its recorded size');
      }
      return { size: snapshot.sizeBytes, position, records: buffer };
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return undefined;
      }
      throw cause;
    } finally {
      await file?.close();
    }
  }

  installMetadataSnapshot(
    snapshotId: { readonly endOffset: bigint; readonly epoch: number },
    readChunk: KafkaMetadataSnapshotChunkReader,
    canInstall: () => boolean,
  ): Promise<void> {
    this.assertOpen();
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.metadataSnapshotTask?.catch(() => false);
      const metadataLog = this.metadataLog;
      if (!metadataLog || snapshotId.endOffset <= metadataLog.logEndOffset ||
        snapshotId.endOffset < this.metadataLogHighWatermarkValue ||
        snapshotId.endOffset > 0x7fff_ffff_ffff_ffffn ||
        !Number.isSafeInteger(snapshotId.epoch) || snapshotId.epoch < 0 || snapshotId.epoch > 0x7fff_ffff) {
        throw new KafkaProtocolError('Kafka metadata snapshot ID cannot replace this metadata log');
      }
      if (!canInstall()) {
        return;
      }

      const finalPath = this.metadataSnapshotPath(snapshotId.endOffset, snapshotId.epoch);
      const downloadPath = `${finalPath}.${process.pid}.${randomBytes(8).toString('hex')}.download.tmp`;
      let downloadFile: FileHandle | undefined;
      let downloadInstalled = false;
      try {
        downloadFile = await open(downloadPath, 'wx', 0o600);
        let snapshotSize: bigint | undefined;
        let position = 0n;
        const maxChunkBytes = Math.min(8 * 1024 * 1024, this.options.maxBatchBytes);
        while (snapshotSize === undefined || position < snapshotSize) {
          const chunk = await readChunk(position, maxChunkBytes);
          if (snapshotSize === undefined) {
            snapshotSize = chunk.size;
            if (snapshotSize < 1n || snapshotSize > BigInt(Number.MAX_SAFE_INTEGER)) {
              throw new KafkaProtocolError('Kafka metadata snapshot exceeds the supported file size');
            }
          }
          const records = chunk.records;
          if (chunk.size !== snapshotSize || chunk.position !== position || records === null ||
            records.byteLength === 0 || records.byteLength > maxChunkBytes ||
            BigInt(records.byteLength) > snapshotSize - position ||
            position > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new KafkaProtocolError('Kafka metadata snapshot contains an invalid chunk sequence');
          }
          let bytesWritten = 0;
          while (bytesWritten < records.byteLength) {
            const result = await downloadFile.write(
              records,
              bytesWritten,
              records.byteLength - bytesWritten,
              Number(position) + bytesWritten,
            );
            if (result.bytesWritten <= 0) {
              throw new KafkaProtocolError('Kafka metadata snapshot chunk could not be written completely');
            }
            bytesWritten += result.bytesWritten;
          }
          position += BigInt(records.byteLength);
        }
        if (snapshotSize === undefined || position !== snapshotSize || !canInstall()) {
          return;
        }
        await downloadFile.sync();
        await downloadFile.close();
        downloadFile = undefined;
        const { snapshot, sizeBytes } = await decodeKafkaMetadataSnapshotFile(downloadPath);
        if (sizeBytes !== snapshotSize) {
          throw new KafkaProtocolError('Kafka metadata snapshot file size changed during validation');
        }
        if (snapshot.leaderEpoch !== snapshotId.epoch) {
          throw new KafkaProtocolError('Kafka metadata snapshot batches do not match the requested snapshot epoch');
        }
        if (snapshot.lastContainedLogTimestamp > BigInt(Number.MAX_SAFE_INTEGER)) {
          throw new KafkaProtocolError('Kafka metadata snapshot timestamp exceeds the supported safe integer range');
        }
        await rename(downloadPath, finalPath);
        downloadInstalled = true;
        const directory = await open(dirname(finalPath), 'r');
        try {
          await directory.sync();
        } finally {
          await directory.close();
        }
        if (!canInstall()) {
          return;
        }

        this.metadataLog = await metadataLog.installSnapshotBase(snapshotId.endOffset, snapshotId.epoch);
        this.metadataSnapshotValue = {
          endOffset: snapshotId.endOffset,
          epoch: snapshotId.epoch,
          lastContainedLogTimestamp: snapshot.lastContainedLogTimestamp,
          path: finalPath,
          sizeBytes,
          bytesAtCreation: 0n,
        };
        this.metadataSnapshotCheckStartedAt = BigInt(Date.now());
        this.resetMetadataLogHighWatermark(snapshotId.endOffset);
        await this.rebuildMetadataState();
        this.notifyRecordsAppended();
      } finally {
        await downloadFile?.close();
        if (!downloadInstalled) {
          await unlink(downloadPath).catch(() => undefined);
        }
      }
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  maybeCreateMetadataSnapshot(): Promise<boolean> {
    if (this.metadataSnapshotTask) {
      return this.metadataSnapshotTask;
    }
    const task = this.topicCreationTail.then(() => this.createMetadataSnapshotIfNeeded());
    this.metadataSnapshotTask = task;
    this.topicCreationTail = task.then(() => undefined, () => undefined);
    void task.then(() => {
      if (this.metadataSnapshotTask === task) {
        this.metadataSnapshotTask = undefined;
      }
    }, () => {
      if (this.metadataSnapshotTask === task) {
        this.metadataSnapshotTask = undefined;
      }
    });
    return task;
  }

  appendBrokerRegistrationRecord(
    record: KafkaBrokerRegistrationRecord,
    timeoutMs = 30_000,
    assignBrokerEpoch = false,
  ): Promise<{ readonly brokerEpoch: bigint; readonly endOffset: bigint }> {
    return this.appendBrokerMetadataRecord(record, timeoutMs, assignBrokerEpoch);
  }

  appendBrokerRegistrationChangeRecord(
    record: KafkaBrokerRegistrationChangeRecord,
    timeoutMs = 30_000,
  ): Promise<bigint> {
    return this.appendBrokerMetadataRecord(record, timeoutMs, false).then(({ endOffset }) => endOffset);
  }

  unregisterBroker(
    brokerId: number,
    timeoutMs = 30_000,
  ): Promise<'unregistered' | 'not-registered' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(brokerId) || brokerId < 0 || brokerId > 0x7fff_ffff ||
      !Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker unregistration has an invalid broker ID or timeout');
    }
    const operation = this.topicCreationTail.then(async (): Promise<'unregistered' | 'not-registered' | 'timeout'> => {
      this.assertOpen();
      const registration = this.brokerRegistrationState.get(brokerId);
      if (!registration) {
        return this.getBrokerRegistration(brokerId) ? 'timeout' : 'not-registered';
      }
      const metadataLog = this.metadataLog;
      if (!metadataLog) {
        throw new KafkaProtocolError('Kafka metadata log is not open');
      }
      const activeBrokerIds = new Set([...this.brokerRegistrationState.values()]
        .filter(({ fenced, inControlledShutdown }) => !fenced && !inControlledShutdown)
        .map(({ brokerId: activeBrokerId }) => activeBrokerId));
      activeBrokerIds.delete(brokerId);
      const elrEnabled = this.getFeatureLevel('eligible.leader.replicas.version') > 0;
      const records: KafkaMetadataRecord[] = [];
      const changedTopics = new Set<string>();
      for (const [topicName, partitions] of this.partitionMetadata) {
        for (const partition of partitions.values()) {
          const currentElr = partition.eligibleLeaderReplicas ?? [];
          const currentLastKnownElr = partition.lastKnownElr ?? [];
          if (!partition.isr.includes(brokerId) && !currentElr.includes(brokerId)) {
            continue;
          }
          let nextIsr = partition.isr.filter((replica) => replica !== brokerId);
          let nextElr: readonly number[];
          let nextLastKnownElr: readonly number[];
          if (!elrEnabled || nextIsr.length >= 1) {
            nextElr = [];
            nextLastKnownElr = [];
          } else {
            const elrCandidates = new Set([...currentElr, ...partition.isr]);
            nextElr = [...elrCandidates].filter((replica) => replica !== brokerId && !nextIsr.includes(replica));
            const lastKnownCandidates = new Set([...elrCandidates, ...currentLastKnownElr]);
            nextLastKnownElr = [...lastKnownCandidates].filter((replica) =>
              replica !== brokerId && !nextIsr.includes(replica) && !nextElr.includes(replica));
          }
          const isValidLeader = (replica: number): boolean => activeBrokerIds.has(replica) &&
            (nextIsr.includes(replica) || (nextIsr.length === 0 && nextElr.includes(replica)));
          let nextLeader = partition.leader;
          const candidateLeader = isValidLeader(partition.leader)
            ? partition.leader
            : partition.replicas.find(isValidLeader) ?? -1;
          if (candidateLeader !== partition.leader) {
            nextLeader = candidateLeader;
            if (candidateLeader >= 0 && nextIsr.length === 0 && nextElr.includes(candidateLeader)) {
              nextIsr = [candidateLeader];
              nextElr = nextElr.filter((replica) => replica !== candidateLeader);
            }
          }
          if (nextLeader === -1 && partition.leader >= 0 && currentLastKnownElr.length === 0 && elrEnabled) {
            nextLastKnownElr = [partition.leader];
          } else if (nextLeader >= 0 && currentLastKnownElr.length > 0) {
            nextLastKnownElr = [];
          }
          const isrChanged = nextIsr.length !== partition.isr.length ||
            nextIsr.some((replica, index) => replica !== partition.isr[index]);
          const elrChanged = nextElr.length !== currentElr.length ||
            nextElr.some((replica, index) => replica !== currentElr[index]);
          const lastKnownElrChanged = nextLastKnownElr.length !== currentLastKnownElr.length ||
            nextLastKnownElr.some((replica, index) => replica !== currentLastKnownElr[index]);
          records.push({
            type: 'partition-change',
            topicId: partition.topicId,
            partitionId: partition.partitionId,
            isr: isrChanged ? nextIsr : null,
            leader: nextLeader === partition.leader ? -2 : nextLeader,
            ...(elrChanged ? { eligibleLeaderReplicas: nextElr } : {}),
            ...(lastKnownElrChanged ? { lastKnownElr: nextLastKnownElr } : {}),
          });
          changedTopics.add(topicName);
        }
      }
      records.push({ type: 'unregister-broker', brokerId, brokerEpoch: registration.brokerEpoch });
      const previousEndOffset = metadataLog.logEndOffset;
      await this.appendMetadataRecords(records);
      const endOffset = metadataLog.logEndOffset;
      records.forEach((record, index) => this.applyMetadataRecord(record, previousEndOffset + BigInt(index + 1)));
      for (const topicName of changedTopics) {
        this.topicMetadataEndOffsets.set(topicName, endOffset);
      }
      this.notifyRecordsAppended();
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        this.scheduleTopicReconciliationAtCommit(endOffset);
        return 'timeout';
      }
      await this.openLocalTopicPartitions();
      this.notifyRecordsAppended();
      return 'unregistered';
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendFeatureLevelRecords(records: readonly KafkaFeatureLevelRecord[], timeoutMs: number): Promise<bigint> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      records.some((record) => record.type !== 'feature-level' || record.name.length === 0 ||
        record.featureLevel < 0 || record.featureLevel > 0x7fff)) {
      throw new KafkaProtocolError('Kafka feature update has invalid records or commit timeout');
    }
    if (records.length === 0) {
      return Promise.resolve(this.metadataLogEndOffset);
    }
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const firstOffset = this.metadataLogEndOffset;
      await this.appendMetadataRecords(records);
      records.forEach((record, index) => this.applyMetadataRecord(record, firstOffset + BigInt(index + 1)));
      return this.metadataLogEndOffset;
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation.then(async (endOffset) => {
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      return endOffset;
    });
  }

  appendControllerRegistrationRecord(
    record: KafkaControllerRegistrationRecord,
    timeoutMs = 30_000,
  ): Promise<bigint> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      record.type !== 'controller-registration') {
      throw new KafkaProtocolError('Kafka controller registration has invalid records or commit timeout');
    }
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const endOffset = this.metadataLogEndOffset + 1n;
      await this.appendMetadataRecords([record]);
      this.applyMetadataRecord(record, endOffset);
      this.notifyRecordsAppended();
      return this.metadataLogEndOffset;
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation.then(async (endOffset) => {
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      return endOffset;
    });
  }

  unregisterController(
    controllerId: number,
    timeoutMs = 30_000,
  ): Promise<'unregistered' | 'not-registered' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(controllerId) || controllerId < 0 || controllerId > 0x7fff_ffff ||
      !Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka controller unregistration has an invalid controller ID or timeout');
    }
    const operation = this.topicCreationTail.then(async (): Promise<'unregistered' | 'not-registered' | 'timeout'> => {
      this.assertOpen();
      if (!this.getControllerRegistration(controllerId)) {
        return 'not-registered';
      }
      const metadataLog = this.metadataLog;
      if (!metadataLog) {
        throw new KafkaProtocolError('Kafka metadata log is not open');
      }
      const record: KafkaUnregisterControllerRecord = { type: 'unregister-controller', controllerId };
      await this.appendMetadataRecords([record]);
      const endOffset = metadataLog.logEndOffset;
      this.applyMetadataRecord(record, endOffset);
      this.notifyRecordsAppended();
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        return 'timeout';
      }
      this.notifyRecordsAppended();
      return 'unregistered';
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private appendBrokerMetadataRecord(
    record: KafkaBrokerRegistrationRecord | KafkaBrokerRegistrationChangeRecord,
    timeoutMs: number,
    assignBrokerEpoch: boolean,
  ): Promise<{ readonly brokerEpoch: bigint; readonly endOffset: bigint }> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker registration commit timeout must be a non-negative INT32');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const appendedRecord: KafkaBrokerRegistrationRecord | KafkaBrokerRegistrationChangeRecord =
        record.type === 'broker-registration' && assignBrokerEpoch
          ? { ...record, brokerEpoch: this.metadataLogEndOffset }
          : record;
      await this.appendMetadataRecords([appendedRecord]);
      const endOffset = this.metadataLogEndOffset;
      this.applyMetadataRecord(appendedRecord, endOffset);
      return {
        brokerEpoch: appendedRecord.brokerEpoch,
        endOffset,
      };
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (!await this.waitForMetadataHighWatermark(result.endOffset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      return result;
    });
  }

  allocateProducerIdBlock(brokerId: number, brokerEpoch: bigint): Promise<{
    readonly producerIdStart: bigint;
    readonly producerIdLen: number;
  }> {
    this.assertOpen();
    const operation = this.producerIdAllocationTail.then(async () => {
      this.assertOpen();
      if (!this.getConfiguredBrokerIds().includes(brokerId)) {
        throw new KafkaProtocolError(`Kafka broker ID ${brokerId} is not in the configured broker set`);
      }
      if (!Number.isSafeInteger(brokerId) || brokerId < 0 || brokerEpoch < -1n || brokerEpoch > maxProducerId) {
        throw new KafkaProtocolError('Kafka producer ID range request has an invalid broker identity');
      }
      const registration = this.getBrokerRegistration(brokerId);
      if (!registration || registration.brokerEpoch !== brokerEpoch) {
        throw new KafkaBrokerError(
          staleBrokerEpoch,
          `Kafka producer ID range request used a stale epoch for broker ${brokerId}`,
        );
      }
      const start = this.nextProducerIdValue;
      if (start > maxProducerId - BigInt(producerIdBlockSize)) {
        throw new KafkaProtocolError('Kafka producer ID space is exhausted');
      }
      const nextProducerId = start + BigInt(producerIdBlockSize);
      const record: KafkaMetadataRecord = {
        type: 'producer-ids',
        brokerId,
        brokerEpoch,
        nextProducerId,
      };
      const preparation = this.topicCreationTail.then(async () => {
        this.assertOpen();
        const appliedRegistration = this.getAppliedBrokerRegistration(brokerId);
        if (!appliedRegistration || appliedRegistration.brokerEpoch !== brokerEpoch) {
          throw new KafkaBrokerError(
            staleBrokerEpoch,
            `Kafka producer ID range request used a stale epoch for broker ${brokerId}`,
          );
        }
        await this.appendMetadataRecords([record]);
        this.applyMetadataRecord(record);
        return this.metadataLogEndOffset;
      });
      this.topicCreationTail = preparation.then(() => undefined, () => undefined);
      const endOffset = await preparation;
      if (!await this.waitForMetadataHighWatermark(endOffset, 30_000)) {
        throw new KafkaProtocolError('Timed out waiting for the Kafka producer ID range to commit');
      }
      return { producerIdStart: start, producerIdLen: producerIdBlockSize };
    });
    this.producerIdAllocationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  get maxBatchBytes(): number {
    return this.options.maxBatchBytes;
  }

  fetchMetadataLog(
    offset: bigint,
    maxBytes: number,
    maxFirstBatchBytes = Number.MAX_SAFE_INTEGER,
  ): Promise<KafkaFetchedBatches> {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      return Promise.reject(new KafkaProtocolError('Kafka metadata log is not open'));
    }
    return metadataLog.fetch(offset, maxBytes, true, 0, undefined, maxFirstBatchBytes);
  }

  async appendMetadataLogAsFollower(recordSet: Uint8Array, leaderEpoch: number): Promise<bigint> {
    await this.topicCreationTail;
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const previousEndOffset = metadataLog.logEndOffset;
    await metadataLog.appendAsFollower(recordSet, leaderEpoch);
    await this.replayMetadataLogFrom(previousEndOffset);
    await this.openLocalTopicPartitions();
    if (metadataLog.logEndOffset !== previousEndOffset) {
      this.notifyRecordsAppended();
    }
    return metadataLog.logEndOffset;
  }

  appendControllerVoterSet(voters: readonly KafkaBootstrapVoter[]): Promise<bigint> {
    this.assertOpen();
    const nextVoters = voters.map((voter) => ({
      ...voter,
      endpoints: voter.endpoints.map((endpoint) => ({ ...endpoint })),
    }));
    validateKafkaBootstrapVoters(nextVoters);
    this.validateControllerVoterDirectories(nextVoters);
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const metadataLog = this.metadataLog;
      if (!metadataLog) {
        throw new KafkaProtocolError('Kafka metadata log is not open');
      }
      const recordOffset = metadataLog.logEndOffset;
      const batch = encodeRecordBatch([{
        key: encodeKafkaControlRecordKey(kafkaVotersControlRecordType),
        value: encodeKafkaVotersRecord(nextVoters),
      }], this.options.maxBatchBytes, {
        partitionLeaderEpoch: this.leaderEpochValue,
        isControlBatch: true,
      });
      await metadataLog.append(batch);
      this.applyControllerVoterSet(nextVoters, recordOffset);
      if (this.isLocalSingleVoter(nextVoters)) {
        this.setMetadataLogHighWatermark(metadataLog.logEndOffset);
      } else {
        this.notifyRecordsAppended();
      }
      return metadataLog.logEndOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation;
  }

  commitPartitionChange(request: KafkaPartitionChangeRequest & { readonly timeoutMs?: number }): Promise<KafkaPartitionChangeResult> {
    const options = request.timeoutMs === undefined ? {} : { timeoutMs: request.timeoutMs };
    return this.commitPartitionChanges([request], options).then((results) => {
      const result = results[0];
      if (!result) {
        throw new KafkaProtocolError('Kafka partition change did not return a result');
      }
      return result;
    });
  }

  commitPartitionChanges(
    requests: readonly KafkaPartitionChangeRequest[],
    options: { readonly timeoutMs?: number } = {},
  ): Promise<readonly KafkaPartitionChangeResult[]> {
    this.assertOpen();
    const timeoutMs = options.timeoutMs ?? 5_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka partition change timeout must be a non-negative INT32');
    }
    const operation = this.topicCreationTail.then(async (): Promise<readonly KafkaPartitionChangeResult[]> => {
      this.assertOpen();
      const results: Array<KafkaPartitionChangeResult | undefined> = Array(requests.length);
      const changes: Array<{
        readonly resultIndex: number;
        readonly topicName: string;
        readonly request: KafkaPartitionChangeRequest;
        readonly change: KafkaPartitionChangeRecord;
      }> = [];
      const seenPartitions = new Set<string>();
      for (let resultIndex = 0; resultIndex < requests.length; resultIndex += 1) {
        const request = requests[resultIndex];
        if (!request) {
          throw new KafkaProtocolError('Kafka partition change request is missing');
        }
        const key = `${request.topicId}:${request.partitionId}`;
        if (seenPartitions.has(key)) {
          throw new KafkaProtocolError(`Kafka partition change request contains duplicate partition ${key}`);
        }
        seenPartitions.add(key);
        const name = this.topicNamesById.get(request.topicId);
        if (name === undefined || !this.isTopicMetadataCommitted(name)) {
          results[resultIndex] = { status: 'missing' };
          continue;
        }
        const current = this.partitionMetadata.get(name)?.get(request.partitionId);
        if (!current) {
          results[resultIndex] = { status: 'missing' };
          continue;
        }
        if (current.leaderEpoch !== request.expectedLeaderEpoch ||
          current.partitionEpoch !== request.expectedPartitionEpoch) {
          results[resultIndex] = { status: 'stale', record: current };
          continue;
        }

        const nextIsr = request.isr ?? current.isr;
        const nextLeader = request.leader ?? current.leader;
        const nextReplicas = request.replicas ?? current.replicas;
        const nextDirectories = request.directories ?? current.directories;
        const nextAddingReplicas = request.addingReplicas ?? current.addingReplicas;
        const nextRemovingReplicas = request.removingReplicas ?? current.removingReplicas;
        if ((request.isr === undefined && request.leader === undefined &&
          request.replicas === undefined && request.addingReplicas === undefined &&
          request.removingReplicas === undefined && request.directories === undefined &&
          request.leaderRecoveryState === undefined) ||
          new Set(nextReplicas).size !== nextReplicas.length || nextReplicas.length === 0 ||
          nextReplicas.some((replica) => !Number.isSafeInteger(replica) || replica < 0) ||
          (nextDirectories.length > 0 && nextDirectories.length !== nextReplicas.length) ||
          new Set(nextIsr).size !== nextIsr.length || nextIsr.length > nextReplicas.length ||
          nextIsr.some((replica) => !nextReplicas.includes(replica)) ||
          new Set(nextAddingReplicas).size !== nextAddingReplicas.length ||
          nextAddingReplicas.some((replica) => !nextReplicas.includes(replica)) ||
          new Set(nextRemovingReplicas).size !== nextRemovingReplicas.length ||
          nextRemovingReplicas.some((replica) => !nextReplicas.includes(replica)) ||
          nextAddingReplicas.some((replica) => nextRemovingReplicas.includes(replica)) ||
          (nextLeader !== -1 && !nextIsr.includes(nextLeader)) || nextLeader < -1 ||
          current.partitionEpoch === 0x7fff_ffff ||
          (request.leader !== undefined && current.leaderEpoch === 0x7fff_ffff) ||
          (request.leaderRecoveryState !== undefined && request.leaderRecoveryState !== 0 &&
            request.leaderRecoveryState !== 1)) {
          throw new KafkaProtocolError(`Kafka partition change request is invalid for ${name}-${request.partitionId}`);
        }

        changes.push({
          resultIndex,
          topicName: name,
          request,
          change: {
            type: 'partition-change',
            partitionId: request.partitionId,
            topicId: request.topicId,
            isr: request.isr ?? null,
            leader: request.leader ?? -2,
            ...(request.replicas === undefined ? {} : { replicas: request.replicas }),
            ...(request.directories === undefined ? {} : { directories: request.directories }),
            ...(request.removingReplicas === undefined ? {} : { removingReplicas: request.removingReplicas }),
            ...(request.addingReplicas === undefined ? {} : { addingReplicas: request.addingReplicas }),
            ...(request.leaderRecoveryState === undefined
              ? {}
              : { leaderRecoveryState: request.leaderRecoveryState }),
          },
        });
      }
      if (changes.length === 0) {
        return results.map((result, index) => {
          if (!result) {
            throw new KafkaProtocolError(`Kafka partition change ${index} did not return a result`);
          }
          return result;
        });
      }
      const metadataLog = this.metadataLog;
      if (!metadataLog) {
        throw new KafkaProtocolError('Kafka metadata log is not open');
      }
      await this.appendMetadataRecords(changes.map(({ change }) => change));
      const changeEndOffset = metadataLog.logEndOffset;
      for (const { topicName, change } of changes) {
        this.applyMetadataRecord(change);
        this.topicMetadataEndOffsets.set(topicName, changeEndOffset);
      }
      this.notifyRecordsAppended();
      if (!await this.waitForMetadataHighWatermark(changeEndOffset, timeoutMs)) {
        this.scheduleTopicReconciliationAtCommit(changeEndOffset);
        for (const { resultIndex, topicName, request } of changes) {
          const record = this.partitionMetadata.get(topicName)?.get(request.partitionId);
          results[resultIndex] = record ? { status: 'timeout', record } : { status: 'missing' };
        }
        return results.map((result, index) => {
          if (!result) {
            throw new KafkaProtocolError(`Kafka partition change ${index} did not return a result`);
          }
          return result;
        });
      }
      await this.openLocalTopicPartitions();
      this.notifyRecordsAppended();
      for (const { resultIndex, topicName, request } of changes) {
        const updated = this.partitionMetadata.get(topicName)?.get(request.partitionId);
        if (!updated) {
          throw new KafkaProtocolError(`Kafka partition change did not update ${topicName}-${request.partitionId}`);
        }
        results[resultIndex] = { status: 'updated', record: updated };
      }
      return results.map((result, index) => {
        if (!result) {
          throw new KafkaProtocolError(`Kafka partition change ${index} did not return a result`);
        }
        return result;
      });
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async appendLeaderChangeRecord(options: {
    readonly leaderId: number;
    readonly voters: readonly { readonly nodeId: number }[];
    readonly grantingVoters: readonly number[];
    readonly epoch: number;
  }): Promise<bigint> {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    this.setLeaderEpoch(options.epoch);
    const controlRecord = encodeKafkaLeaderChangeControlRecord(options);
    const batch = encodeRecordBatch(
      [{ ...controlRecord, timestamp: Date.now() }],
      this.options.maxBatchBytes,
      { partitionLeaderEpoch: options.epoch, isControlBatch: true },
    );
    await metadataLog.appendInternalControlBatch(batch, options.epoch);
    if (this.isLocalSingleVoter(this.controllerVotersValue)) {
      this.setMetadataLogHighWatermark(metadataLog.logEndOffset);
    } else {
      this.notifyRecordsAppended();
    }
    return metadataLog.logEndOffset;
  }

  async truncateMetadataLog(offset: bigint): Promise<void> {
    await this.topicCreationTail;
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    if (offset < this.committedMetadataViewOffset) {
      throw new KafkaProtocolError('Kafka metadata log cannot truncate below its high watermark');
    }
    const previousEndOffset = metadataLog.logEndOffset;
    await metadataLog.truncateTo(offset);
    for (const pendingOffset of this.pendingTopicReconciliationOffsets) {
      if (pendingOffset > offset) {
        this.pendingTopicReconciliationOffsets.delete(pendingOffset);
      }
    }
    if (metadataLog.logEndOffset !== previousEndOffset) {
      await this.removeMetadataSnapshotsAfter(offset);
      await this.rebuildMetadataState();
    }
    if (metadataLog.logEndOffset !== previousEndOffset) {
      this.notifyRecordsAppended();
    }
  }

  validateMetadataFetchOffsetAndEpoch(
    offset: bigint,
    epoch: number,
  ): { readonly epoch: number; readonly endOffset: bigint } | undefined {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    return metadataLog.validateOffsetAndEpoch(offset, epoch);
  }

  setLeaderEpoch(epoch: number): void {
    if (!Number.isSafeInteger(epoch) || epoch < 0 || epoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka controller leader epoch must be a non-negative INT32');
    }
    this.leaderEpochValue = epoch;
  }

  resetMetadataLogHighWatermark(offset: bigint): void {
    if (offset < 0n || offset > this.metadataLogEndOffset) {
      throw new KafkaProtocolError('Kafka metadata log high watermark must be within the log bounds');
    }
    this.metadataLogHighWatermarkValue = offset;
    this.notifyRecordsAppended();
  }

  setMetadataLogHighWatermark(offset: bigint): void {
    if (offset < this.metadataLogHighWatermarkValue || offset > this.metadataLogEndOffset) {
      throw new KafkaProtocolError('Kafka metadata log high watermark must advance within the log bounds');
    }
    if (offset !== this.metadataLogHighWatermarkValue) {
      this.metadataLogHighWatermarkValue = offset;
      if (offset > this.committedMetadataViewOffset) {
        this.committedMetadataViewOffset = offset;
        this.compactCommittedMetadataHistories();
      }
      this.reconcileCommittedTopicChanges(offset);
      this.notifyRecordsAppended();
      this.scheduleCommittedTopicDeleteCleanup();
    }
  }

  async cleanupCommittedTopicDeletes(): Promise<void> {
    return this.queueCommittedTopicDeleteCleanup(true);
  }

  reconcileLocalTopicPartitions(): Promise<void> {
    this.assertOpen();
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.openLocalTopicPartitions();
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private queueCommittedTopicDeleteCleanup(reopenLocalTopics: boolean): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    const cleanup = this.topicDeletionCleanupTail.then(async () => {
      if (!this.closed && await this.cleanupCommittedTopicDeletesInternal()) {
        if (!reopenLocalTopics || this.closed) {
          return;
        }
        await this.openLocalTopicPartitions();
      }
    });
    this.topicDeletionCleanupTail = cleanup.then(() => undefined, () => undefined);
    return cleanup;
  }

  private scheduleCommittedTopicDeleteCleanup(): void {
    if (this.closed) {
      return;
    }
    void this.cleanupCommittedTopicDeletes().catch(() => undefined);
  }

  private scheduleTopicReconciliationAtCommit(offset: bigint): void {
    if (offset <= this.metadataLogHighWatermarkValue) {
      this.queueTopicReconciliation();
      return;
    }
    this.pendingTopicReconciliationOffsets.add(offset);
  }

  private reconcileCommittedTopicChanges(offset: bigint): void {
    let hasCommittedChanges = false;
    for (const pendingOffset of this.pendingTopicReconciliationOffsets) {
      if (pendingOffset <= offset) {
        this.pendingTopicReconciliationOffsets.delete(pendingOffset);
        hasCommittedChanges = true;
      }
    }
    if (hasCommittedChanges) {
      this.queueTopicReconciliation();
    }
  }

  private queueTopicReconciliation(): void {
    if (this.closed) {
      return;
    }
    const operation = this.topicCreationTail.then(async () => {
      if (!this.closed) {
        await this.openLocalTopicPartitions();
      }
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    void operation.catch(() => undefined);
  }

  private async cleanupCommittedTopicDeletesInternal(): Promise<boolean> {
    let cleaned = false;
    for (const [topicId, deletion] of this.pendingTopicDeletes) {
      if (deletion.offset > this.metadataLogHighWatermarkValue) {
        continue;
      }
      const openedTopicId = this.topicLogIds.get(deletion.name);
      if (openedTopicId !== undefined && openedTopicId !== topicId) {
        throw new KafkaProtocolError(`Kafka topic ${deletion.name} was recreated before its local files were removed`);
      }
      let directoryStateChanged = false;
      for (const [key, move] of [...this.pendingDirectoryMoves]) {
        if (move.topicId === topicId) {
          await this.cancelDirectoryMove(key, move);
          directoryStateChanged = true;
        }
      }
      for (const [key, assignment] of this.localDirectoryAssignments) {
        if (assignment.topicId === topicId) {
          this.localDirectoryAssignments.delete(key);
          directoryStateChanged = true;
        }
      }
      const partitions = this.topics.get(deletion.name) ?? [];
      await Promise.all(partitions.map((partition) => partition?.close()));
      this.topics.delete(deletion.name);
      this.topicLogIds.delete(deletion.name);
      await Promise.all(this.storageDirectories.map((directory) =>
        rm(join(directory.path, 'topics', Buffer.from(deletion.name, 'utf8').toString('hex')),
          { recursive: true, force: true })));
      this.pendingTopicDeletes.delete(topicId);
      if (directoryStateChanged) {
        await this.persistDirectoryState();
      }
      cleaned = true;
      if (!this.partitionCounts.has(deletion.name)) {
        this.topicMetadataEndOffsets.delete(deletion.name);
      }
    }
    return cleaned;
  }

  notifyRecordsAppended(): void {
    this.dataGenerationValue += 1;
    for (const resolve of this.dataWaiters) {
      resolve();
    }
    this.dataWaiters.clear();
  }

  waitForDataAfter(generation: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    if (generation !== this.dataGenerationValue || this.closed || timeoutMs <= 0 || signal?.aborted) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const finish = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        this.dataWaiters.delete(finish);
        signal?.removeEventListener('abort', finish);
        resolve();
      };
      this.dataWaiters.add(finish);
      signal?.addEventListener('abort', finish, { once: true });
      timer = setTimeout(finish, timeoutMs);
      if (generation !== this.dataGenerationValue || this.closed) {
        finish();
      }
    });
  }

  async waitForHighWatermark(
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (partitionLog.highWatermark >= offset) {
      return true;
    }
    if (partitionLog.logEndOffset < offset) {
      return false;
    }
    const deadline = Date.now() + timeoutMs;
    while (partitionLog.highWatermark < offset) {
      if (signal?.aborted || this.closed || partitionLog.logEndOffset < offset) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      const generation = this.dataGenerationValue;
      if (partitionLog.highWatermark >= offset) {
        return true;
      }
      await this.waitForDataAfter(generation, remainingMs, signal);
    }
    return true;
  }

  async waitForMetadataHighWatermark(offset: bigint, timeoutMs: number): Promise<boolean> {
    if (this.metadataLogHighWatermarkValue >= offset) {
      return true;
    }
    const deadline = Date.now() + timeoutMs;
    while (!this.closed && this.metadataLogHighWatermarkValue < offset) {
      if (this.metadataLogEndOffset < offset) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      const generation = this.dataGenerationValue;
      await this.waitForDataAfter(generation, remainingMs);
    }
    return this.metadataLogHighWatermarkValue >= offset;
  }

  async ensureTopic(
    name: string,
    partitions = this.options.defaultPartitions,
    timeoutMs = 30_000,
  ): Promise<readonly (KafkaPartitionLog | undefined)[]> {
    const result = await this.createTopicOperation(name, partitions, true, timeoutMs);
    if (!result.committed) {
      throw new KafkaMetadataCommitTimeoutError(name);
    }
    return this.topics.get(name) ?? [];
  }

  createTopic(name: string, partitionCount: number): Promise<readonly KafkaPartitionLog[]> {
    return this.createTopicOperation(name, partitionCount, false, 30_000).then(({ partitions, committed }) => {
      if (!committed) {
        throw new KafkaMetadataCommitTimeoutError(name);
      }
      return partitions;
    });
  }

  createTopicIfAbsent(
    name: string,
    partitionCount: number,
    timeoutMs = 30_000,
    replicationFactor = this.options.defaultReplicationFactor ?? 1,
    assignments?: readonly (readonly number[])[],
    topicConfigs?: ReadonlyMap<string, string>,
  ): Promise<KafkaTopicCreationResult> {
    return this.createTopicOperation(name, partitionCount, true, timeoutMs, replicationFactor, assignments, topicConfigs);
  }

  createPartitions(
    name: string,
    targetCount: number,
    timeoutMs: number,
    assignments: readonly (readonly number[])[] | null,
    validateOnly: boolean,
  ): Promise<KafkaTopicPartitionExpansionResult> {
    this.assertOpen();
    validateTopicName(name);
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka partition expansion timeout must be a non-negative INT32');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const currentCount = this.partitionCounts.get(name);
      if (currentCount === undefined || !this.isTopicMetadataCommitted(name)) {
        return { status: 'missing' } as const;
      }
      if (!Number.isSafeInteger(targetCount) || targetCount < 1 || targetCount > 0x7fff_ffff ||
        targetCount <= currentCount) {
        return { status: 'invalid-count', currentCount } as const;
      }

      const additional = targetCount - currentCount;
      if (additional > 10_000) {
        return { status: 'too-many' } as const;
      }
      const topicId = this.topicIds.get(name);
      const firstPartition = this.partitionMetadata.get(name)?.get(0);
      if (!topicId || !firstPartition || firstPartition.replicas.length < 1) {
        throw new KafkaProtocolError(`Kafka topic metadata for ${name} has no partition assignments`);
      }
      const replicationFactor = firstPartition.replicas.length;
      if (replicationFactor > (this.options.brokerIds ?? [this.options.nodeId]).length) {
        return {
          status: 'invalid-assignment',
          message: `Topic ${name} has a replication factor larger than the configured broker set.`,
        } as const;
      }
      if (assignments !== null && (assignments.length !== additional || assignments.some((replicas) =>
        replicas.length !== replicationFactor || new Set(replicas).size !== replicas.length ||
        replicas.some((brokerId) => !(this.options.brokerIds ?? [this.options.nodeId]).includes(brokerId))))) {
        return {
          status: 'invalid-assignment',
          message: `Partition assignments must specify ${additional} partitions with ${replicationFactor} unique configured brokers each.`,
        } as const;
      }

      if (validateOnly) {
        return { status: 'validated', partitionCount: targetCount, committed: true } as const;
      }

      const records = this.buildPartitionRecords(topicId, currentCount, additional, replicationFactor, assignments ?? undefined);
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      const metadataEndOffset = this.metadataLogEndOffset;
      this.topicMetadataEndOffsets.set(name, metadataEndOffset);
      await this.openLocalTopicPartitions();
      this.notifyRecordsAppended();
      return { status: 'pending', partitionCount: targetCount, metadataEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result): Promise<KafkaTopicPartitionExpansionResult> => {
      if (result.status !== 'pending') {
        return result;
      }
      const committed = await this.waitForMetadataHighWatermark(result.metadataEndOffset, timeoutMs);
      if (committed) {
        await this.reconcileLocalTopicPartitions();
        return { status: 'expanded', partitionCount: result.partitionCount, committed: true };
      }
      this.scheduleTopicReconciliationAtCommit(result.metadataEndOffset);
      return { status: 'timeout', partitionCount: result.partitionCount };
    });
  }

  deleteTopic(
    name: string | null,
    timeoutMs: number,
    expectedTopicId?: string,
  ): Promise<KafkaTopicDeletionResult> {
    this.assertOpen();
    if (name !== null) {
      validateTopicName(name);
    }
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka topic deletion timeout must be a non-negative INT32');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      let topicName = name;
      if (expectedTopicId !== undefined) {
        const idName = this.topicNamesById.get(expectedTopicId);
        if (idName === undefined || !this.partitionCounts.has(idName) || !this.isTopicMetadataCommitted(idName)) {
          return { status: 'unknown-topic-id' } as const;
        }
        topicName = idName;
      }
      if (topicName === null) {
        return { status: 'missing' } as const;
      }
      const topicId = this.topicIds.get(topicName);
      if (!topicId || !this.partitionCounts.has(topicName) || !this.isTopicMetadataCommitted(topicName)) {
        return expectedTopicId === undefined
          ? { status: 'missing' } as const
          : { status: 'unknown-topic-id' } as const;
      }
      if (expectedTopicId !== undefined && topicId !== expectedTopicId) {
        return { status: 'unknown-topic-id' } as const;
      }

      const record: KafkaRemoveTopicRecord = { type: 'remove-topic', topicId };
      await this.appendMetadataRecords([record]);
      this.applyMetadataRecord(record);
      const metadataEndOffset = this.metadataLogEndOffset;
      this.topicMetadataEndOffsets.set(topicName, metadataEndOffset);
      this.pendingTopicDeletes.set(topicId, { name: topicName, offset: metadataEndOffset });
      await this.openLocalTopicPartitions();
      this.notifyRecordsAppended();
      this.scheduleCommittedTopicDeleteCleanup();
      return { status: 'pending', topicId, metadataEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result): Promise<KafkaTopicDeletionResult> => {
      if (result.status !== 'pending') {
        return result;
      }
      if (!await this.waitForMetadataHighWatermark(result.metadataEndOffset, timeoutMs)) {
        return { status: 'timeout', topicId: result.topicId };
      }
      await this.cleanupCommittedTopicDeletes();
      return { status: 'deleted', topicId: result.topicId };
    });
  }

  private createTopicOperation(
    name: string,
    partitionCount: number,
    allowDifferentExistingCount: boolean,
    timeoutMs: number,
    replicationFactor = this.options.defaultReplicationFactor ?? 1,
    assignments?: readonly (readonly number[])[],
    topicConfigs?: ReadonlyMap<string, string>,
  ): Promise<KafkaTopicCreationResult> {
    this.assertOpen();
    validateTopicName(name);
    if (!Number.isSafeInteger(partitionCount) || partitionCount < 1 || partitionCount > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka topic partition count must be a positive INT32');
    }
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka topic metadata commit timeout must be a non-negative INT32');
    }
    const brokerIds = this.options.brokerIds ?? [this.options.nodeId];
    if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > brokerIds.length) {
      throw new KafkaProtocolError('Kafka topic replication factor must fit the configured broker set');
    }
    if (assignments && (assignments.length !== partitionCount || assignments.some((assignment) =>
      assignment.length !== replicationFactor || new Set(assignment).size !== assignment.length ||
      assignment.some((brokerId) => !brokerIds.includes(brokerId))))) {
      throw new KafkaProtocolError('Kafka topic replica assignments do not match the configured brokers');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.waitForPendingTopicDelete(name, timeoutMs);
      const existing = this.partitionCounts.has(name);
      if (existing) {
        const existingPartitions = this.topics.get(name) ?? [];
        if (allowDifferentExistingCount || this.partitionCounts.get(name) === partitionCount) {
          const metadataEndOffset = this.topicMetadataEndOffsets.get(name);
          if (metadataEndOffset === undefined) {
            throw new KafkaProtocolError(`Kafka metadata log has no commit offset for topic ${name}`);
          }
          return {
            partitions: existingPartitions.filter((partition): partition is KafkaPartitionLog => partition !== undefined),
            created: false,
            metadataEndOffset,
          };
        }
        throw new KafkaProtocolError(
          `Kafka topic ${name} already exists with ${this.partitionCounts.get(name) ?? 0} partitions`,
        );
      }
      const records = this.buildTopicRecords(name, partitionCount, replicationFactor, assignments, topicConfigs);
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      const metadataEndOffset = this.metadataLogEndOffset;
      this.topicMetadataEndOffsets.set(name, metadataEndOffset);
      await this.openLocalTopicPartitions();
      const partitions = (this.topics.get(name) ?? [])
        .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
      this.notifyRecordsAppended();
      return { partitions, created: true, metadataEndOffset };
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async ({ partitions, created, metadataEndOffset }) => {
      const committed = await this.waitForMetadataHighWatermark(metadataEndOffset, timeoutMs);
      if (committed) {
        await this.reconcileLocalTopicPartitions();
      } else {
        this.scheduleTopicReconciliationAtCommit(metadataEndOffset);
      }
      const reconciledPartitions = (this.topics.get(name) ?? [])
        .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
      return {
        partitions: reconciledPartitions.length > 0 ? reconciledPartitions : partitions,
        created,
        committed,
      };
    });
  }

  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    if (this.retentionTimer) {
      clearInterval(this.retentionTimer);
      this.retentionTimer = undefined;
    }
    await Promise.all([...this.directoryMoveRequestTails.values()]);
    const moveWorkers = [...this.directoryMoveWorkers.values()];
    for (const worker of moveWorkers) {
      worker.controller.abort();
    }
    for (const resolve of this.dataWaiters) {
      resolve();
    }
    this.dataWaiters.clear();
    await this.topicCreationTail;
    await this.topicDeletionCleanupTail;
    await this.retentionTask;
    await this.metadataSnapshotTask?.catch(() => undefined);
    await Promise.all(moveWorkers.map((worker) => worker.task));
    await this.directoryStateTail;
    const logs = [...this.topics.values()].flat().filter((log): log is KafkaPartitionLog => log !== undefined);
    for (const log of this.futureLogs.values()) {
      logs.push(log);
    }
    if (this.metadataLog) {
      logs.push(this.metadataLog);
    }
    await Promise.all(logs.map((log) => log.close()));
    await this.appendSyncCoordinator.close();
    this.topics.clear();
    this.topicLogIds.clear();
    this.topicMetadataEndOffsets.clear();
    this.topicConfigs.clear();
    this.unavailablePartitionPaths.clear();
    this.topicMetadataHistory.clear();
    this.clientMetricsConfigHistory.clear();
    this.partitionMetadataHistory.clear();
    this.pendingTopicDeletes.clear();
    this.pendingDirectoryMoves.clear();
    this.futureLogs.clear();
    this.localDirectoryAssignments.clear();
    this.directoryMoveWorkers.clear();
    this.directoryMoveRequestTails.clear();
    this.metadataLog = undefined;
  }

  private async recover(): Promise<void> {
    const metadataLog = await KafkaPartitionLog.open({
      path: this.metadataLogPath(),
      topic: '__cluster_metadata',
      partition: 0,
      maxBatchBytes: this.options.maxBatchBytes,
      ...(this.options.producerIdExpirationMs === undefined ? {} : {
        producerIdExpirationMs: this.options.producerIdExpirationMs,
      }),
      ...(this.options.logSegmentBytes === undefined ? {} : { logSegmentBytes: this.options.logSegmentBytes }),
      logSegmentMs: this.options.logSegmentMs ?? defaultLogSegmentMs,
      appendBatchWindowMs: this.options.logAppendSyncIntervalMs ?? 1,
    }, (files, appendWindowElapsed) => this.appendSyncCoordinator.sync(files, appendWindowElapsed));
    this.metadataLog = metadataLog;
    await this.replayMetadataLog(metadataLog);

    const legacy = await this.readLegacyMetadata();
    if (legacy) {
      for (const topic of legacy.topics) {
        const existingPartitionCount = this.partitionCounts.get(topic.name);
        if (existingPartitionCount !== undefined) {
          if (existingPartitionCount !== topic.partitionCount) {
            throw new KafkaProtocolError(
              `Kafka metadata log and ${legacyMetadataFile} disagree about the partition count for ${topic.name}`,
            );
          }
          continue;
        }
        const records = this.buildTopicRecords(
          topic.name,
          topic.partitionCount,
          1,
          Array.from({ length: topic.partitionCount }, () => [this.identity.nodeId]),
        );
        await this.appendMetadataRecords(records);
        for (const record of records) {
          this.applyMetadataRecord(record);
        }
        this.topicMetadataEndOffsets.set(topic.name, this.metadataLogEndOffset);
      }
      await this.archiveLegacyMetadata();
    }

    this.metadataLogHighWatermarkValue = this.isLocalSingleVoter(this.controllerVotersValue)
      ? metadataLog.logEndOffset
      : 0n;
    const snapshotOffset = this.metadataSnapshotValue?.endOffset ?? 0n;
    this.committedMetadataViewOffset = this.metadataLogHighWatermarkValue > snapshotOffset
      ? this.metadataLogHighWatermarkValue
      : snapshotOffset;
    this.compactCommittedMetadataHistories();
    await this.openLocalTopicPartitions();
    if (this.isLocalSingleVoter(this.controllerVotersValue)) {
      await this.cleanupCommittedTopicDeletes();
    }
  }

  private async replayMetadataLog(metadataLog: KafkaPartitionLog): Promise<void> {
    this.controllerVotersValue = this.identity.controllerVoters;
    this.voterSetRecordOffsetValue = -1n;
    const snapshotOffset = await this.loadLatestMetadataSnapshot(metadataLog);
    await this.replayMetadataLogFrom(snapshotOffset, metadataLog);
  }

  private async createMetadataSnapshotIfNeeded(): Promise<boolean> {
    this.assertOpen();
    const metadataLog = this.metadataLog;
    if (!metadataLog || metadataLog.logEndOffset === 0n ||
      metadataLog.logEndOffset !== this.metadataLogHighWatermarkValue ||
      metadataLog.logEndOffset <= (this.metadataSnapshotValue?.endOffset ?? 0n)) {
      return false;
    }
    const maxBytes = this.options.metadataSnapshotMaxRecordBytesBetweenSnapshots ??
      defaultMetadataSnapshotMaxRecordBytesBetweenSnapshots;
    const maxIntervalMs = this.options.metadataSnapshotMaxIntervalMs ?? defaultMetadataSnapshotMaxIntervalMs;
    const currentLogBytes = metadataLog.sizeBytes;
    const bytesAtSnapshot = this.metadataSnapshotValue?.bytesAtCreation ?? 0n;
    const bytesSinceSnapshot = currentLogBytes > bytesAtSnapshot ? currentLogBytes - bytesAtSnapshot : 0n;
    const lastSnapshotTimestamp = this.metadataSnapshotValue?.lastContainedLogTimestamp ??
      this.metadataSnapshotCheckStartedAt;
    const elapsedMs = BigInt(Date.now()) - lastSnapshotTimestamp;
    if (bytesSinceSnapshot < maxBytes && elapsedMs < maxIntervalMs) {
      return false;
    }

    const endOffset = metadataLog.logEndOffset;
    const epoch = metadataLog.lastFetchedEpoch;
    const lastContainedLogTimestamp = metadataLog.lastContainedLogTimestamp || BigInt(Date.now());
    if (lastContainedLogTimestamp > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new KafkaProtocolError('Kafka metadata snapshot timestamp exceeds the supported safe integer range');
    }
    const batches = encodeKafkaMetadataSnapshotBatches({
      controllerVoters: this.controllerVotersValue,
      records: this.metadataImageRecords(),
      featureLevels: new Map([...this.getFinalizedFeatureLevels()].filter(([name]) => name !== 'kraft.version')),
      leaderEpoch: epoch,
      lastContainedLogTimestamp: Number(lastContainedLogTimestamp),
      maxBatchBytes: this.options.maxBatchBytes,
    });
    const path = this.metadataSnapshotPath(endOffset, epoch);
    const sizeBytes = await this.writeMetadataSnapshot(path, batches);
    this.metadataSnapshotValue = {
      endOffset,
      epoch,
      lastContainedLogTimestamp,
      path,
      sizeBytes,
      bytesAtCreation: 0n,
    };
    await this.removeSupersededMetadataSnapshots(endOffset, path);
    await metadataLog.advanceHighWatermark(endOffset);
    await metadataLog.advanceLogStartOffset(endOffset);
    return true;
  }

  private *metadataImageRecords(): Generator<KafkaMetadataRecord> {
    for (const brokerId of [...this.brokerRegistrationHistory.keys()].sort((left, right) => left - right)) {
      const registration = this.getBrokerRegistration(brokerId);
      if (registration) {
        yield registration;
      }
    }
    for (const controllerId of [...this.controllerRegistrationHistory.keys()].sort((left, right) => left - right)) {
      const registration = this.getControllerRegistration(controllerId);
      if (registration) {
        yield registration;
      }
    }
    for (const name of [...this.topicMetadataHistory.keys()].sort((left, right) => left.localeCompare(right))) {
      const metadata = this.committedTopicMetadata(name);
      if (!metadata) {
        continue;
      }
      yield { type: 'topic', name, topicId: metadata.topicId };
      yield* this.committedPartitionRecordsForTopicInOrder(name, metadata.topicId);
      for (const configName of [...metadata.configs.keys()].sort((left, right) => left.localeCompare(right))) {
        const value = metadata.configs.get(configName);
        if (value !== undefined) {
          yield { type: 'topic-config', topicName: name, name: configName, value };
        }
      }
    }
    for (const resourceName of this.listClientMetricsConfigResources()) {
      for (const [name, value] of [...this.getClientMetricsConfigs(resourceName)].sort(([left], [right]) =>
        left.localeCompare(right))) {
        yield { type: 'client-metrics-config', resourceName, name, value };
      }
    }
    if (this.nextProducerIdValue > 0n) {
      yield {
        type: 'producer-ids',
        brokerId: -1,
        brokerEpoch: -1n,
        nextProducerId: this.nextProducerIdValue,
      };
    }
    for (const id of [...this.aclHistory.keys()].sort((left, right) => left.localeCompare(right))) {
      const acl = this.getAcl(id);
      if (acl) {
        yield acl;
      }
    }
    yield* this.getClientQuotaRecords();
    yield* this.getDelegationTokens();
    const credentialKeys = [...this.scramCredentialHistory.keys()].sort(compareScramCredentialKeys);
    for (const key of credentialKeys) {
      const separator = key.lastIndexOf('\u0000');
      const mechanism = Number(key.slice(separator + 1));
      if (separator < 0 || (mechanism !== 1 && mechanism !== 2)) {
        throw new KafkaProtocolError('Kafka SCRAM credential history has an invalid key');
      }
      const credential = this.getScramCredential(key.slice(0, separator), mechanism);
      if (credential) {
        yield credential;
      }
    }
  }

  private async loadLatestMetadataSnapshot(metadataLog: KafkaPartitionLog): Promise<bigint> {
    const directory = dirname(this.metadataLogPath());
    const names = await readdir(directory);
    const candidates = names.flatMap((name) => {
      const match = /^(\d{20})-(\d{10})\.checkpoint$/.exec(name);
      if (!match) {
        return [];
      }
      const endOffset = BigInt(match[1] as string);
      const epoch = Number(match[2]);
      if (!Number.isSafeInteger(epoch) || epoch < 0 || epoch > 0x7fff_ffff || endOffset === 0n ||
        endOffset < metadataLog.logStartOffset || endOffset > metadataLog.logEndOffset) {
        return [];
      }
      return [{ endOffset, epoch, path: join(directory, name) }];
    }).sort((left, right) => left.endOffset > right.endOffset ? -1 : left.endOffset < right.endOffset ? 1 : right.epoch - left.epoch);
    const candidate = candidates[0];
    if (!candidate) {
      if (metadataLog.logStartOffset > 0n) {
        throw new KafkaProtocolError('Kafka metadata log starts after zero and has no matching metadata snapshot');
      }
      this.metadataSnapshotValue = undefined;
      this.metadataSnapshotCheckStartedAt = BigInt(Date.now());
      return 0n;
    }

    let snapshot: Awaited<ReturnType<typeof decodeKafkaMetadataSnapshotFile>>['snapshot'];
    let sizeBytes: bigint;
    try {
      ({ snapshot, sizeBytes } = await decodeKafkaMetadataSnapshotFile(candidate.path));
    } catch (cause) {
      throw new KafkaProtocolError(`Kafka metadata snapshot at ${candidate.path} could not be loaded`, { cause });
    }
    if (snapshot.leaderEpoch !== candidate.epoch) {
      throw new KafkaProtocolError(`Kafka metadata snapshot at ${candidate.path} does not match its snapshot epoch`);
    }
    this.controllerVotersValue = snapshot.controllerVoters;
    this.voterSetRecordOffsetValue = candidate.endOffset;
    this.committedMetadataViewOffset = candidate.endOffset;
    this.featureLevelsBaseValue.clear();
    for (const [name, featureLevel] of snapshot.featureLevels) {
      this.featureLevelsBaseValue.set(name, featureLevel);
    }
    this.featureLevelHistory.clear();
    this.featureLevelsEpochBaseValue = candidate.endOffset;
    for (const record of snapshot.records) {
      this.applyMetadataRecord(record, candidate.endOffset);
    }
    for (const name of this.topicMetadataHistory.keys()) {
      if (this.committedTopicMetadata(name)) {
        this.topicMetadataEndOffsets.set(name, candidate.endOffset);
      }
    }
    const bytesAfterSnapshot = await this.metadataLogBytesBetween(
      metadataLog,
      candidate.endOffset,
      metadataLog.logEndOffset,
    );
    const bytesAtCreation = metadataLog.sizeBytes > bytesAfterSnapshot
      ? metadataLog.sizeBytes - bytesAfterSnapshot
      : 0n;
    this.metadataSnapshotValue = {
      endOffset: candidate.endOffset,
      epoch: candidate.epoch,
      lastContainedLogTimestamp: snapshot.lastContainedLogTimestamp,
      path: candidate.path,
      sizeBytes,
      bytesAtCreation,
    };
    return candidate.endOffset;
  }

  private async metadataLogBytesBetween(
    metadataLog: KafkaPartitionLog,
    startOffset: bigint,
    endOffset: bigint,
  ): Promise<bigint> {
    let offset = startOffset;
    let bytes = 0n;
    while (offset < endOffset) {
      const fetched = await metadataLog.fetch(offset, this.options.maxBatchBytes, true, 0, endOffset);
      if (!fetched.records) {
        throw new KafkaProtocolError(`Kafka metadata log ended before offset ${endOffset}`);
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > endOffset) {
        throw new KafkaProtocolError('Kafka metadata log has an invalid offset sequence');
      }
      bytes += BigInt(fetched.records.byteLength);
      offset = decoded.nextOffset;
    }
    return bytes;
  }

  private metadataSnapshotPath(endOffset: bigint, epoch: number): string {
    return join(dirname(this.metadataLogPath()),
      `${endOffset.toString().padStart(20, '0')}-${String(epoch).padStart(10, '0')}.checkpoint`);
  }

  private async writeMetadataSnapshot(path: string, batches: Iterable<Uint8Array>): Promise<bigint> {
    const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
    let file: FileHandle | undefined;
    let position = 0;
    try {
      file = await open(temporaryPath, 'wx');
      for (const batch of batches) {
        if (batch.byteLength === 0 || !Number.isSafeInteger(position + batch.byteLength)) {
          throw new KafkaProtocolError('Kafka metadata snapshot contains an invalid batch size');
        }
        let bytesWritten = 0;
        while (bytesWritten < batch.byteLength) {
          const result = await file.write(
            batch,
            bytesWritten,
            batch.byteLength - bytesWritten,
            position + bytesWritten,
          );
          if (result.bytesWritten <= 0) {
            throw new KafkaProtocolError('Kafka metadata snapshot batch could not be written completely');
          }
          bytesWritten += result.bytesWritten;
        }
        position += batch.byteLength;
      }
      await file.sync();
      await file.close();
      file = undefined;
      await rename(temporaryPath, path);
      const directory = await open(dirname(path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
      return BigInt(position);
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError('Kafka metadata snapshot could not be written', { cause });
    }
  }

  private async removeSupersededMetadataSnapshots(endOffset: bigint, keepPath: string): Promise<void> {
    const directory = dirname(this.metadataLogPath());
    const names = await readdir(directory);
    const removals = names.flatMap((name) => {
      const match = /^(\d{20})-(\d{10})\.checkpoint$/.exec(name);
      if (!match || join(directory, name) === keepPath || match[1] === '00000000000000000000' ||
        BigInt(match[1] as string) >= endOffset) {
        return [];
      }
      return [unlink(join(directory, name)).catch(() => undefined)];
    });
    await Promise.all(removals);
  }

  private async removeMetadataSnapshotsAfter(endOffset: bigint): Promise<void> {
    const directory = dirname(this.metadataLogPath());
    const names = await readdir(directory);
    const removals = names.flatMap((name) => {
      const match = /^(\d{20})-(\d{10})\.checkpoint$/.exec(name);
      if (!match || BigInt(match[1] as string) <= endOffset) {
        return [];
      }
      return [unlink(join(directory, name)).catch(() => undefined)];
    });
    await Promise.all(removals);
    if (this.metadataSnapshotValue && this.metadataSnapshotValue.endOffset > endOffset) {
      this.metadataSnapshotValue = undefined;
    }
  }

  private async replayMetadataLogFrom(
    offset: bigint,
    metadataLog = this.metadataLog,
  ): Promise<void> {
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const logEndOffset = metadataLog.logEndOffset;
    while (offset < logEndOffset) {
      const fetched = await metadataLog.fetch(offset, this.options.maxBatchBytes);
      if (!fetched.records) {
        throw new KafkaProtocolError(`Kafka metadata log ended before offset ${logEndOffset}`);
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > logEndOffset) {
        throw new KafkaProtocolError('Kafka metadata log has an invalid offset sequence');
      }
      const touchedTopics = new Set<string>();
      for (const record of decoded.records) {
        if (record.isControlBatch) {
          const controlRecordType = readKafkaControlRecordType(record.key);
          if (controlRecordType === kafkaVotersControlRecordType) {
            this.applyControllerVoterSet(decodeKafkaVotersRecord(record.value), record.offset);
          }
          continue;
        }
        if (record.key !== null || record.value === null) {
          throw new KafkaProtocolError('Kafka metadata log records must have a null key and a non-null value');
        }
        const metadataRecord = decodeKafkaMetadataRecord(record.value);
        const name = metadataRecord.type === 'topic'
          ? metadataRecord.name
          : metadataRecord.type === 'topic-config'
            ? metadataRecord.topicName
            : metadataRecord.type === 'client-metrics-config'
              ? undefined
            : metadataRecord.type === 'producer-ids'
              ? undefined
            : metadataRecord.type === 'user-scram-credential' ||
                metadataRecord.type === 'remove-user-scram-credential' ||
                metadataRecord.type === 'access-control-entry' ||
                metadataRecord.type === 'remove-access-control-entry' ||
                metadataRecord.type === 'client-quota' ||
                metadataRecord.type === 'delegation-token' ||
                metadataRecord.type === 'remove-delegation-token' ||
                metadataRecord.type === 'feature-level' ||
                metadataRecord.type === 'broker-registration' ||
                metadataRecord.type === 'broker-registration-change' ||
                metadataRecord.type === 'unregister-broker' ||
                metadataRecord.type === 'controller-registration' ||
                metadataRecord.type === 'unregister-controller'
              ? undefined
              : this.topicNamesById.get(metadataRecord.topicId);
        this.applyMetadataRecord(metadataRecord, record.offset + 1n);
        if (metadataRecord.type === 'remove-topic') {
          if (name === undefined) {
            throw new KafkaProtocolError(`Kafka metadata log removes an unknown topic ID ${metadataRecord.topicId}`);
          }
          this.pendingTopicDeletes.set(metadataRecord.topicId, { name, offset: record.offset + 1n });
        }
        if (name !== undefined && metadataRecord.type !== 'remove-topic') {
          touchedTopics.add(name);
        }
      }
      for (const name of touchedTopics) {
        this.topicMetadataEndOffsets.set(name, decoded.nextOffset);
      }
      offset = decoded.nextOffset;
    }
  }

  private async loadDirectoryState(): Promise<void> {
    const statePath = this.directoryStatePath();
    let contents: string;
    try {
      contents = await readFile(statePath, 'utf8');
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return;
      }
      throw new KafkaProtocolError(`Kafka log directory state at ${statePath} could not be read`, { cause });
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(contents) as unknown;
    } catch (cause) {
      throw new KafkaProtocolError(`Kafka log directory state at ${statePath} is invalid JSON`, { cause });
    }
    if (!isObjectRecord(parsed) || parsed.version !== 1 || !Array.isArray(parsed.assignments) ||
      !Array.isArray(parsed.moves) || parsed.assignments.length > 1_000_000 || parsed.moves.length > 100_000) {
      throw new KafkaProtocolError(`Kafka log directory state at ${statePath} has an invalid format`);
    }
    const configuredIds = new Set(this.storageDirectories.map((directory) => directory.directoryId));
    for (const value of parsed.assignments) {
      if (!isObjectRecord(value) || typeof value.topicId !== 'string' || value.topicId.length === 0 ||
        !isPartitionNumber(value.partition) || typeof value.directoryId !== 'string' ||
        !configuredIds.has(value.directoryId) || (value.pathSuffix !== '' &&
          value.pathSuffix !== logDirectoryPathSuffix(value.directoryId))) {
        throw new KafkaProtocolError(`Kafka log directory assignment in ${statePath} is invalid`);
      }
      const assignment = value as unknown as KafkaLocalDirectoryAssignment;
      const key = partitionDirectoryStateKey(assignment.topicId, assignment.partition);
      if (this.localDirectoryAssignments.has(key)) {
        throw new KafkaProtocolError(`Kafka log directory state repeats ${assignment.topicId}-${assignment.partition}`);
      }
      this.localDirectoryAssignments.set(key, assignment);
    }
    for (const value of parsed.moves) {
      if (!isObjectRecord(value) || typeof value.topicId !== 'string' || value.topicId.length === 0 ||
        typeof value.topic !== 'string' || value.topic.length === 0 || !isPartitionNumber(value.partition) ||
        typeof value.sourceDirectoryId !== 'string' || !configuredIds.has(value.sourceDirectoryId) ||
        typeof value.destinationDirectoryId !== 'string' || !configuredIds.has(value.destinationDirectoryId) ||
        value.sourceDirectoryId === value.destinationDirectoryId ||
        value.pathSuffix !== logDirectoryPathSuffix(value.destinationDirectoryId)) {
        throw new KafkaProtocolError(`Kafka log directory move in ${statePath} is invalid`);
      }
      const move = value as unknown as KafkaPendingDirectoryMove;
      const key = partitionDirectoryStateKey(move.topicId, move.partition);
      if (this.pendingDirectoryMoves.has(key)) {
        throw new KafkaProtocolError(`Kafka log directory state repeats move ${move.topicId}-${move.partition}`);
      }
      this.pendingDirectoryMoves.set(key, move);
    }
  }

  private persistDirectoryState(): Promise<void> {
    const operation = this.directoryStateTail.then(async () => {
      const state: PersistedDirectoryState = {
        version: 1,
        assignments: [...this.localDirectoryAssignments.values()]
          .sort((left, right) => partitionDirectoryStateKey(left.topicId, left.partition)
            .localeCompare(partitionDirectoryStateKey(right.topicId, right.partition))),
        moves: [...this.pendingDirectoryMoves.values()]
          .sort((left, right) => partitionDirectoryStateKey(left.topicId, left.partition)
            .localeCompare(partitionDirectoryStateKey(right.topicId, right.partition))),
      };
      const statePath = this.directoryStatePath();
      const temporaryPath = `${statePath}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
      const file = await open(temporaryPath, 'wx');
      try {
        await file.writeFile(JSON.stringify(state) + '\n', 'utf8');
        await file.sync();
      } catch (cause) {
        await file.close().catch(() => undefined);
        await unlink(temporaryPath).catch(() => undefined);
        throw new KafkaProtocolError('Kafka log directory state could not be written', { cause });
      }
      await file.close();
      try {
        await rename(temporaryPath, statePath);
        await syncDirectory(this.options.logDirectory);
      } catch (cause) {
        await unlink(temporaryPath).catch(() => undefined);
        throw new KafkaProtocolError('Kafka log directory state could not be committed', { cause });
      }
    });
    this.directoryStateTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async resumePendingDirectoryMoves(): Promise<void> {
    let changed = false;
    for (const [key, move] of this.pendingDirectoryMoves) {
      const topicId = this.topicIds.get(move.topic);
      const sourceLog = this.topics.get(move.topic)?.[move.partition];
      if (topicId !== move.topicId || !sourceLog) {
        this.pendingDirectoryMoves.delete(key);
        this.localDirectoryAssignments.delete(key);
        await removeLogFiles(this.partitionPath(
          move.topic,
          move.partition,
          move.destinationDirectoryId,
          move.pathSuffix,
        )).catch(() => undefined);
        changed = true;
        continue;
      }
      const futureLog = await this.openFutureReplica(move, sourceLog);
      this.futureLogs.set(key, futureLog);
      this.startDirectoryMove(key, move);
    }
    if (changed) {
      await this.persistDirectoryState();
    }
  }

  private async openFutureReplica(
    move: KafkaPendingDirectoryMove,
    source: KafkaPartitionLog,
  ): Promise<KafkaPartitionLog> {
    const destinationPath = this.partitionPath(
      move.topic,
      move.partition,
      move.destinationDirectoryId,
      move.pathSuffix,
    );
    await mkdir(dirname(destinationPath), { recursive: true });
    if (!await hasLogFiles(destinationPath) && source.logStartOffset > 0n) {
      const firstSegmentPath = `${destinationPath}.segment.${source.logStartOffset.toString().padStart(20, '0')}`;
      const firstSegment = await open(firstSegmentPath, 'wx');
      await firstSegment.close();
      await syncDirectory(dirname(destinationPath));
    }
    const future = await KafkaPartitionLog.open({
      path: destinationPath,
      topic: move.topic,
      partition: move.partition,
      maxBatchBytes: this.options.maxBatchBytes,
      ...(this.options.producerIdExpirationMs === undefined ? {} : {
        producerIdExpirationMs: this.options.producerIdExpirationMs,
      }),
      ...this.topicLogRuntimeConfig(move.topic, this.topicConfigs.get(move.topic)),
      singleReplica: true,
      initialLogStartOffset: source.logStartOffset,
      appendBatchWindowMs: this.options.logAppendSyncIntervalMs ?? 1,
    }, (files, appendWindowElapsed) => this.appendSyncCoordinator.sync(files, appendWindowElapsed));
    await source.copyRetainedStateTo(future);
    return future;
  }

  private startDirectoryMove(key: string, move: KafkaPendingDirectoryMove): void {
    if (this.directoryMoveWorkers.has(key)) {
      return;
    }
    const worker: KafkaDirectoryMoveWorker = {
      controller: new AbortController(),
      task: Promise.resolve(),
    };
    worker.task = Promise.resolve().then(() => this.runDirectoryMove(key, move, worker.controller.signal))
      .finally(() => {
        if (this.directoryMoveWorkers.get(key) === worker) {
          this.directoryMoveWorkers.delete(key);
        }
      });
    this.directoryMoveWorkers.set(key, worker);
  }

  private async runDirectoryMove(key: string, move: KafkaPendingDirectoryMove, signal: AbortSignal): Promise<void> {
    let lastRetryWarningAt = 0;
    while (!this.closed && !signal.aborted && this.pendingDirectoryMoves.get(key) === move) {
      const source = this.topics.get(move.topic)?.[move.partition];
      let future = this.futureLogs.get(key);
      if (!source || !future) {
        return;
      }
      try {
        future = await this.syncFutureReplica(move, source, future);
        this.futureLogs.set(key, future);
        if (this.replicaLogsMatch(source, future)) {
          await this.promoteDirectoryMove(key, move, source, future);
          return;
        }
      } catch (cause) {
        const now = Date.now();
        if (now - lastRetryWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: `Kafka replica directory move for ${move.topic}-${move.partition} will retry`,
            cause,
          });
          lastRetryWarningAt = now;
        }
      }
      await delay(directoryMoveCheckIntervalMs, signal);
    }
  }

  private async syncFutureReplica(
    move: KafkaPendingDirectoryMove,
    source: KafkaPartitionLog,
    initialFuture: KafkaPartitionLog,
  ): Promise<KafkaPartitionLog> {
    let future = initialFuture;
    const futurePath = this.partitionPath(
      move.topic,
      move.partition,
      move.destinationDirectoryId,
      move.pathSuffix,
    );
    if (future.logEndOffset < source.logStartOffset || source.logEndOffset < future.logStartOffset) {
      await future.close();
      await removeLogFiles(futurePath);
      future = await this.openFutureReplica(move, source);
      this.futureLogs.set(partitionDirectoryStateKey(move.topicId, move.partition), future);
    } else if (future.logEndOffset > source.logEndOffset) {
      await future.truncateTo(source.logEndOffset);
    }

    const sourceEndOffset = source.logEndOffset;
    let cursor = future.logEndOffset;
    while (cursor < sourceEndOffset) {
      const fetched = await source.fetch(cursor, this.options.maxBatchBytes, true, 0, sourceEndOffset);
      if (!fetched.records) {
        break;
      }
      await future.appendAsFollower(fetched.records, source.lastFetchedEpoch);
      if (future.logEndOffset <= cursor) {
        break;
      }
      cursor = future.logEndOffset;
    }

    const targetHighWatermark = source.highWatermark < future.logEndOffset
      ? source.highWatermark
      : future.logEndOffset;
    if (targetHighWatermark < future.highWatermark) {
      await future.resetHighWatermark(targetHighWatermark);
    } else if (targetHighWatermark > future.highWatermark) {
      await future.advanceHighWatermark(targetHighWatermark);
    }
    if (source.logStartOffset > future.logStartOffset && source.logStartOffset <= future.highWatermark) {
      await future.advanceLogStartOffset(source.logStartOffset);
    }
    await source.synchronizeOngoingTransactionsTo(future);
    return future;
  }

  private replicaLogsMatch(source: KafkaPartitionLog, future: KafkaPartitionLog): boolean {
    return source.logEndOffset === future.logEndOffset &&
      source.logStartOffset === future.logStartOffset &&
      source.highWatermark === future.highWatermark;
  }

  private async promoteDirectoryMove(
    key: string,
    move: KafkaPendingDirectoryMove,
    source: KafkaPartitionLog,
    future: KafkaPartitionLog,
  ): Promise<void> {
    if (this.pendingDirectoryMoves.get(key) !== move || this.topics.get(move.topic)?.[move.partition] !== source) {
      return;
    }
    const sourcePathSuffix = this.localDirectoryAssignments.get(key)?.pathSuffix ?? '';
    source.beginRedirect();
    let sourceCloseStarted = false;
    try {
      await source.waitForPendingOperations();
      future = await this.syncFutureReplica(move, source, future);
      if (!this.replicaLogsMatch(source, future)) {
        throw new KafkaProtocolError(`Kafka future replica ${move.topic}-${move.partition} is not caught up`);
      }
      sourceCloseStarted = true;
      await source.close().catch((cause: unknown) => {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'storage',
          message: `Kafka source log for ${move.topic}-${move.partition} closed with an error`,
          cause,
        });
      });

      const currentPartitions = this.topics.get(move.topic);
      if (!currentPartitions) {
        throw new KafkaProtocolError(`Kafka topic ${move.topic} disappeared during a log directory move`);
      }
      const nextPartitions = [...currentPartitions];
      nextPartitions[move.partition] = future;
      this.topics.set(move.topic, nextPartitions);
      this.localDirectoryAssignments.set(key, {
        topicId: move.topicId,
        partition: move.partition,
        directoryId: move.destinationDirectoryId,
        pathSuffix: move.pathSuffix,
      });
      this.pendingDirectoryMoves.delete(key);
      this.futureLogs.delete(key);
      source.finishRedirect(future);
      this.notifyRecordsAppended();

      let stateCommitted = false;
      try {
        await this.persistDirectoryState();
        stateCommitted = true;
      } catch (cause) {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'storage',
          message: `Kafka log directory assignment for ${move.topic}-${move.partition} could not be saved`,
          cause,
        });
      }
      if (stateCommitted) {
        const sourcePath = this.partitionPath(
          move.topic,
          move.partition,
          move.sourceDirectoryId,
          sourcePathSuffix,
        );
        await removeLogFiles(sourcePath).catch((cause: unknown) => {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: `Kafka old log files for ${move.topic}-${move.partition} could not be removed`,
            cause,
          });
        });
      }
    } catch (cause) {
      if (sourceCloseStarted) {
        const currentPartitions = this.topics.get(move.topic);
        if (currentPartitions && currentPartitions[move.partition] === source) {
          const nextPartitions = [...currentPartitions];
          nextPartitions[move.partition] = future;
          this.topics.set(move.topic, nextPartitions);
          this.localDirectoryAssignments.set(key, {
            topicId: move.topicId,
            partition: move.partition,
            directoryId: move.destinationDirectoryId,
            pathSuffix: move.pathSuffix,
          });
          this.pendingDirectoryMoves.delete(key);
          this.futureLogs.delete(key);
          source.finishRedirect(future);
          this.notifyRecordsAppended();
          await this.persistDirectoryState().catch(() => undefined);
        }
      } else {
        source.cancelRedirect();
      }
      throw cause;
    }
  }

  private async cancelDirectoryMove(key: string, move: KafkaPendingDirectoryMove): Promise<void> {
    const worker = this.directoryMoveWorkers.get(key);
    worker?.controller.abort();
    await worker?.task;
    if (this.pendingDirectoryMoves.get(key) !== move) {
      return;
    }
    const future = this.futureLogs.get(key);
    await future?.close();
    this.futureLogs.delete(key);
    this.pendingDirectoryMoves.delete(key);
    await this.persistDirectoryState();
    const futurePath = this.partitionPath(move.topic, move.partition, move.destinationDirectoryId, move.pathSuffix);
    await removeLogFiles(futurePath);
    this.notifyRecordsAppended();
  }

  private directoryStatePath(): string {
    return join(this.options.logDirectory, directoryMoveStateFilename);
  }

  private async openLocalTopicPartitions(): Promise<void> {
    const topicNames = new Set([...this.topicMetadataHistory.keys(), ...this.topics.keys()]);
    for (const name of topicNames) {
      const topicMetadata = this.committedTopicMetadata(name);
      let current = this.topics.get(name) ?? [];
      if (!topicMetadata) {
        const previousTopicId = this.topicLogIds.get(name);
        if (previousTopicId) {
          this.clearUnavailablePartitionPaths(previousTopicId);
        }
        await Promise.all(current.map((partition) => partition?.close()));
        this.topics.delete(name);
        this.topicLogIds.delete(name);
        continue;
      }
      const topicId = topicMetadata.topicId;
      const records = new Map(this.committedPartitionRecordsForTopic(name, topicId)
        .map((record) => [record.partitionId, record] as const));
      let maximumPartitionId = -1;
      for (const partitionId of records.keys()) {
        if (partitionId > maximumPartitionId) {
          maximumPartitionId = partitionId;
        }
      }
      const partitionCount = maximumPartitionId + 1;
      if (partitionCount < 1) {
        throw new KafkaProtocolError(`Kafka metadata log contains topic ${name} without partitions`);
      }
      const pendingDeletion = [...this.pendingTopicDeletes.entries()]
        .find(([deletedTopicId, deletion]) => deletion.name === name && deletedTopicId !== topicId);
      if (pendingDeletion && pendingDeletion[1].offset > this.metadataLogHighWatermarkValue) {
        const staleLogs = (this.topics.get(name) ?? [])
          .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
        await Promise.all(staleLogs.map((partition) => partition.close()));
        this.topics.delete(name);
        this.topicLogIds.delete(name);
        continue;
      }
      if (pendingDeletion) {
        await this.queueCommittedTopicDeleteCleanup(false);
      }

      if (this.topicLogIds.has(name) && this.topicLogIds.get(name) !== topicId) {
        const previousTopicId = this.topicLogIds.get(name);
        if (previousTopicId) {
          this.clearUnavailablePartitionPaths(previousTopicId);
        }
        const staleLogs = (this.topics.get(name) ?? [])
          .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
        await Promise.all(staleLogs.map((partition) => partition.close()));
        this.topics.delete(name);
        this.topicLogIds.delete(name);
        current = [];
      }
      const partitions: (KafkaPartitionLog | undefined)[] = Array.from(
        { length: partitionCount },
        (_, index) => current[index],
      );
      const runtimeConfig = this.topicLogRuntimeConfig(name, topicMetadata.configs);
      const opened: KafkaPartitionLog[] = [];
      const noLongerLocal: KafkaPartitionLog[] = [];
      const reconcilePartition = async (partition: number): Promise<void> => {
        const record = records.get(partition);
        if (!record) {
          this.unavailablePartitionPaths.delete(partitionDirectoryStateKey(topicId, partition));
          const existing = partitions[partition];
          if (existing) {
            noLongerLocal.push(existing);
            partitions[partition] = undefined;
          }
          return;
        }
        const directoryKey = partitionDirectoryStateKey(record.topicId, partition);
        const directoryAssignment = this.localDirectoryAssignments.get(directoryKey);
        const directoryId = directoryAssignment?.directoryId ??
          this.configuredDirectoryForPartition(record, partition);
        if (directoryId === undefined ||
          !this.storageDirectories.some((directory) => directory.directoryId === directoryId)) {
          this.unavailablePartitionPaths.delete(directoryKey);
          const existing = partitions[partition];
          if (existing) {
            noLongerLocal.push(existing);
            partitions[partition] = undefined;
          }
          return;
        }
        const existing = partitions[partition];
        if (existing) {
          await existing.updateRuntimeConfig(runtimeConfig);
          return;
        }
        const path = this.partitionPath(name, partition, directoryId, directoryAssignment?.pathSuffix ?? '');
        if (this.unavailablePartitionPaths.get(directoryKey) === path) {
          partitions[partition] = undefined;
          return;
        }
        let log: KafkaPartitionLog;
        try {
          log = await KafkaPartitionLog.open({
            path,
            topic: name,
            partition,
            maxBatchBytes: this.options.maxBatchBytes,
            ...(this.options.producerIdExpirationMs === undefined ? {} : {
              producerIdExpirationMs: this.options.producerIdExpirationMs,
            }),
            ...runtimeConfig,
            singleReplica: record.replicas.length === 1,
            appendBatchWindowMs: this.options.logAppendSyncIntervalMs ?? 1,
          }, (files, appendWindowElapsed) => this.appendSyncCoordinator.sync(files, appendWindowElapsed));
        } catch (cause) {
          this.unavailablePartitionPaths.set(directoryKey, path);
          partitions[partition] = undefined;
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: `Kafka partition log ${name}-${partition} could not be opened; the partition will remain unavailable`,
            cause,
          });
          return;
        }
        this.unavailablePartitionPaths.delete(directoryKey);
        partitions[partition] = log;
        opened.push(log);
      };
      try {
        let nextPartition = 0;
        let hasFailure = false;
        let firstFailure: unknown;
        const recoverNextPartition = async (): Promise<void> => {
          while (!hasFailure) {
            const partition = nextPartition;
            nextPartition += 1;
            if (partition >= partitionCount) {
              return;
            }
            try {
              await reconcilePartition(partition);
            } catch (cause) {
              if (!hasFailure) {
                hasFailure = true;
                firstFailure = cause;
              }
            }
          }
        };
        const recoveryWorkers = Array.from(
          { length: Math.min(partitionCount, maxConcurrentPartitionLogRecoveries) },
          () => recoverNextPartition(),
        );
        await Promise.all(recoveryWorkers);
        if (hasFailure) {
          throw firstFailure;
        }
      } catch (cause) {
        await Promise.all(opened.map((partition) => partition.close()));
        throw cause;
      }
      this.topics.set(name, partitions);
      this.topicLogIds.set(name, topicId);
      await Promise.all(noLongerLocal.map((partition) => partition.close()));
      await Promise.all(current.slice(partitionCount).map((partition) => partition?.close()));
    }
  }

  private clearUnavailablePartitionPaths(topicId: string): void {
    const prefix = `${topicId}\u0000`;
    for (const key of this.unavailablePartitionPaths.keys()) {
      if (key.startsWith(prefix)) {
        this.unavailablePartitionPaths.delete(key);
      }
    }
  }

  private async rebuildMetadataState(): Promise<void> {
    const currentLogs = [...this.topics.values()].flat()
      .filter((log): log is KafkaPartitionLog => log !== undefined);
    await Promise.all(currentLogs.map((log) => log.close()));
    this.topics.clear();
    this.topicLogIds.clear();
    this.topicIds.clear();
    this.topicNamesById.clear();
    this.partitionCounts.clear();
    this.partitionMetadata.clear();
    this.topicMetadataEndOffsets.clear();
    this.topicConfigs.clear();
    this.clientMetricsConfigHistory.clear();
    this.scramCredentialHistory.clear();
    this.aclHistory.clear();
    this.clientQuotaHistory.clear();
    this.clientQuotaRecordsCache = undefined;
    this.delegationTokenHistory.clear();
    this.brokerRegistrationState.clear();
    this.brokerRegistrationHistory.clear();
    this.controllerRegistrationHistory.clear();
    this.featureLevelsBaseValue.clear();
    for (const [name, featureLevel] of kafka44SnapshotFeatureLevels) {
      this.featureLevelsBaseValue.set(name, featureLevel);
    }
    this.featureLevelHistory.clear();
    this.featureLevelsEpochBaseValue = 0n;
    this.pendingTopicDeletes.clear();
    this.nextProducerIdValue = 0n;
    this.committedMetadataViewOffset = 0n;
    this.metadataSnapshotValue = undefined;
    await this.replayMetadataLog(this.metadataLog as KafkaPartitionLog);
    const snapshotOffset = this.currentMetadataSnapshotEndOffset();
    this.committedMetadataViewOffset = this.metadataLogHighWatermarkValue > snapshotOffset
      ? this.metadataLogHighWatermarkValue
      : snapshotOffset;
    this.compactCommittedMetadataHistories();
    await this.openLocalTopicPartitions();
  }

  private currentMetadataSnapshotEndOffset(): bigint {
    return this.metadataSnapshotValue?.endOffset ?? 0n;
  }

  private async readLegacyMetadata(): Promise<PersistedMetadataV1 | PersistedMetadata | undefined> {
    const metadataPath = join(this.options.logDirectory, legacyMetadataFile);
    let contents: string;
    try {
      contents = await readFile(metadataPath, 'utf8');
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return undefined;
      }
      throw new KafkaProtocolError(`Kafka metadata at ${metadataPath} could not be read`, { cause });
    }
    let rawMetadata: unknown;
    try {
      rawMetadata = JSON.parse(contents) as unknown;
    } catch (cause) {
      throw new KafkaProtocolError(`Kafka metadata at ${metadataPath} has invalid JSON`, { cause });
    }
    const metadata = parsePersistedMetadata(rawMetadata, metadataPath);
    if (metadata.version === 2 && metadata.clusterId !== this.identity.clusterId) {
      throw new KafkaProtocolError(`Kafka metadata at ${metadataPath} has a different cluster ID than meta.properties`);
    }
    return metadata;
  }

  private async archiveLegacyMetadata(): Promise<void> {
    const metadataPath = join(this.options.logDirectory, legacyMetadataFile);
    const archivePath = `${metadataPath}.migrated`;
    let archiveExists = false;
    try {
      await access(archivePath);
      archiveExists = true;
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    }
    if (archiveExists) {
      throw new KafkaProtocolError(`Kafka metadata archive already exists at ${archivePath}`);
    }
    await rename(metadataPath, archivePath);
    const directory = await open(this.options.logDirectory, 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  private buildTopicRecords(
    name: string,
    partitionCount: number,
    replicationFactor = this.options.defaultReplicationFactor ?? 1,
    assignments?: readonly (readonly number[])[],
    topicConfigs?: ReadonlyMap<string, string>,
  ): KafkaMetadataRecord[] {
    const topicId = generateKafkaUuid();
    return [
      { type: 'topic', name, topicId },
      ...this.buildPartitionRecords(topicId, 0, partitionCount, replicationFactor, assignments),
      ...[...(topicConfigs ?? new Map())].map(([configName, value]) => ({
        type: 'topic-config' as const,
        topicName: name,
        name: configName,
        value,
      })),
    ];
  }

  private buildPartitionRecords(
    topicId: string,
    startPartitionId: number,
    partitionCount: number,
    replicationFactor: number,
    assignments?: readonly (readonly number[])[],
  ): KafkaPartitionRecord[] {
    const records: KafkaPartitionRecord[] = [];
    const brokerIds = this.options.brokerIds ?? [this.options.nodeId];
    for (let index = 0; index < partitionCount; index += 1) {
      const partitionId = startPartitionId + index;
      const startIndex = partitionId % brokerIds.length;
      const replicas = assignments?.[index] ?? Array.from({ length: replicationFactor }, (_, replicaIndex) =>
        brokerIds[(startIndex + replicaIndex) % brokerIds.length] as number);
      const directories = replicas.map((brokerId) => {
        if (brokerId === this.identity.nodeId) {
          const localDirectory = this.storageDirectories[partitionId % this.storageDirectories.length];
          if (!localDirectory) {
            throw new KafkaProtocolError('Kafka broker has no configured log directories');
          }
          return localDirectory.directoryId;
        }
        return unassignedDirectoryId;
      });
      records.push({
        type: 'partition',
        partitionId,
        topicId,
        replicas,
        isr: replicas,
        removingReplicas: [],
        addingReplicas: [],
        leader: replicas[0] as number,
        leaderRecoveryState: 0,
        leaderEpoch: this.leaderEpochValue,
        partitionEpoch: 0,
        directories,
        eligibleLeaderReplicas: null,
        lastKnownElr: null,
      });
    }
    return records;
  }

  private async appendMetadataRecords(records: readonly KafkaMetadataRecord[]): Promise<void> {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const batch = encodeRecordBatch(
      records.map((record) => ({ value: encodeKafkaMetadataRecord(record) })),
      this.options.maxBatchBytes,
      { partitionLeaderEpoch: this.leaderEpochValue },
    );
    await metadataLog.append(batch);
    if (this.isLocalSingleVoter(this.controllerVotersValue)) {
      this.setMetadataLogHighWatermark(metadataLog.logEndOffset);
    }
  }

  private applyControllerVoterSet(voters: readonly KafkaBootstrapVoter[], recordOffset: bigint): void {
    validateKafkaBootstrapVoters(voters);
    this.validateControllerVoterDirectories(voters);
    this.controllerVotersValue = voters.map((voter) => ({
      ...voter,
      endpoints: voter.endpoints.map((endpoint) => ({ ...endpoint })),
    }));
    this.voterSetRecordOffsetValue = recordOffset;
  }

  private isLocalSingleVoter(voters: readonly KafkaBootstrapVoter[]): boolean {
    return voters.length === 1 && voters[0]?.nodeId === this.identity.nodeId &&
      voters[0].directoryId === this.identity.directoryId;
  }

  private validateControllerVoterDirectories(voters: readonly KafkaBootstrapVoter[]): void {
    const dataDirectoryIds = new Set(this.storageDirectories.slice(1).map(({ directoryId }) => directoryId));
    if (voters.some((voter) => voter.nodeId !== this.identity.nodeId &&
      (voter.directoryId === this.identity.directoryId || dataDirectoryIds.has(voter.directoryId)))) {
      throw new KafkaProtocolError('Kafka controller voter directory IDs conflict with local data directories');
    }
  }

  private storeBrokerRegistration(
    record: KafkaBrokerRegistrationRecord,
    endOffset: bigint,
    isRegistrationRecord: boolean,
  ): void {
    let history = this.brokerRegistrationHistory.get(record.brokerId);
    if (!history) {
      history = [];
      this.brokerRegistrationHistory.set(record.brokerId, history);
    }
    history.push({ record, endOffset, isRegistrationRecord });
    this.brokerRegistrationState.set(record.brokerId, record);
  }

  private storeBrokerUnregistration(brokerId: number, endOffset: bigint): void {
    let history = this.brokerRegistrationHistory.get(brokerId);
    if (!history) {
      history = [];
      this.brokerRegistrationHistory.set(brokerId, history);
    }
    history.push({ record: null, endOffset, isRegistrationRecord: false });
    this.brokerRegistrationState.delete(brokerId);
  }

  private storeControllerRegistration(record: KafkaControllerRegistrationRecord, endOffset: bigint): void {
    let history = this.controllerRegistrationHistory.get(record.controllerId);
    if (!history) {
      history = [];
      this.controllerRegistrationHistory.set(record.controllerId, history);
    }
    history.push({ record, endOffset });
  }

  private storeControllerUnregistration(controllerId: number, endOffset: bigint): void {
    let history = this.controllerRegistrationHistory.get(controllerId);
    if (!history) {
      history = [];
      this.controllerRegistrationHistory.set(controllerId, history);
    }
    history.push({ record: null, endOffset });
  }

  private applyMetadataRecord(record: KafkaMetadataRecord, endOffset = this.metadataLogEndOffset): void {
    if (record.type === 'feature-level') {
      if (record.name.length === 0 || record.featureLevel < 0 || record.featureLevel > 0x7fff) {
        throw new KafkaProtocolError('Kafka metadata log contains an invalid FeatureLevelRecord');
      }
      if (record.name === 'kraft.version') {
        return;
      }
      let history = this.featureLevelHistory.get(record.name);
      if (!history) {
        history = [];
        this.featureLevelHistory.set(record.name, history);
      }
      history.push({ record, endOffset });
      this.featureLevelHistory.set(record.name, compactCommittedHistory(history, this.committedMetadataViewOffset));
      return;
    }

    if (record.type === 'broker-registration') {
      if (record.brokerId < 0 || record.brokerEpoch < 0n || record.endpoints.length === 0 ||
        new Set(record.endpoints.map(({ name }) => name)).size !== record.endpoints.length ||
        new Set(record.features.map(({ name }) => name)).size !== record.features.length ||
        new Set(record.logDirs).size !== record.logDirs.length) {
        throw new KafkaProtocolError('Kafka metadata log contains invalid broker registration data');
      }
      this.storeBrokerRegistration(record, endOffset, true);
      return;
    }

    if (record.type === 'unregister-broker') {
      const current = this.brokerRegistrationState.get(record.brokerId);
      if (!current || current.brokerEpoch !== record.brokerEpoch) {
        throw new KafkaProtocolError('Kafka metadata log unregisters a missing or stale broker registration');
      }
      this.storeBrokerUnregistration(record.brokerId, endOffset);
      return;
    }

    if (record.type === 'broker-registration-change') {
      const current = this.brokerRegistrationState.get(record.brokerId);
      if (!current || current.brokerEpoch !== record.brokerEpoch) {
        throw new KafkaProtocolError('Kafka metadata log changes a missing or stale broker registration');
      }
      const next: KafkaBrokerRegistrationRecord = {
        ...current,
        ...(record.fenced === undefined || record.fenced === 0 ? {} : { fenced: record.fenced === 1 }),
        ...(record.inControlledShutdown === undefined || record.inControlledShutdown === 0
          ? {}
          : { inControlledShutdown: record.inControlledShutdown === 1 }),
        ...(record.logDirs === undefined ? {} : { logDirs: record.logDirs }),
        ...(record.cordonedLogDirs === undefined || record.cordonedLogDirs === null
          ? {}
          : { cordonedLogDirs: record.cordonedLogDirs }),
      };
      this.storeBrokerRegistration(next, endOffset, false);
      return;
    }

    if (record.type === 'controller-registration') {
      if (record.controllerId < 0 || record.endpoints.length === 0 ||
        new Set(record.endpoints.map(({ name }) => name)).size !== record.endpoints.length ||
        new Set(record.features.map(({ name }) => name)).size !== record.features.length ||
        record.endpoints.some(({ name, host, port, securityProtocol }) => name.length === 0 || host.length === 0 ||
          port < 1 || port > 0xffff || securityProtocol < 0 || securityProtocol > 3) ||
        record.features.some(({ name, minSupportedVersion, maxSupportedVersion }) => name.length === 0 ||
          minSupportedVersion < 0 || maxSupportedVersion < minSupportedVersion)) {
        throw new KafkaProtocolError('Kafka metadata log contains invalid controller registration data');
      }
      this.storeControllerRegistration(record, endOffset);
      return;
    }

    if (record.type === 'unregister-controller') {
      if (record.controllerId < 0) {
        throw new KafkaProtocolError('Kafka metadata log contains an invalid controller unregistration');
      }
      this.storeControllerUnregistration(record.controllerId, endOffset);
      return;
    }

    if (record.type === 'producer-ids') {
      const snapshotProducerId = record.brokerId === -1 && record.brokerEpoch === -1n;
      if (record.nextProducerId < this.nextProducerIdValue || record.nextProducerId > maxProducerId ||
        (record.nextProducerId === this.nextProducerIdValue && !snapshotProducerId)) {
        throw new KafkaProtocolError('Kafka metadata log contains a non-monotonic ProducerIdsRecord');
      }
      this.nextProducerIdValue = record.nextProducerId;
      return;
    }

    if (record.type === 'user-scram-credential' || record.type === 'remove-user-scram-credential') {
      const key = scramCredentialKey(record.name, record.mechanism);
      let history = this.scramCredentialHistory.get(key);
      if (!history) {
        history = [];
        this.scramCredentialHistory.set(key, history);
      }
      if (record.type === 'remove-user-scram-credential' && history.at(-1)?.record == null) {
        throw new KafkaProtocolError(`Kafka metadata log removes missing SCRAM credentials for ${record.name}`);
      }
      history.push({ record: record.type === 'user-scram-credential' ? record : null, endOffset });
      return;
    }

    if (record.type === 'access-control-entry' || record.type === 'remove-access-control-entry') {
      let history = this.aclHistory.get(record.id);
      if (!history) {
        history = [];
        this.aclHistory.set(record.id, history);
      }
      if (record.type === 'remove-access-control-entry' && history.at(-1)?.record == null) {
        throw new KafkaProtocolError(`Kafka metadata log removes missing ACL ${record.id}`);
      }
      history.push({ record: record.type === 'access-control-entry' ? record : null, endOffset });
      return;
    }

    if (record.type === 'client-quota') {
      const key = clientQuotaRecordKey(record.entity, record.key);
      let history = this.clientQuotaHistory.get(key);
      if (!history) {
        history = [];
        this.clientQuotaHistory.set(key, history);
      }
      history.push({ record, endOffset });
      return;
    }

    if (record.type === 'delegation-token' || record.type === 'remove-delegation-token') {
      let history = this.delegationTokenHistory.get(record.tokenId);
      if (!history) {
        history = [];
        this.delegationTokenHistory.set(record.tokenId, history);
      }
      if (record.type === 'remove-delegation-token' && history.at(-1)?.record == null) {
        throw new KafkaProtocolError(`Kafka metadata log removes missing delegation token ${record.tokenId}`);
      }
      history.push({ record: record.type === 'delegation-token' ? record : null, endOffset });
      return;
    }

    if (record.type === 'topic') {
      validateTopicName(record.name);
      if (this.topicIds.has(record.name) || this.topicNamesById.has(record.topicId)) {
        throw new KafkaProtocolError(`Kafka metadata log repeats topic ${record.name} or topic ID ${record.topicId}`);
      }
      this.topicIds.set(record.name, record.topicId);
      this.topicNamesById.set(record.topicId, record.name);
      this.partitionCounts.set(record.name, 0);
      this.recordTopicMetadata(record.name, endOffset);
      return;
    }

    if (record.type === 'topic-config') {
      if (!this.partitionCounts.has(record.topicName)) {
        throw new KafkaProtocolError(`Kafka metadata log configures unknown topic ${record.topicName}`);
      }
      let configs = this.topicConfigs.get(record.topicName);
      if (!configs) {
        configs = new Map();
        this.topicConfigs.set(record.topicName, configs);
      }
      if (record.value === null) {
        configs.delete(record.name);
        if (configs.size === 0) {
          this.topicConfigs.delete(record.topicName);
        }
      } else {
        configs.set(record.name, record.value);
      }
      this.recordTopicMetadata(record.topicName, endOffset);
      return;
    }

    if (record.type === 'client-metrics-config') {
      let resourceHistory = this.clientMetricsConfigHistory.get(record.resourceName);
      if (!resourceHistory) {
        resourceHistory = new Map();
        this.clientMetricsConfigHistory.set(record.resourceName, resourceHistory);
      }
      let history = resourceHistory.get(record.name);
      if (!history) {
        history = [];
        resourceHistory.set(record.name, history);
      }
      history.push({ record: record.value === null ? null : record, endOffset });
      return;
    }

    if (record.type === 'remove-topic') {
      const name = this.topicNamesById.get(record.topicId);
      if (name === undefined) {
        throw new KafkaProtocolError(`Kafka metadata log removes unknown topic ID ${record.topicId}`);
      }
      this.topicIds.delete(name);
      this.topicNamesById.delete(record.topicId);
      this.partitionCounts.delete(name);
      this.partitionMetadata.delete(name);
      this.topicMetadataEndOffsets.delete(name);
      this.topicConfigs.delete(name);
      this.recordTopicMetadata(name, endOffset, null);
      return;
    }

    const name = this.topicNamesById.get(record.topicId);
    if (name === undefined) {
      throw new KafkaProtocolError(`Kafka metadata log references unknown topic ID ${record.topicId}`);
    }
    let partitions = this.partitionMetadata.get(name);
    if (!partitions) {
      partitions = new Map();
      this.partitionMetadata.set(name, partitions);
    }
    if (record.type === 'partition-change') {
      const current = partitions.get(record.partitionId);
      if (!current) {
        throw new KafkaProtocolError(`Kafka metadata log changes unknown partition ${name}-${record.partitionId}`);
      }
      const isr = record.isr ?? current.isr;
      const leader = record.leader === -2 ? current.leader : record.leader;
      const replicas = record.replicas ?? current.replicas;
      const directories = record.directories ?? current.directories;
      const removingReplicas = record.removingReplicas ?? current.removingReplicas;
      const addingReplicas = record.addingReplicas ?? current.addingReplicas;
      const eligibleLeaderReplicas = record.eligibleLeaderReplicas ?? current.eligibleLeaderReplicas;
      const lastKnownElr = record.lastKnownElr ?? current.lastKnownElr;
      const noPartitionChange = record.isr === null && record.leader === -2 &&
        (record.replicas === undefined || record.replicas === null) &&
        (record.directories === undefined || record.directories === null) &&
        (record.removingReplicas === undefined || record.removingReplicas === null) &&
        (record.addingReplicas === undefined || record.addingReplicas === null) &&
        (record.leaderRecoveryState === undefined || record.leaderRecoveryState === -1) &&
        (record.eligibleLeaderReplicas === undefined || record.eligibleLeaderReplicas === null) &&
        (record.lastKnownElr === undefined || record.lastKnownElr === null);
      const isValidReplicaList = (values: readonly number[] | null): boolean => values === null ||
        (new Set(values).size === values.length && values.every((replica) =>
          Number.isSafeInteger(replica) && replica >= 0));
      if (noPartitionChange ||
        new Set(replicas).size !== replicas.length || replicas.length === 0 ||
        replicas.some((replica) => !Number.isSafeInteger(replica) || replica < 0) ||
        (directories.length > 0 && directories.length !== replicas.length) ||
        new Set(isr).size !== isr.length || isr.length > replicas.length ||
        isr.some((replica) => !replicas.includes(replica)) ||
        new Set(addingReplicas).size !== addingReplicas.length ||
        addingReplicas.some((replica) => !replicas.includes(replica)) ||
        new Set(removingReplicas).size !== removingReplicas.length ||
        removingReplicas.some((replica) => !replicas.includes(replica)) ||
        addingReplicas.some((replica) => removingReplicas.includes(replica)) ||
        !isValidReplicaList(eligibleLeaderReplicas) || !isValidReplicaList(lastKnownElr) ||
        (leader !== -1 && !isr.includes(leader)) || leader < -1 ||
        current.partitionEpoch === 0x7fff_ffff ||
        (record.leader !== -2 && current.leaderEpoch === 0x7fff_ffff) ||
        (record.leaderRecoveryState !== undefined && record.leaderRecoveryState !== -1 &&
          record.leaderRecoveryState !== 0 && record.leaderRecoveryState !== 1)) {
        throw new KafkaProtocolError(`Kafka metadata log contains an invalid partition change for ${name}-${record.partitionId}`);
      }
      partitions.set(record.partitionId, {
        ...current,
        replicas,
        directories,
        isr,
        addingReplicas,
        removingReplicas,
        leader,
        eligibleLeaderReplicas,
        lastKnownElr,
        leaderRecoveryState: record.leaderRecoveryState === undefined || record.leaderRecoveryState === -1
          ? current.leaderRecoveryState
          : record.leaderRecoveryState,
        leaderEpoch: current.leaderEpoch + (record.leader === -2 ? 0 : 1),
        partitionEpoch: current.partitionEpoch + 1,
      });
      this.recordPartitionMetadata(partitions.get(record.partitionId) as KafkaPartitionRecord, endOffset);
      return;
    }

    const expectedPartition = this.partitionCounts.get(name);
    if (expectedPartition !== record.partitionId) {
      throw new KafkaProtocolError(
        `Kafka metadata log has partition ${record.partitionId} for ${name}; expected ${expectedPartition}`,
      );
    }
    if (record.replicas.length > 1_000_000 || record.isr.length > record.replicas.length ||
      record.directories.length > 0 && record.directories.length !== record.replicas.length ||
      (record.leader !== -1 && !record.replicas.includes(record.leader)) ||
      record.replicas.some((replica) => !Number.isSafeInteger(replica) || replica < 0) ||
      record.isr.some((replica) => !record.replicas.includes(replica))) {
      throw new KafkaProtocolError(`Kafka metadata log contains invalid replica metadata for ${name}-${record.partitionId}`);
    }
    validateTopicName(name);
    if (partitions.has(record.partitionId)) {
      throw new KafkaProtocolError(`Kafka metadata log repeats partition ${name}-${record.partitionId}`);
    }
    partitions.set(record.partitionId, record);
    this.partitionCounts.set(name, expectedPartition + 1);
    this.recordPartitionMetadata(record, endOffset);
  }

  private metadataLogPath(): string {
    return join(this.options.logDirectory, '__cluster_metadata-0', '00000000000000000000.log');
  }

  private partitionPath(topic: string, partition: number, directoryId: string, pathSuffix = ''): string {
    return join(this.topicDirectoryPath(topic, directoryId), `${partition}.log${pathSuffix}`);
  }

  private topicDirectoryPath(topic: string, directoryId: string): string {
    const encodedTopic = Buffer.from(topic, 'utf8').toString('hex');
    const directory = this.storageDirectories.find((candidate) => candidate.directoryId === directoryId);
    if (!directory) {
      throw new KafkaProtocolError(`Kafka log directory ID ${directoryId} is not configured`);
    }
    return join(directory.path, 'topics', encodedTopic);
  }

  private async waitForPendingTopicDelete(name: string, timeoutMs: number): Promise<void> {
    for (const deletion of this.pendingTopicDeletes.values()) {
      if (deletion.name !== name) {
        continue;
      }
      if (!await this.waitForMetadataHighWatermark(deletion.offset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError(name);
      }
      await this.cleanupCommittedTopicDeletes();
    }
  }

  private topicLogRuntimeConfig(
    topicName: string,
    configs: ReadonlyMap<string, string> | undefined,
  ): KafkaPartitionLogRuntimeConfig {
    const cleanupPolicy = configs?.get('cleanup.policy') ??
      (internalTopicsWithDefaultCompaction.has(topicName) ? 'compact' : 'delete');
    return {
      logSegmentBytes: topicConfigInt32(configs, 'segment.bytes', this.options.logSegmentBytes ?? defaultLogSegmentBytes) ??
        defaultLogSegmentBytes,
      logSegmentMs: topicConfigInt64(configs, 'segment.ms', this.options.logSegmentMs ?? defaultLogSegmentMs),
      retentionMs: topicConfigInt64(configs, 'retention.ms', this.options.logRetentionMs ?? defaultLogRetentionMs),
      retentionBytes: topicConfigInt64(configs, 'retention.bytes', this.options.logRetentionBytes ?? defaultLogRetentionBytes),
      compactionEnabled: topicCleanupPolicies(cleanupPolicy).has('compact'),
      minCleanableDirtyRatio: topicConfigDouble(configs, 'min.cleanable.dirty.ratio', defaultMinCleanableDirtyRatio),
      minCompactionLagMs: topicConfigInt64(configs, 'min.compaction.lag.ms', defaultMinCompactionLagMs),
      maxCompactionLagMs: topicConfigInt64(configs, 'max.compaction.lag.ms', defaultMaxCompactionLagMs),
    };
  }

  private async updateLocalTopicRuntimeConfig(name: string): Promise<void> {
    const runtimeConfig = this.topicLogRuntimeConfig(name, this.topicConfigs.get(name));
    await Promise.all((this.topics.get(name) ?? []).map((partition) =>
      partition?.updateRuntimeConfig(runtimeConfig)));
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new KafkaProtocolError('Kafka log manager is closed');
    }
  }

  private isTopicMetadataCommitted(name: string): boolean {
    return this.committedTopicMetadata(name) !== undefined;
  }

  private committedTopicMetadata(name: string): KafkaCommittedTopicMetadata | undefined {
    const history = this.topicMetadataHistory.get(name);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
        continue;
      }
      if (entry.topicId === null) {
        return undefined;
      }
      if ([...this.pendingTopicDeletes.values()].some((deletion) =>
        deletion.name === name && deletion.offset > this.metadataLogHighWatermarkValue)) {
        return undefined;
      }
      return { topicId: entry.topicId, configs: entry.configs, endOffset: entry.endOffset };
    }
    return undefined;
  }

  private committedPartitionRecord(
    name: string,
    partitionId: number,
    topicId: string,
  ): KafkaPartitionRecord | undefined {
    const history = this.partitionMetadataHistory.get(name)?.get(partitionId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset && entry.record.topicId === topicId) {
        return entry.record;
      }
    }
    return undefined;
  }

  private committedPartitionRecordsForTopic(name: string, topicId: string): KafkaPartitionRecord[] {
    const partitions = this.partitionMetadataHistory.get(name);
    if (!partitions) {
      return [];
    }
    return [...partitions.keys()]
      .sort((left, right) => left - right)
      .flatMap((partitionId) => {
        const record = this.committedPartitionRecord(name, partitionId, topicId);
        return record === undefined ? [] : [record];
      });
  }

  private *committedPartitionRecordsForTopicInOrder(name: string, topicId: string): Generator<KafkaPartitionRecord> {
    const partitions = this.partitionMetadataHistory.get(name);
    if (!partitions) {
      return;
    }
    for (const partitionId of [...partitions.keys()].sort((left, right) => left - right)) {
      const record = this.committedPartitionRecord(name, partitionId, topicId);
      if (record) {
        yield record;
      }
    }
  }

  private recordTopicMetadata(name: string, endOffset: bigint, topicId = this.topicIds.get(name) ?? null): void {
    let history = this.topicMetadataHistory.get(name);
    if (!history) {
      history = [];
      this.topicMetadataHistory.set(name, history);
    }
    history.push({
      topicId,
      configs: new Map(this.topicConfigs.get(name)),
      endOffset,
    });
    this.topicMetadataHistory.set(name, compactCommittedHistory(history, this.committedMetadataViewOffset));
  }

  private recordPartitionMetadata(record: KafkaPartitionRecord, endOffset: bigint): void {
    const name = this.topicNamesById.get(record.topicId);
    if (name === undefined) {
      throw new KafkaProtocolError(`Kafka partition metadata references unknown topic ID ${record.topicId}`);
    }
    let partitions = this.partitionMetadataHistory.get(name);
    if (!partitions) {
      partitions = new Map();
      this.partitionMetadataHistory.set(name, partitions);
    }
    let history = partitions.get(record.partitionId);
    if (!history) {
      history = [];
      partitions.set(record.partitionId, history);
    }
    history.push({ record, endOffset });
    partitions.set(record.partitionId, compactCommittedHistory(history, this.committedMetadataViewOffset));
  }

  private compactCommittedMetadataHistories(): void {
    for (const [name, history] of this.topicMetadataHistory) {
      this.topicMetadataHistory.set(name, compactCommittedHistory(history, this.committedMetadataViewOffset));
    }
    for (const partitions of this.partitionMetadataHistory.values()) {
      for (const [partitionId, history] of partitions) {
        partitions.set(partitionId, compactCommittedHistory(history, this.committedMetadataViewOffset));
      }
    }
    for (const [name, history] of this.featureLevelHistory) {
      this.featureLevelHistory.set(name, compactCommittedHistory(history, this.committedMetadataViewOffset));
    }
    for (const [resourceName, resourceHistory] of this.clientMetricsConfigHistory) {
      for (const [name, history] of resourceHistory) {
        resourceHistory.set(name, compactCommittedHistory(history, this.committedMetadataViewOffset));
      }
      if ([...resourceHistory.values()].every((history) => history.length === 0)) {
        this.clientMetricsConfigHistory.delete(resourceName);
      }
    }
    for (const [controllerId, history] of this.controllerRegistrationHistory) {
      this.controllerRegistrationHistory.set(
        controllerId,
        compactCommittedHistory(history, this.committedMetadataViewOffset),
      );
    }
  }

  private startRetentionCleanup(): void {
    const intervalMs = this.options.logRetentionCheckIntervalMs ?? defaultRetentionCheckIntervalMs;
    this.retentionTimer = setInterval(() => this.scheduleRetentionCleanup(), intervalMs);
    this.retentionTimer.unref();
  }

  private scheduleRetentionCleanup(): void {
    if (this.closed || this.retentionTask) {
      return;
    }
    this.retentionTask = this.cleanupRetentionOnce()
      .catch((cause: unknown) => {
        const now = Date.now();
        if (now - this.retentionWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: 'Kafka log retention cleanup failed; it will retry on the next interval',
            cause,
          });
          this.retentionWarningAt = now;
        }
      })
      .finally(() => {
        this.retentionTask = undefined;
      });
  }

  private async cleanupRetentionOnce(): Promise<void> {
    await this.topicCreationTail;
    await this.topicDeletionCleanupTail;
    if (this.closed) {
      return;
    }
    for (const [name, partitions] of this.topics) {
      if (!this.isTopicMetadataCommitted(name)) {
        continue;
      }
      const configValues = this.getTopicConfigValues(name);
      const cleanupPolicies = topicCleanupPolicies(configValues.get('cleanup.policy') ?? 'delete');
      const deleteRetentionMs = topicConfigInt64(
        this.topicConfigs.get(name),
        'delete.retention.ms',
        defaultLogDeleteRetentionMs,
      );
      const partitionRecords = this.partitionMetadata.get(name);
      for (let partition = 0; partition < partitions.length; partition += 1) {
        const log = partitions[partition];
        if (!log) {
          continue;
        }
        const isLeader = partitionRecords?.get(partition)?.leader === this.options.nodeId;
        if (isLeader && !internalTopicsWithoutDeleteRetention.has(name) && cleanupPolicies.has('delete')) {
          await log.cleanupExpiredSegments();
        }
        if (cleanupPolicies.has('compact')) {
          await log.compactSegments(deleteRetentionMs);
        }
      }
    }
  }
}

function topicCleanupPolicies(value: string): ReadonlySet<'delete' | 'compact'> {
  return new Set(value.split(',').map((policy) => policy.trim()).filter(
    (policy): policy is 'delete' | 'compact' => policy === 'delete' || policy === 'compact',
  ));
}

function partitionDirectoryStateKey(topicId: string, partition: number): string {
  return `${topicId}\u0000${partition}`;
}

function logDirectoryPathSuffix(directoryId: string): string {
  return `.dir-${directoryId}`;
}

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPartitionNumber(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0 && (value as number) <= 0x7fff_ffff;
}

async function hasLogFiles(path: string): Promise<boolean> {
  let entries: string[];
  try {
    entries = await readdir(dirname(path));
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return false;
    }
    throw cause;
  }
  const stem = basename(path);
  return entries.some((entry) => entry === stem || entry.startsWith(`${stem}.`));
}

async function removeLogFiles(path: string): Promise<void> {
  let entries: string[];
  try {
    entries = await readdir(dirname(path));
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return;
    }
    throw cause;
  }
  const stem = basename(path);
  for (const entry of entries) {
    if (entry === stem || entry.startsWith(`${stem}.`)) {
      await unlink(join(dirname(path), entry));
    }
  }
  await syncDirectory(dirname(path));
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, 'r');
  try {
    await directory.sync();
  } finally {
    await directory.close();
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

function partitionDirectoryId(
  record: KafkaPartitionRecord,
  nodeId: number,
  defaultDirectoryId: string,
): string | undefined {
  const replicaIndex = record.replicas.indexOf(nodeId);
  if (replicaIndex < 0) {
    return undefined;
  }
  return record.directories.length === 0 ? defaultDirectoryId : record.directories[replicaIndex];
}

function topicConfigInt32(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: number | undefined,
): number | undefined {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1024 * 1024 || parsed > 0x7fff_ffff) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  return parsed;
}

function topicConfigInt64(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: bigint,
): bigint {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  try {
    const parsed = BigInt(value);
    const minimum = name === 'segment.ms' || name === 'max.compaction.lag.ms'
      ? 1n
      : name === 'delete.retention.ms' || name === 'min.compaction.lag.ms' ? 0n : -1n;
    if (parsed < minimum || parsed > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
    }
    return parsed;
  } catch (cause) {
    if (cause instanceof KafkaProtocolError) {
      throw cause;
    }
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`, { cause });
  }
}

function topicConfigDouble(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: number,
): number {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed < 0 || parsed > 1) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  return parsed;
}

function scramCredentialKey(name: string, mechanism: number): string {
  return `${name}\u0000${mechanism}`;
}

function clientQuotaRecordKey(
  entity: KafkaClientQuotaRecord['entity'],
  quotaKey: string,
): string {
  const canonicalEntity = [...entity]
    .sort((left, right) => left.entityType.localeCompare(right.entityType))
    .map(({ entityType, entityName }) => [entityType, entityName]);
  return JSON.stringify([canonicalEntity, quotaKey]);
}

function compareScramCredentialKeys(left: string, right: string): number {
  const leftSeparator = left.lastIndexOf('\u0000');
  const rightSeparator = right.lastIndexOf('\u0000');
  const nameOrder = left.slice(0, leftSeparator).localeCompare(right.slice(0, rightSeparator));
  return nameOrder || Number(left.slice(leftSeparator + 1)) - Number(right.slice(rightSeparator + 1));
}

function readKafkaControlRecordType(key: Uint8Array | null): number {
  if (key === null || key.byteLength !== 4) {
    throw new KafkaProtocolError('Kafka control record has an invalid key');
  }
  const view = new DataView(key.buffer, key.byteOffset, key.byteLength);
  const version = view.getInt16(0, false);
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka control record key version ${version} is not supported`);
  }
  return view.getInt16(2, false);
}

function validateTopicName(name: string): void {
  if (typeof name !== 'string' || name.length === 0 || Buffer.byteLength(name, 'utf8') > 249 ||
    name === '.' || name === '..') {
    throw new KafkaProtocolError('Kafka topic name must contain between 1 and 249 UTF-8 bytes');
  }
}

function parsePersistedMetadata(value: unknown, path: string): PersistedMetadataV1 | PersistedMetadata {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an unsupported format`);
  }
  const record = value as Record<string, unknown>;
  if ((record.version !== 1 && record.version !== 2) || !Array.isArray(record.topics)) {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an unsupported format`);
  }
  const seenTopics = new Set<string>();
  const topics = record.topics.map((topic): PersistedTopic => {
    if (!topic || typeof topic !== 'object' || Array.isArray(topic)) {
      throw new KafkaProtocolError(`Kafka metadata at ${path} contains an invalid topic`);
    }
    const persistedTopic = topic as Record<string, unknown>;
    if (typeof persistedTopic.name !== 'string' ||
      !Number.isSafeInteger(persistedTopic.partitionCount) ||
      (persistedTopic.partitionCount as number) < 1 ||
      (persistedTopic.partitionCount as number) > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Kafka metadata at ${path} contains an invalid topic`);
    }
    validateTopicName(persistedTopic.name);
    if (seenTopics.has(persistedTopic.name)) {
      throw new KafkaProtocolError(`Kafka metadata at ${path} repeats topic ${persistedTopic.name}`);
    }
    seenTopics.add(persistedTopic.name);
    return { name: persistedTopic.name, partitionCount: persistedTopic.partitionCount as number };
  });
  if (record.version === 1) {
    return { version: 1, topics };
  }
  if (typeof record.clusterId !== 'string') {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an invalid cluster ID`);
  }
  const clusterIdBytes = Buffer.from(record.clusterId, 'base64url');
  if (clusterIdBytes.byteLength !== 16 || clusterIdBytes.toString('base64url') !== record.clusterId) {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an invalid cluster ID`);
  }
  return { version: 2, clusterId: record.clusterId, topics };
}
