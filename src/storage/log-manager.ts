export type { KafkaLogManagerOptions, KafkaMetadataSnapshotChunk, KafkaMetadataSnapshotChunkReader, KafkaLogDirectoryView, KafkaTopicCreationResult, KafkaTopicPartitionExpansionResult, KafkaTopicDeletionResult, KafkaTopicPartitionMetadata, KafkaPartitionChangeResult, KafkaPartitionChangeRequest } from './log-manager-internal.js';
import { type KafkaLogManagerOptions, KafkaProtocolError, type KafkaStorageDirectoryIdentity, type KafkaStorageIdentity, defaultRetentionCheckIntervalMs, loadKafkaStorageDirectoryIdentity, loadKafkaStorageIdentity, mkdir, realpath } from './log-manager-internal.js';
import { KafkaLogManagerApplication } from './log-manager-application.js';

function validateLogDirectoryOption(options: KafkaLogManagerOptions): void {
  const directories = options.logDirectories;
  if (directories !== undefined && (!Array.isArray(directories) || directories.length > 999 ||
    directories.some((directory) => typeof directory !== 'string' || directory.length === 0))) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
}

async function loadStorageDirectories(
  options: KafkaLogManagerOptions,
  identity: KafkaStorageIdentity,
): Promise<readonly KafkaStorageDirectoryIdentity[]> {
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
  return storageDirectories;
}

function validateBrokerOptions(options: KafkaLogManagerOptions): void {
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
}

function hasInvalidSnapshotSettings(options: KafkaLogManagerOptions): boolean {
  return (options.metadataSnapshotMaxRecordBytesBetweenSnapshots !== undefined &&
    (options.metadataSnapshotMaxRecordBytesBetweenSnapshots < 1n ||
      options.metadataSnapshotMaxRecordBytesBetweenSnapshots > 0x7fff_ffff_ffff_ffffn)) ||
    (options.metadataSnapshotMaxIntervalMs !== undefined &&
      (options.metadataSnapshotMaxIntervalMs < 1n ||
        options.metadataSnapshotMaxIntervalMs > 0x7fff_ffff_ffff_ffffn));
}

function validateLogSettings(options: KafkaLogManagerOptions): void {
  const retentionCheckIntervalMs = options.logRetentionCheckIntervalMs ?? defaultRetentionCheckIntervalMs;
  if ((options.logSegmentMs !== undefined &&
      (options.logSegmentMs < 1n || options.logSegmentMs > 0x7fff_ffff_ffff_ffffn)) ||
    (options.logRetentionMs !== undefined &&
      (options.logRetentionMs < -1n || options.logRetentionMs > 0x7fff_ffff_ffff_ffffn)) ||
    (options.logRetentionBytes !== undefined &&
      (options.logRetentionBytes < -1n || options.logRetentionBytes > 0x7fff_ffff_ffff_ffffn)) ||
    (options.minInSyncReplicas !== undefined &&
      (!Number.isSafeInteger(options.minInSyncReplicas) || options.minInSyncReplicas < 1 ||
        options.minInSyncReplicas > 0x7fff_ffff)) ||
    !Number.isSafeInteger(retentionCheckIntervalMs) || retentionCheckIntervalMs < 1 ||
    retentionCheckIntervalMs > 0x7fff_ffff ||
    (options.logAppendSyncIntervalMs !== undefined &&
      (!Number.isSafeInteger(options.logAppendSyncIntervalMs) || options.logAppendSyncIntervalMs < 0 ||
        options.logAppendSyncIntervalMs > 1000)) ||
    hasInvalidSnapshotSettings(options)) {
    throw new KafkaProtocolError('Kafka log segment and retention settings are invalid');
  }
}

export class KafkaLogManager extends KafkaLogManagerApplication {
  private constructor(options: KafkaLogManagerOptions, identity: KafkaStorageIdentity, storageDirectories: readonly KafkaStorageDirectoryIdentity[]) {
    super(options, identity, storageDirectories);
  }
  static async open(options: KafkaLogManagerOptions): Promise<KafkaLogManager> {
    validateLogDirectoryOption(options);
    await mkdir(options.logDirectory, { recursive: true });
    const identity = await loadKafkaStorageIdentity(options.logDirectory);
    if (identity.nodeId !== options.nodeId) {
      throw new KafkaProtocolError(
        `Kafka node ID ${options.nodeId} does not match the formatted storage node ID ${identity.nodeId}`,
      );
    }
    const storageDirectories = await loadStorageDirectories(options, identity);
    validateBrokerOptions(options);
    validateLogSettings(options);
    const manager = new KafkaLogManager(options, identity, storageDirectories);
    try {
      await manager.initializeOnOpen();
    } catch (cause) {
      await manager.close().catch(() => undefined);
      throw cause;
    }
    return manager;
  }
  private async initializeOnOpen(): Promise<void> {
    await this.loadDirectoryState();
    await this.recover();
    await this.resumePendingDirectoryMoves();
    await this.cleanupRetentionOnce();
    this.startRetentionCleanup();
  }
}
