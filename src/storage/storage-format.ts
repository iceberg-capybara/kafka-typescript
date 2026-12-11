import { randomBytes } from 'node:crypto';
import { mkdir, open, readdir, readFile, realpath, rename, rmdir, unlink, type FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import {
  decodeKafkaBootstrapSnapshot,
  encodeKafkaBootstrapSnapshot,
  validateKafkaBootstrapVoters,
  type KafkaControllerEndpoint,
  type KafkaBootstrapVoter,
} from './bootstrap-snapshot.js';

const metaPropertiesFile = 'meta.properties';

export interface KafkaStorageIdentity {
  readonly clusterId: string;
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint: KafkaControllerEndpoint;
  readonly controllerVoters: readonly KafkaBootstrapVoter[];
}

export interface FormatKafkaStorageOptions {
  readonly logDirectory: string;
  readonly logDirectories?: readonly string[];
  readonly clusterId: string;
  readonly nodeId: number;
  readonly controllerEndpoint?: KafkaControllerEndpoint;
  readonly controllerVoters?: readonly KafkaBootstrapVoter[];
}

export interface KafkaStorageDirectoryIdentity {
  readonly path: string;
  readonly clusterId: string;
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint?: KafkaControllerEndpoint;
}

interface ParsedKafkaMetaProperties {
  readonly clusterId: string;
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint?: KafkaControllerEndpoint;
}

export function generateKafkaUuid(): string {
  return randomBytes(16).toString('base64url');
}

export async function formatKafkaStorage(options: FormatKafkaStorageOptions): Promise<KafkaStorageIdentity> {
  validateStorageOptions(options);
  const requestedDirectories = [options.logDirectory, ...(options.logDirectories ?? [])];
  await validateAndCreateStorageDirectories(requestedDirectories);
  const directories = requestedDirectories;
  const defaultEndpoint = options.controllerEndpoint ?? {
    name: 'CONTROLLER',
    host: '127.0.0.1',
    port: 9093,
  };
  const defaultDirectoryId = generateKafkaUuid();
  const controllerVoters = options.controllerVoters ?? [{
    nodeId: options.nodeId,
    directoryId: defaultDirectoryId,
    endpoints: [defaultEndpoint],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  }];
  validateKafkaBootstrapVoters(controllerVoters);
  const localVoter = controllerVoters.find((voter) => voter.nodeId === options.nodeId);
  let localDirectoryId = localVoter?.directoryId ?? defaultDirectoryId;
  if (!localVoter) {
    const configuredDirectoryIds = new Set(controllerVoters.map((voter) => voter.directoryId));
    while (configuredDirectoryIds.has(localDirectoryId)) {
      localDirectoryId = generateKafkaUuid();
    }
  }
  const localEndpoint = localVoter?.endpoints[0] ?? defaultEndpoint;
  if (!localEndpoint.name || !localEndpoint.host || !Number.isSafeInteger(localEndpoint.port) ||
    localEndpoint.port < 1 || localEndpoint.port > 0xffff) {
    throw new KafkaProtocolError('Kafka local controller must have a valid controller endpoint');
  }
  await ensureStorageDirectoriesAreEmpty(directories);

  const identity: KafkaStorageIdentity = {
    clusterId: options.clusterId,
    nodeId: options.nodeId,
    directoryId: localDirectoryId,
    controllerEndpoint: localEndpoint,
    controllerVoters,
  };
  const usedDirectoryIds = new Set(controllerVoters.map((voter) => voter.directoryId));
  let snapshotPath: string | undefined;
  try {
    snapshotPath = await writeBootstrapSnapshot(options, identity);
    await writeDirectoryIdentities(directories, identity, usedDirectoryIds);
  } catch (cause) {
    await rollbackStorageFormat(directories, options.logDirectory, snapshotPath);
    throw cause;
  }
  return identity;
}

async function validateAndCreateStorageDirectories(directories: readonly string[]): Promise<void> {
  if (directories.some((directory) => typeof directory !== 'string' || directory.length === 0)) {
    throw new KafkaProtocolError('Kafka log directories must not be empty');
  }
  const canonicalDirectories = new Set<string>();
  for (const directory of directories) {
    await mkdir(directory, { recursive: true });
    const canonicalPath = await realpath(directory);
    if (canonicalDirectories.has(canonicalPath)) {
      throw new KafkaProtocolError(`Kafka log directory ${directory} is already listed`);
    }
    canonicalDirectories.add(canonicalPath);
  }
}

async function ensureStorageDirectoriesAreEmpty(directories: readonly string[]): Promise<void> {
  for (const directory of directories) {
    const entries = await readdir(directory);
    if (entries.length === 0) {
      continue;
    }
    const reason = entries.includes(metaPropertiesFile) ? 'is already formatted' : 'must be empty before formatting';
    throw new KafkaProtocolError(`Kafka storage directory ${directory} ${reason}`);
  }
}

async function writeDirectoryIdentities(
  directories: readonly string[],
  identity: KafkaStorageIdentity,
  usedDirectoryIds: Set<string>,
): Promise<void> {
  for (const [index, directory] of directories.entries()) {
    const directoryIdentity = index === 0 ? identity : nextDirectoryIdentity(identity, usedDirectoryIds);
    await writeDirectoryIdentity(directory, directoryIdentity);
  }
}

function nextDirectoryIdentity(
  identity: KafkaStorageIdentity,
  usedDirectoryIds: Set<string>,
): KafkaStorageIdentity {
  let directoryId = generateKafkaUuid();
  while (usedDirectoryIds.has(directoryId)) {
    directoryId = generateKafkaUuid();
  }
  usedDirectoryIds.add(directoryId);
  return { ...identity, directoryId };
}

async function writeDirectoryIdentity(directory: string, identity: KafkaStorageIdentity): Promise<void> {
  const metadataPath = join(directory, metaPropertiesFile);
  const file = await open(metadataPath, 'wx');
  try {
    await file.writeFile(serializeMetaProperties(identity), 'utf8');
    await file.sync();
  } catch (cause) {
    await file.close().catch(() => undefined);
    await unlink(metadataPath).catch(() => undefined);
    throw cause;
  }
  await file.close();
  await syncDirectory(directory);
}

async function rollbackStorageFormat(
  directories: readonly string[],
  logDirectory: string,
  snapshotPath: string | undefined,
): Promise<void> {
  await Promise.all(directories.map((directory) => unlink(join(directory, metaPropertiesFile)).catch(() => undefined)));
  if (snapshotPath === undefined) {
    return;
  }
  await unlink(snapshotPath).catch(() => undefined);
  await rmdir(join(logDirectory, '__cluster_metadata-0')).catch(() => undefined);
}

async function writeBootstrapSnapshot(
  options: FormatKafkaStorageOptions,
  identity: KafkaStorageIdentity,
): Promise<string> {
  const metadataDirectory = join(options.logDirectory, '__cluster_metadata-0');
  await mkdir(metadataDirectory);
  const filename = '00000000000000000000-0000000000.checkpoint';
  const snapshotPath = join(metadataDirectory, filename);
  const temporaryPath = snapshotPath + '.' + process.pid + '.' + randomBytes(8).toString('hex') + '.tmp';
  let file: FileHandle | undefined;
  try {
    const snapshot = encodeKafkaBootstrapSnapshot({
      nodeId: identity.nodeId,
      directoryId: identity.directoryId,
      controllerEndpoint: identity.controllerEndpoint,
      voters: identity.controllerVoters,
    });
    file = await open(temporaryPath, 'wx');
    await file.writeFile(snapshot);
    await file.sync();
    await file.chmod(0o444);
    await file.sync();
    await file.close();
    file = undefined;
    await rename(temporaryPath, snapshotPath);
    await syncDirectory(metadataDirectory);
    return snapshotPath;
  } catch (cause) {
    await file?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    await unlink(snapshotPath).catch(() => undefined);
    await rmdir(metadataDirectory).catch(() => undefined);
    throw new KafkaProtocolError('Kafka bootstrap snapshot could not be written', { cause });
  }
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, 'r');
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

export async function loadKafkaStorageIdentity(logDirectory: string): Promise<KafkaStorageIdentity> {
  const identity = await loadKafkaStorageDirectoryIdentity(logDirectory);
  const canonicalDirectory = identity.path;
  const snapshotPath = join(
    canonicalDirectory,
    '__cluster_metadata-0',
    '00000000000000000000-0000000000.checkpoint',
  );
  let snapshot: Buffer;
  try {
    snapshot = await readFile(snapshotPath);
  } catch (cause) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot at ' + snapshotPath + ' could not be read', { cause });
  }
  let controllerEndpoint: KafkaControllerEndpoint;
  let controllerVoters: readonly KafkaBootstrapVoter[];
  try {
    const bootstrap = decodeKafkaBootstrapSnapshot(snapshot, identity);
    const localVoter = bootstrap.voters.find((voter) => voter.nodeId === identity.nodeId);
    const endpoint = identity.controllerEndpoint ?? localVoter?.endpoints[0];
    if (!endpoint) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot does not contain a controller endpoint');
    }
    controllerEndpoint = endpoint;
    controllerVoters = bootstrap.voters;
  } catch (cause) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot at ' + snapshotPath + ' is invalid', { cause });
  }
  return {
    clusterId: identity.clusterId,
    nodeId: identity.nodeId,
    directoryId: identity.directoryId,
    controllerEndpoint,
    controllerVoters,
  };
}

export async function loadKafkaStorageDirectoryIdentity(logDirectory: string): Promise<KafkaStorageDirectoryIdentity> {
  const metadataPath = join(logDirectory, metaPropertiesFile);
  let contents: string;
  try {
    contents = await readFile(metadataPath, 'utf8');
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new KafkaProtocolError(
        `Kafka storage directory ${logDirectory} is not formatted; run kafka-storage format before startup`,
        { cause },
      );
    }
    throw new KafkaProtocolError(`Kafka storage metadata at ${metadataPath} could not be read`, { cause });
  }
  const identity = parseMetaProperties(contents, metadataPath);
  return {
    path: await realpath(logDirectory).catch((cause: unknown) => {
      throw new KafkaProtocolError(`Kafka storage directory ${logDirectory} could not be resolved`, { cause });
    }),
    clusterId: identity.clusterId,
    nodeId: identity.nodeId,
    directoryId: identity.directoryId,
    ...(identity.controllerEndpoint === undefined ? {} : { controllerEndpoint: identity.controllerEndpoint }),
  };
}

function validateStorageOptions(options: FormatKafkaStorageOptions): void {
  if (typeof options.logDirectory !== 'string' || options.logDirectory.length === 0) {
    throw new KafkaProtocolError('Kafka storage directory must not be empty');
  }
  if (options.logDirectories !== undefined && (!Array.isArray(options.logDirectories) ||
    options.logDirectories.length > 999 || options.logDirectories.some((directory) =>
      typeof directory !== 'string' || directory.length === 0))) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  if (!isKafkaUuid(options.clusterId)) {
    throw new KafkaProtocolError('Kafka cluster ID must be a 16-byte base64url UUID');
  }
  if (!Number.isSafeInteger(options.nodeId) || options.nodeId < 0 || options.nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka node ID must be a non-negative INT32');
  }
}

function serializeMetaProperties(identity: KafkaStorageIdentity): string {
  return [
    'version=1',
    `cluster.id=${identity.clusterId}`,
    `node.id=${identity.nodeId}`,
    `directory.id=${identity.directoryId}`,
    `controller.endpoint.name=${identity.controllerEndpoint.name}`,
    `controller.endpoint.host=${identity.controllerEndpoint.host}`,
    `controller.endpoint.port=${identity.controllerEndpoint.port}`,
    '',
  ].join('\n');
}

function parseMetaProperties(contents: string, path: string): ParsedKafkaMetaProperties {
  const properties = parseMetaPropertyMap(contents, path);
  const { clusterId, nodeId, directoryId } = parseMetaPropertyIdentity(properties, path);
  const controllerEndpoint = parseMetaPropertyControllerEndpoint(properties, path);
  return {
    clusterId,
    nodeId,
    directoryId,
    ...(controllerEndpoint === undefined ? {} : { controllerEndpoint }),
  };
}

function parseMetaPropertyMap(contents: string, path: string): Map<string, string> {
  const properties = new Map<string, string>();
  for (const sourceLine of contents.split(/\r?\n/u)) {
    const line = sourceLine.trim();
    if (line.length === 0 || line.startsWith('#') || line.startsWith('!')) {
      continue;
    }
    const separator = line.search(/[=:]/u);
    if (separator < 1) {
      throw new KafkaProtocolError(`Kafka storage metadata at ${path} contains an invalid property`);
    }
    const key = line.slice(0, separator).trim();
    const value = line.slice(separator + 1).trim();
    if (properties.has(key)) {
      throw new KafkaProtocolError(`Kafka storage metadata at ${path} repeats property ${key}`);
    }
    properties.set(key, value);
  }
  return properties;
}

function parseMetaPropertyIdentity(
  properties: ReadonlyMap<string, string>,
  path: string,
): Pick<ParsedKafkaMetaProperties, 'clusterId' | 'nodeId' | 'directoryId'> {
  const version = properties.get('version');
  const clusterId = properties.get('cluster.id');
  const nodeIdText = properties.get('node.id');
  const directoryId = properties.get('directory.id');
  if (version !== '1') {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} must use meta.properties version 1`);
  }
  if (!clusterId || !isKafkaUuid(clusterId)) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid cluster ID`);
  }
  if (!directoryId || !isKafkaUuid(directoryId)) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid directory ID`);
  }
  const nodeId = parseMetaPropertyNodeId(nodeIdText, path);
  return { clusterId, nodeId, directoryId };
}

function parseMetaPropertyNodeId(nodeIdText: string | undefined, path: string): number {
  if (!nodeIdText || !/^(0|[1-9]\d*)$/u.test(nodeIdText)) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid node ID`);
  }
  const nodeId = Number(nodeIdText);
  if (!Number.isSafeInteger(nodeId) || nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid node ID`);
  }
  return nodeId;
}

function parseMetaPropertyControllerEndpoint(
  properties: ReadonlyMap<string, string>,
  path: string,
): KafkaControllerEndpoint | undefined {
  const endpointName = properties.get('controller.endpoint.name');
  const endpointHost = properties.get('controller.endpoint.host');
  const endpointPortText = properties.get('controller.endpoint.port');
  const endpointFields = [endpointName, endpointHost, endpointPortText];
  const endpointFieldCount = endpointFields.filter((value) => value !== undefined).length;
  if (endpointFieldCount !== 0 && endpointFieldCount !== endpointFields.length) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an incomplete controller endpoint`);
  }
  let controllerEndpoint: KafkaControllerEndpoint | undefined;
  if (endpointName !== undefined && endpointHost !== undefined && endpointPortText !== undefined) {
    const port = Number(endpointPortText);
    if (endpointName.length === 0 || endpointHost.length === 0 || !/^(0|[1-9]\d*)$/u.test(endpointPortText) ||
      !Number.isSafeInteger(port) || port < 1 || port > 0xffff) {
      throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid controller endpoint`);
    }
    controllerEndpoint = { name: endpointName, host: endpointHost, port };
  }
  return controllerEndpoint;
}

function isKafkaUuid(value: string): boolean {
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value;
}
