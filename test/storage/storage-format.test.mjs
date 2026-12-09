import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  formatKafkaStorage,
  generateKafkaUuid,
  loadKafkaStorageDirectoryIdentity,
  loadKafkaStorageIdentity,
} from '../../dist/storage/storage-format.js';
import { encodeKafkaBootstrapSnapshot } from '../../dist/storage/bootstrap-snapshot.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const directoryId = 'AgICAgICAgICAgICAgICAg';
const endpoint = { name: 'CONTROLLER', host: 'controller.local', port: 9093 };

test('format and load Kafka storage across multiple log directories', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const first = join(root, 'first');
  const second = join(root, 'second');

  const identity = await formatKafkaStorage({
    logDirectory: first, logDirectories: [second], clusterId, nodeId: 2,
  });
  assert.equal(identity.clusterId, clusterId);
  assert.equal(identity.nodeId, 2);
  assert.match(identity.directoryId, /^[A-Za-z0-9_-]{22}$/u);
  assert.deepEqual(identity.controllerEndpoint, { name: 'CONTROLLER', host: '127.0.0.1', port: 9093 });
  assert.equal(identity.controllerVoters[0].directoryId, identity.directoryId);
  assert.notEqual(identity.directoryId, (await loadKafkaStorageDirectoryIdentity(second)).directoryId);

  const loaded = await loadKafkaStorageIdentity(first);
  assert.equal(loaded.clusterId, identity.clusterId);
  assert.equal(loaded.nodeId, identity.nodeId);
  assert.equal(loaded.directoryId, identity.directoryId);
  assert.deepEqual(loaded.controllerEndpoint, identity.controllerEndpoint);
  assert.deepEqual(loaded.controllerVoters, identity.controllerVoters);
  const metadata = await readFile(join(first, 'meta.properties'), 'utf8');
  assert.match(metadata, /controller\.endpoint\.port=9093/u);

  assert.match(generateKafkaUuid(), /^[A-Za-z0-9_-]{22}$/u);

  const remoteVoter = [{
    nodeId: 1, directoryId, endpoints: [endpoint],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }];
  const remoteLocal = await formatKafkaStorage({
    logDirectory: join(root, 'remote-local'),
    clusterId,
    nodeId: 2,
    controllerEndpoint: endpoint,
    controllerVoters: remoteVoter,
  });
  assert.notEqual(remoteLocal.directoryId, directoryId);
  assert.deepEqual((await loadKafkaStorageIdentity(join(root, 'remote-local'))).controllerVoters, remoteVoter);
});

test('format validates directories, cluster identity, voters, and local endpoints', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-invalid-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const options = { logDirectory: join(root, 'store'), clusterId, nodeId: 2 };
  await assert.rejects(formatKafkaStorage({ ...options, logDirectory: '' }), /directory must not be empty/u);
  await assert.rejects(formatKafkaStorage({ ...options, logDirectories: 'invalid' }), /list of non-empty paths/u);
  await assert.rejects(formatKafkaStorage({ ...options, logDirectories: [''] }), /list of non-empty paths/u);
  await assert.rejects(formatKafkaStorage({ ...options, clusterId: 'bad' }), /cluster ID/u);
  await assert.rejects(formatKafkaStorage({ ...options, nodeId: -1 }), /node ID/u);

  const directory = join(root, 'same-directory');
  await assert.rejects(formatKafkaStorage({
    ...options, logDirectory: directory, logDirectories: [directory],
  }), /already listed/u);

  const occupied = join(root, 'occupied');
  await mkdir(occupied);
  await writeFile(join(occupied, 'existing'), 'present');
  await assert.rejects(formatKafkaStorage({ ...options, logDirectory: occupied }), /must be empty/u);
  await writeFile(join(occupied, 'meta.properties'), 'version=1');
  await assert.rejects(formatKafkaStorage({ ...options, logDirectory: occupied }), /already formatted/u);

  const remoteVoter = [{
    nodeId: 1, directoryId, endpoints: [endpoint],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }];
  await assert.rejects(formatKafkaStorage({
    ...options, logDirectory: join(root, 'invalid-endpoint'), controllerVoters: remoteVoter,
    controllerEndpoint: { ...endpoint, port: 0 },
  }), /valid controller endpoint/u);
  await assert.rejects(formatKafkaStorage({
    ...options, logDirectory: join(root, 'invalid-voters'),
    controllerVoters: [{ ...remoteVoter[0], directoryId: 'bad' }],
  }), /UUID/u);
});

test('storage loaders distinguish missing, malformed, and incomplete metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-meta-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const directory = join(root, 'store');
  await mkdir(directory);
  await assert.rejects(loadKafkaStorageDirectoryIdentity(directory), /not formatted/u);
  const unreadableMetadata = join(root, 'unreadable');
  await mkdir(unreadableMetadata);
  await mkdir(join(unreadableMetadata, 'meta.properties'));
  await assert.rejects(loadKafkaStorageDirectoryIdentity(unreadableMetadata), /could not be read/u);

  const base = [
    'version=1', `cluster.id=${clusterId}`, 'node.id=2', `directory.id=${directoryId}`,
  ];
  const invalidProperties = [
    ['not-a-property', ...base],
    [...base, `node.id=3`],
    ['version=2', ...base.slice(1)],
    ['version=1', ...base.slice(1).map((line) => line.startsWith('cluster.id=') ? 'cluster.id=bad' : line)],
    ['version=1', `cluster.id=${clusterId}`, 'node.id=00', `directory.id=${directoryId}`],
    ['version=1', `cluster.id=${clusterId}`, 'node.id=2147483648', `directory.id=${directoryId}`],
    ['version=1', `cluster.id=${clusterId}`, 'node.id=2', 'directory.id=bad'],
    [...base, 'controller.endpoint.name=CONTROLLER'],
    [...base, 'controller.endpoint.name=', 'controller.endpoint.host=host', 'controller.endpoint.port=9093'],
    [...base, 'controller.endpoint.name=CONTROLLER', 'controller.endpoint.host=host', 'controller.endpoint.port=0'],
    [...base, 'controller.endpoint.name=CONTROLLER', 'controller.endpoint.host=host', 'controller.endpoint.port=09'],
  ];
  for (const properties of invalidProperties) {
    await writeFile(join(directory, 'meta.properties'), properties.join('\n'));
    await assert.rejects(loadKafkaStorageDirectoryIdentity(directory), /metadata/u);
  }

  const withoutEndpoint = [...base].join('\n');
  await writeFile(join(directory, 'meta.properties'), withoutEndpoint);
  const metadataOnly = await loadKafkaStorageDirectoryIdentity(directory);
  assert.equal(metadataOnly.clusterId, clusterId);
  assert.equal(metadataOnly.controllerEndpoint, undefined);
  await assert.rejects(loadKafkaStorageIdentity(directory), /could not be read/u);

  const snapshotPath = join(directory, '__cluster_metadata-0', '00000000000000000000-0000000000.checkpoint');
  await mkdir(join(directory, '__cluster_metadata-0'));
  await writeFile(snapshotPath, Uint8Array.of(1, 2, 3));
  await assert.rejects(loadKafkaStorageIdentity(directory), /is invalid/u);
});

test('storage loader recovers the controller endpoint from the bootstrap voter', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-fallback-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const directory = join(root, 'store');
  await mkdir(directory);
  await writeFile(join(directory, 'meta.properties'), [
    'version=1', `cluster.id=${clusterId}`, 'node.id=2', `directory.id=${directoryId}`,
  ].join('\n'));
  const voters = [{
    nodeId: 2, directoryId, endpoints: [endpoint],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }];
  const snapshot = encodeKafkaBootstrapSnapshot({
    nodeId: 2, directoryId, controllerEndpoint: endpoint, voters, lastContainedLogTimestamp: 0,
  });
  const metadataDirectory = join(directory, '__cluster_metadata-0');
  await mkdir(metadataDirectory);
  await writeFile(join(metadataDirectory, '00000000000000000000-0000000000.checkpoint'), snapshot);
  const loaded = await loadKafkaStorageIdentity(directory);
  assert.deepEqual(loaded.controllerEndpoint, endpoint);
  assert.deepEqual(loaded.controllerVoters, voters);
});

test('storage loader rejects bootstrap state without a usable controller endpoint', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-no-endpoint-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const directory = join(root, 'store');
  await mkdir(directory);
  await writeFile(join(directory, 'meta.properties'), [
    'version=1', `cluster.id=${clusterId}`, 'node.id=2', `directory.id=${directoryId}`,
  ].join('\n'));
  const remoteVoter = [{
    nodeId: 1, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw', endpoints: [endpoint],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }];
  const snapshot = encodeKafkaBootstrapSnapshot({
    nodeId: 1, directoryId: remoteVoter[0].directoryId, controllerEndpoint: endpoint,
    voters: remoteVoter, lastContainedLogTimestamp: 0,
  });
  const metadataDirectory = join(directory, '__cluster_metadata-0');
  await mkdir(metadataDirectory);
  await writeFile(join(metadataDirectory, '00000000000000000000-0000000000.checkpoint'), snapshot);
  await assert.rejects(loadKafkaStorageIdentity(directory), /is invalid/u);
});
