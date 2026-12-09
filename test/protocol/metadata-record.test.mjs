import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import { decodeKafkaMetadataRecord, encodeKafkaMetadataRecord } from '../../dist/protocol/metadata-record.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';
const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';

const records = [
  { type: 'topic', name: 'orders', topicId },
  {
    type: 'partition', partitionId: 3, topicId, replicas: [1, 2], isr: [1], removingReplicas: [], addingReplicas: [],
    leader: 1, leaderRecoveryState: 1, leaderEpoch: 7, partitionEpoch: 9, directories: [directoryId],
    eligibleLeaderReplicas: [2], lastKnownElr: [],
  },
  {
    type: 'partition-change', partitionId: 3, topicId, isr: [1], leader: 2, replicas: [1, 2],
    removingReplicas: [], addingReplicas: [2], leaderRecoveryState: 1, directories: [directoryId],
    eligibleLeaderReplicas: [2], lastKnownElr: [],
  },
  {
    type: 'partition-change', partitionId: 4, topicId, isr: null, leader: -2, replicas: null,
    removingReplicas: null, addingReplicas: null, leaderRecoveryState: -1, directories: null,
    eligibleLeaderReplicas: null, lastKnownElr: null,
  },
  { type: 'remove-topic', topicId },
  { type: 'unregister-broker', brokerId: 1, brokerEpoch: 12n },
  { type: 'producer-ids', brokerId: 1, brokerEpoch: 12n, nextProducerId: 80n },
  {
    type: 'broker-registration', brokerId: 1, incarnationId: directoryId, brokerEpoch: 12n,
    endpoints: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 9092, securityProtocol: 0 }],
    features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 3 }],
    rack: 'rack-a', fenced: false, inControlledShutdown: true, isMigratingZkBroker: true,
    logDirs: [topicId], cordonedLogDirs: [directoryId],
  },
  {
    type: 'broker-registration-change', brokerId: 1, brokerEpoch: 12n, fenced: -1,
    inControlledShutdown: 1, logDirs: [directoryId], cordonedLogDirs: null,
  },
  { type: 'broker-registration-change', brokerId: 2, brokerEpoch: 13n },
  {
    type: 'controller-registration', controllerId: 1, incarnationId: directoryId, zkMigrationReady: true,
    endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
  },
  { type: 'unregister-controller', controllerId: 1 },
  { type: 'topic-config', topicName: 'orders', name: 'cleanup.policy', value: 'compact' },
  { type: 'topic-config', topicName: 'orders', name: 'retention.ms', value: null },
  { type: 'client-metrics-config', resourceName: 'client-a', name: 'metrics', value: 'bytes-in' },
  {
    type: 'user-scram-credential', name: 'alice', mechanism: 1, salt: Uint8Array.of(1, 2, 3),
    storedKey: new Uint8Array(32).fill(4), serverKey: new Uint8Array(32).fill(5), iterations: 4096,
  },
  { type: 'remove-user-scram-credential', name: 'alice', mechanism: 2 },
  {
    type: 'delegation-token', owner: 'User:alice', requester: 'User:admin', renewers: ['User:renewal'],
    issueTimestamp: 1n, maxTimestamp: 20n, expirationTimestamp: 10n, tokenId: 'token-1',
  },
  { type: 'remove-delegation-token', tokenId: 'token-1' },
  {
    type: 'access-control-entry', id: directoryId, resourceType: 2, resourceName: 'orders', patternType: 3,
    principal: 'User:alice', host: '*', operation: 3, permissionType: 2,
  },
  { type: 'remove-access-control-entry', id: directoryId },
  { type: 'feature-level', name: 'metadata.version', featureLevel: 3 },
  {
    type: 'client-quota', entity: [{ entityType: 'user', entityName: 'alice' }, { entityType: 'client-id', entityName: null }],
    key: 'producer_byte_rate', value: 1000.5, remove: false,
  },
];

test('metadata record variants encode and decode their complete fields', () => {
  for (const record of records) {
    assert.deepEqual(decodeKafkaMetadataRecord(encodeKafkaMetadataRecord(record)), record, record.type);
  }
});

test('metadata record decoders reject unsupported framing and versions', () => {
  assert.throws(() => decodeKafkaMetadataRecord(new KafkaEncoder().writeUnsignedVarInt(0).toUint8Array()), /frame version/);
  assert.throws(() => decodeKafkaMetadataRecord(
    new KafkaEncoder().writeUnsignedVarInt(1).writeUnsignedVarInt(99).writeUnsignedVarInt(0).toUint8Array(),
  ), /unsupported type/);
  assert.throws(() => decodeKafkaMetadataRecord(
    new KafkaEncoder().writeUnsignedVarInt(1).writeUnsignedVarInt(2).writeUnsignedVarInt(1).toUint8Array(),
  ), /TopicRecord uses unsupported version/);
});

test('metadata record encoders validate identifiers and feature metadata', () => {
  assert.throws(() => encodeKafkaMetadataRecord({ type: 'topic', name: 'x', topicId: 'invalid' }), /16-byte base64url UUID/);
  assert.throws(() => encodeKafkaMetadataRecord({ type: 'feature-level', name: '', featureLevel: 1 }), /invalid feature metadata/);
  assert.throws(() => encodeKafkaMetadataRecord({ type: 'feature-level', name: 'x', featureLevel: 0x8000 }), /invalid feature metadata/);
  assert.throws(() => encodeKafkaMetadataRecord({ type: 'client-metrics-config', resourceName: '', name: 'm', value: null }), /empty name/);
});
