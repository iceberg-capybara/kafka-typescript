import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeShareGroupRecordKey,
  decodeShareGroupRecordValue,
  encodeShareGroupRecordKey,
  encodeShareGroupRecordValue,
} from '../../dist/protocol/share-group-record.js';
import {
  decodeStreamsGroupRecordKey,
  decodeStreamsGroupRecordValue,
  encodeStreamsGroupRecordKey,
  encodeStreamsGroupRecordValue,
} from '../../dist/protocol/streams-group-record.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';

function roundTripShareRecord(key, value) {
  const bytes = encodeShareGroupRecordKey(key);
  const recordType = new DataView(bytes.buffer, bytes.byteOffset, 2).getInt16(0);
  const decodedKey = decodeShareGroupRecordKey(recordType, bytes.subarray(2));
  assert.deepEqual(decodedKey, key);
  assert.deepEqual(decodeShareGroupRecordValue(decodedKey, encodeShareGroupRecordValue(value)), value);
}

function roundTripStreamsRecord(key, value) {
  const bytes = encodeStreamsGroupRecordKey(key);
  const recordType = new DataView(bytes.buffer, bytes.byteOffset, 2).getInt16(0);
  const decodedKey = decodeStreamsGroupRecordKey(recordType, bytes.subarray(2));
  assert.deepEqual(decodedKey, key);
  assert.deepEqual(decodeStreamsGroupRecordValue(decodedKey, encodeStreamsGroupRecordValue(value)), value);
}

test('share group metadata record variants round trip their keys and values', () => {
  roundTripShareRecord(
    { type: 'share-group-member-metadata', groupId: 'share-a', memberId: 'member-a' },
    {
      type: 'share-group-member-metadata', rackId: 'rack-a', clientId: 'client-a', clientHost: '127.0.0.1',
      subscribedTopicNames: ['orders'],
    },
  );
  roundTripShareRecord(
    { type: 'share-group-metadata', groupId: 'share-a' },
    { type: 'share-group-metadata', groupEpoch: 4, metadataHash: 10n },
  );
  roundTripShareRecord(
    { type: 'share-group-target-assignment-metadata', groupId: 'share-a' },
    { type: 'share-group-target-assignment-metadata', assignmentEpoch: 5, assignmentTimestamp: 42n },
  );
  roundTripShareRecord(
    { type: 'share-group-target-assignment', groupId: 'share-a', memberId: 'member-a' },
    { type: 'share-group-target-assignment', partitions: [{ topicId, partitions: [0, 1] }] },
  );
  roundTripShareRecord(
    { type: 'share-group-current-assignment', groupId: 'share-a', memberId: 'member-a' },
    {
      type: 'share-group-current-assignment', memberEpoch: 4, previousMemberEpoch: 3, state: 1,
      assignedPartitions: [{ topicId, partitions: [2] }],
    },
  );
  roundTripShareRecord(
    { type: 'share-group-state-partition-metadata', groupId: 'share-a' },
    {
      type: 'share-group-state-partition-metadata',
      initializingTopics: [{ topicId, topicName: 'initializing', partitions: [0] }],
      initializedTopics: [{ topicId, topicName: 'ready', partitions: [1, 2] }],
      deletingTopics: [{ topicId, topicName: 'deleting' }],
    },
  );
});

test('share group records reject unsupported types, versions, and empty identifiers', () => {
  assert.equal(decodeShareGroupRecordKey(99, new Uint8Array()), null);
  assert.throws(() => decodeShareGroupRecordKey(11, new KafkaEncoder().writeString('').toUint8Array()), /empty identifier/);
  assert.throws(() => decodeShareGroupRecordValue(
    { type: 'share-group-metadata', groupId: 'share-a' }, Uint8Array.of(0, 1),
  ), /version/);
});

const task = { subtopologyId: 'sub-0', partitions: [0, 1] };
const topology = {
  epoch: 8,
  subtopologies: [{
    subtopologyId: 'sub-0', sourceTopics: ['input'], sourceTopicRegex: ['input-.*'],
    stateChangelogTopics: [{ name: 'changelog', partitions: 1, replicationFactor: 1, topicConfigs: [{ key: 'cleanup.policy', value: 'compact' }] }],
    repartitionSinkTopics: ['repartition-out'],
    repartitionSourceTopics: [{ name: 'repartition-in', partitions: 2, replicationFactor: 1, topicConfigs: [] }],
    copartitionGroups: [{ sourceTopics: [0], sourceTopicRegex: [0], repartitionSourceTopics: [0] }],
  }],
};

test('streams group record variants round trip metadata, assignments, and topology', () => {
  roundTripStreamsRecord(
    { type: 'streams-group-metadata', groupId: 'streams-a' },
    {
      type: 'streams-group-metadata', groupEpoch: 2, metadataHash: 99n, validatedTopologyEpoch: 8,
      lastAssignmentConfigs: [{ key: 'application.id', value: 'app-a' }],
      storedDescriptionTopologyEpoch: 7, failedDescriptionTopologyEpoch: 6,
    },
  );
  roundTripStreamsRecord(
    { type: 'streams-group-member-metadata', groupId: 'streams-a', memberId: 'member-a' },
    {
      type: 'streams-group-member-metadata', groupId: 'streams-a', memberId: 'member-a',
      instanceId: 'instance-a', rackId: null, clientId: 'client-a', clientHost: 'localhost',
      rebalanceTimeoutMs: 30_000, topologyEpoch: 8, processId: 'process-a',
      userEndpoint: { host: 'localhost', port: 8080 }, clientTags: [{ key: 'version', value: '1' }],
    },
  );
  roundTripStreamsRecord(
    { type: 'streams-group-target-assignment-metadata', groupId: 'streams-a' },
    { type: 'streams-group-target-assignment-metadata', assignmentEpoch: 4, assignmentTimestamp: 123n },
  );
  roundTripStreamsRecord(
    { type: 'streams-group-target-assignment', groupId: 'streams-a', memberId: 'member-a' },
    { type: 'streams-group-target-assignment', activeTasks: [task], standbyTasks: [], warmupTasks: [task] },
  );
  roundTripStreamsRecord(
    { type: 'streams-group-current-assignment', groupId: 'streams-a', memberId: 'member-a' },
    {
      type: 'streams-group-current-assignment', memberEpoch: 4, previousMemberEpoch: 3, state: 1,
      activeTasks: [{ ...task, assignmentEpochs: [4, 4] }], standbyTasks: [],
      warmupTasks: [{ ...task, assignmentEpochs: null }],
      activeTasksPendingRevocation: [], standbyTasksPendingRevocation: [{ ...task, assignmentEpochs: [] }],
      warmupTasksPendingRevocation: [],
    },
  );
  roundTripStreamsRecord(
    { type: 'streams-group-topology', groupId: 'streams-a' },
    { type: 'streams-group-topology', topology },
  );
});

test('streams group records reject unsupported types, versions, and empty identifiers', () => {
  assert.equal(decodeStreamsGroupRecordKey(99, new Uint8Array()), null);
  assert.throws(() => decodeStreamsGroupRecordKey(17, new KafkaEncoder().writeString('').toUint8Array()), /empty identifier/);
  assert.throws(() => decodeStreamsGroupRecordValue(
    { type: 'streams-group-metadata', groupId: 'streams-a' }, Uint8Array.of(0, 1),
  ), /version/);
});
