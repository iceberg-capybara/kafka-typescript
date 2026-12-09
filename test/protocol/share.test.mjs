import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeShareAcknowledgeRequest,
  decodeShareAcknowledgeResponse,
  decodeShareFetchRequest,
  decodeShareFetchResponse,
  decodeShareGroupDescribeRequest,
  decodeShareGroupDescribeResponse,
  decodeShareGroupHeartbeatRequest,
  decodeShareGroupHeartbeatResponse,
  encodeShareAcknowledgeRequest,
  encodeShareAcknowledgeResponse,
  encodeShareFetchRequest,
  encodeShareFetchResponse,
  encodeShareGroupDescribeRequest,
  encodeShareGroupDescribeResponse,
  encodeShareGroupHeartbeatRequest,
  encodeShareGroupHeartbeatResponse,
} from '../../dist/protocol/share.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const acknowledgementBatches = [{
  firstOffset: 10n, lastOffset: 12n, acknowledgeTypes: [0, 1, 2, 3, 4],
}];
const leader = { leaderId: 2, leaderEpoch: 5 };
const nodeEndpoints = [{ nodeId: 2, host: 'broker-a', port: 9092, rack: null }];

test('share group heartbeat requests and responses round trip assigned topics', () => {
  const request = {
    groupId: 'share-group', memberId: 'member-a', memberEpoch: 4, rackId: 'rack-a',
    subscribedTopicNames: ['orders', 'payments'],
  };
  assert.deepEqual(decodeShareGroupHeartbeatRequest(1,
    encodeShareGroupHeartbeatRequest(1, request)), request);
  const nullableRequest = { ...request, rackId: null, subscribedTopicNames: null };
  assert.deepEqual(decodeShareGroupHeartbeatRequest(1,
    encodeShareGroupHeartbeatRequest(1, nullableRequest)), nullableRequest);

  const response = {
    throttleTimeMs: 2, errorCode: 0, errorMessage: null, memberId: 'member-a', memberEpoch: 5,
    heartbeatIntervalMs: 3_000, assignment: [{ topicId, partitions: [0, 2] }],
  };
  assert.deepEqual(decodeShareGroupHeartbeatResponse(1,
    encodeShareGroupHeartbeatResponse(1, response)), response);
  const empty = { ...response, errorCode: 25, errorMessage: 'rejoin required', memberId: null, assignment: null };
  assert.deepEqual(decodeShareGroupHeartbeatResponse(1,
    encodeShareGroupHeartbeatResponse(1, empty)), empty);
});

test('share group describe requests and responses preserve member assignments', () => {
  const request = { groupIds: ['share-group', 'other'], includeAuthorizedOperations: true };
  assert.deepEqual(decodeShareGroupDescribeRequest(1,
    encodeShareGroupDescribeRequest(1, request)), request);
  assert.deepEqual(decodeShareGroupDescribeRequest(1,
    encodeShareGroupDescribeRequest(1, { groupIds: [], includeAuthorizedOperations: false })),
  { groupIds: [], includeAuthorizedOperations: false });

  const response = {
    throttleTimeMs: 3,
    groups: [{
      errorCode: 0, errorMessage: null, groupId: 'share-group', groupState: 'Stable',
      groupEpoch: 6, assignmentEpoch: 7, assignorName: 'uniform', authorizedOperations: 15,
      members: [{
        memberId: 'member-a', rackId: null, memberEpoch: 6, clientId: 'client-a',
        clientHost: '/127.0.0.1', subscribedTopicNames: ['orders'],
        assignment: { topicPartitions: [{ topicId, topicName: 'orders', partitions: [0, 1] }] },
      }],
    }],
  };
  assert.deepEqual(decodeShareGroupDescribeResponse(1,
    encodeShareGroupDescribeResponse(1, response)), response);
});

test('share fetch requests preserve versioned fetch options, acknowledgements, and forgotten topics', () => {
  const topics = [{ topicId, partitions: [{
    partitionIndex: 1,
    acknowledgementBatches,
  }] }];
  const forgottenTopicsData = [{ topicId, partitions: [2] }];
  const requestV1 = {
    groupId: 'share-group', memberId: 'member-a', shareSessionEpoch: 4,
    maxWaitMs: 1_000, minBytes: 1, maxBytes: 10_000, maxRecords: 50, batchSize: 10,
    topics, forgottenTopicsData,
  };
  assert.deepEqual(decodeShareFetchRequest(1, encodeShareFetchRequest(1, requestV1)), requestV1);
  const requestV2 = {
    ...requestV1, groupId: null, memberId: null, shareAcquireMode: 1, isRenewAck: true,
  };
  assert.deepEqual(decodeShareFetchRequest(2, encodeShareFetchRequest(2, requestV2)), requestV2);
});

test('share fetch responses preserve records, acquired offsets, leaders, and endpoints', () => {
  const response = {
    throttleTimeMs: 2, errorCode: 0, errorMessage: null, acquisitionLockTimeoutMs: 50,
    responses: [{
      topicId,
      partitions: [{
        partitionIndex: 1, errorCode: 0, errorMessage: null,
        acknowledgeErrorCode: 0, acknowledgeErrorMessage: null, currentLeader: leader,
        records: Uint8Array.of(1, 2, 3),
        acquiredRecords: [{ firstOffset: 20n, lastOffset: 22n, deliveryCount: 2 }],
      }],
    }],
    nodeEndpoints,
  };
  assert.deepEqual(decodeShareFetchResponse(1, encodeShareFetchResponse(1, response)), response);
  assert.deepEqual(decodeShareFetchResponse(2, encodeShareFetchResponse(2, response)), response);
});

test('share acknowledgement requests and responses round trip every acknowledgement type', () => {
  const request = {
    groupId: 'share-group', memberId: 'member-a', shareSessionEpoch: 8,
    topics: [{ topicId, partitions: [{ partitionIndex: 1, acknowledgementBatches }] }],
  };
  assert.deepEqual(decodeShareAcknowledgeRequest(1,
    encodeShareAcknowledgeRequest(1, request)), request);
  const requestV2 = { ...request, groupId: null, memberId: null, isRenewAck: true };
  assert.deepEqual(decodeShareAcknowledgeRequest(2,
    encodeShareAcknowledgeRequest(2, requestV2)), requestV2);

  const response = {
    throttleTimeMs: 4, errorCode: 0, errorMessage: null, acquisitionLockTimeoutMs: 75,
    responses: [{ topicId, partitions: [{
      partitionIndex: 1, errorCode: 0, errorMessage: null, currentLeader: leader,
    }] }],
    nodeEndpoints,
  };
  assert.deepEqual(decodeShareAcknowledgeResponse(2,
    encodeShareAcknowledgeResponse(2, response)), response);
  assert.deepEqual(decodeShareAcknowledgeResponse(1,
    encodeShareAcknowledgeResponse(1, response)), { ...response, acquisitionLockTimeoutMs: 0 });
});

test('share protocol codecs validate versions, nullable markers, required arrays, and values', () => {
  const heartbeat = {
    groupId: 'g', memberId: 'm', memberEpoch: 0, rackId: null, subscribedTopicNames: null,
  };
  assert.throws(() => encodeShareGroupHeartbeatRequest(0, heartbeat), /API version 0 is not supported/u);
  assert.throws(() => decodeShareGroupHeartbeatResponse(2, new Uint8Array()), /API version 2 is not supported/u);
  assert.throws(() => encodeShareGroupDescribeRequest(0, { groupIds: [], includeAuthorizedOperations: false }), /API version 0 is not supported/u);
  assert.throws(() => encodeShareFetchRequest(0, { topics: [], forgottenTopicsData: [] }), /API version 0 is not supported/u);
  assert.throws(() => decodeShareFetchResponse(3, new Uint8Array()), /API version 3 is not supported/u);
  assert.throws(() => encodeShareAcknowledgeRequest(0, { topics: [] }), /API version 0 is not supported/u);
  assert.throws(() => decodeShareAcknowledgeResponse(3, new Uint8Array()), /API version 3 is not supported/u);

  const invalidAssignment = new KafkaEncoder()
    .writeInt32(0).writeInt16(0).writeCompactNullableString(null).writeCompactNullableString(null)
    .writeInt32(0).writeInt32(0).writeInt8(0).toUint8Array();
  assert.throws(() => decodeShareGroupHeartbeatResponse(1, invalidAssignment), /invalid assignment presence/u);
  assert.throws(() => decodeShareGroupHeartbeatResponse(1,
    encodeShareGroupHeartbeatResponse(1, {
      throttleTimeMs: -1, errorCode: 0, errorMessage: null, memberId: null,
      memberEpoch: 0, heartbeatIntervalMs: 0, assignment: null,
    })), /negative throttle/u);

  assert.throws(() => decodeShareGroupDescribeRequest(1, new KafkaEncoder()
    .writeCompactNullableArray(null, () => {}).writeBoolean(false).writeTaggedFields().toUint8Array()), /COMPACT_ARRAY cannot be null/u);
  assert.throws(() => decodeShareGroupDescribeResponse(1, new KafkaEncoder()
    .writeInt32(0).writeCompactNullableArray(null, () => {}).writeTaggedFields().toUint8Array()), /COMPACT_ARRAY cannot be null/u);
  assert.throws(() => decodeShareGroupDescribeResponse(1, encodeShareGroupDescribeResponse(1, {
    throttleTimeMs: -1, groups: [],
  })), /negative throttle/u);
  assert.throws(() => encodeShareGroupDescribeResponse(1, {
    throttleTimeMs: 0, groups: [{
      errorCode: 0, errorMessage: null, groupId: 'g', groupState: 'Empty', groupEpoch: 0,
      assignmentEpoch: 0, assignorName: 'a', members: [{
        memberId: 'm', rackId: null, memberEpoch: 0, clientId: 'c', clientHost: 'h',
        subscribedTopicNames: [], assignment: { topicPartitions: [{ topicId: 'bad', topicName: 't', partitions: [] }] },
      }], authorizedOperations: 0,
    }],
  }), /16-byte base64url UUID/u);

  const nullFetchTopics = new KafkaEncoder()
    .writeCompactNullableString(null).writeCompactNullableString(null)
    .writeInt32(0).writeInt32(0).writeInt32(0).writeInt32(0).writeInt32(0).writeInt32(0)
    .writeCompactNullableArray(null, () => {}).toUint8Array();
  assert.throws(() => decodeShareFetchRequest(1, nullFetchTopics), /COMPACT_ARRAY cannot be null/u);
  const nullFetchResponses = new KafkaEncoder()
    .writeInt32(0).writeInt16(0).writeCompactNullableString(null).writeInt32(0)
    .writeCompactNullableArray(null, () => {}).toUint8Array();
  assert.throws(() => decodeShareFetchResponse(1, nullFetchResponses), /COMPACT_ARRAY cannot be null/u);
  assert.throws(() => decodeShareFetchResponse(1, encodeShareFetchResponse(1, {
    throttleTimeMs: -1, errorCode: 0, errorMessage: null, acquisitionLockTimeoutMs: 0,
    responses: [], nodeEndpoints: [],
  })), /negative throttle/u);
  assert.throws(() => encodeShareFetchRequest(1, {
    groupId: null, memberId: null, shareSessionEpoch: 0, maxWaitMs: 0, minBytes: 0,
    maxBytes: 0, maxRecords: 0, batchSize: 0,
    topics: [{ topicId: 'bad', partitions: [] }], forgottenTopicsData: [],
  }), /16-byte base64url UUID/u);

  const nullAcknowledgeTopics = new KafkaEncoder()
    .writeCompactNullableString(null).writeCompactNullableString(null).writeInt32(0)
    .writeCompactNullableArray(null, () => {}).toUint8Array();
  assert.throws(() => decodeShareAcknowledgeRequest(1, nullAcknowledgeTopics), /COMPACT_ARRAY cannot be null/u);
  const nullAcknowledgeResponses = new KafkaEncoder()
    .writeInt32(0).writeInt16(0).writeCompactNullableString(null).writeInt32(0)
    .writeCompactNullableArray(null, () => {}).toUint8Array();
  assert.throws(() => decodeShareAcknowledgeResponse(2, nullAcknowledgeResponses), /COMPACT_ARRAY cannot be null/u);
  assert.throws(() => decodeShareAcknowledgeResponse(2, encodeShareAcknowledgeResponse(2, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, acquisitionLockTimeoutMs: -1,
    responses: [], nodeEndpoints: [],
  })), /negative throttle/u);

  for (const type of [-1, 5, 1.5]) {
    assert.throws(() => encodeShareAcknowledgeRequest(1, {
      groupId: 'g', memberId: 'm', shareSessionEpoch: 0,
      topics: [{ topicId, partitions: [{
        partitionIndex: 0,
        acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [type] }],
      }] }],
    }), /acknowledge type .* is not supported/u);
  }
});

test('share acknowledgement decoder validates acknowledgement types and compact response tails', () => {
  const invalidType = new KafkaEncoder()
    .writeCompactNullableString('g').writeCompactNullableString('m').writeInt32(0)
    .writeCompactArray([{ topicId, partitions: [{ partitionIndex: 0 }] }], (topic, output) => {
      output.writeRawBytes(Buffer.from(topic.topicId, 'base64url'))
        .writeCompactArray(topic.partitions, (_partition, partitionOutput) => {
          partitionOutput.writeInt32(0)
            .writeCompactArray([{ firstOffset: 0n, lastOffset: 0n }], (_batch, batchOutput) => {
              batchOutput.writeInt64(0n).writeInt64(0n)
                .writeCompactArray([5], (value, typeOutput) => typeOutput.writeInt8(value))
                .writeTaggedFields();
            })
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields().toUint8Array();
  assert.throws(() => decodeShareAcknowledgeRequest(1, invalidType), /acknowledge type 5 is not supported/u);

  const valid = encodeShareAcknowledgeResponse(1, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, acquisitionLockTimeoutMs: 0,
    responses: [], nodeEndpoints: [],
  });
  assert.throws(() => decodeShareAcknowledgeResponse(1,
    Uint8Array.from([...valid, 0])), /unread bytes/u);
});
