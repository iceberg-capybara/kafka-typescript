import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeDescribeTopicPartitionsRequest,
  decodeDescribeTopicPartitionsResponse,
  encodeDescribeTopicPartitionsRequest,
  encodeDescribeTopicPartitionsResponse,
} from '../../dist/protocol/topic-partitions.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';

test('DescribeTopicPartitions request and response preserve cursors and nullable replica lists', () => {
  const request = {
    topics: ['orders', 'events'], responsePartitionLimit: 8,
    cursor: { topicName: 'orders', partitionIndex: 2 },
  };
  assert.deepEqual(decodeDescribeTopicPartitionsRequest(encodeDescribeTopicPartitionsRequest(request)), request);
  const defaultRequest = decodeDescribeTopicPartitionsRequest(encodeDescribeTopicPartitionsRequest());
  assert.deepEqual(defaultRequest, { topics: [], responsePartitionLimit: 2000, cursor: null });

  const response = {
    throttleTimeMs: 2,
    topics: [{
      errorCode: 0, name: 'orders', topicId, isInternal: false, topicAuthorizedOperations: 3,
      partitions: [{
        errorCode: 0, partitionIndex: 2, leaderId: 1, leaderEpoch: 4,
        replicaNodes: [1, 2], isrNodes: [1], eligibleLeaderReplicas: null,
        lastKnownElr: [2], offlineReplicas: [],
      }],
    }],
    nextCursor: null,
  };
  assert.deepEqual(decodeDescribeTopicPartitionsResponse(encodeDescribeTopicPartitionsResponse(response)), response);
  const nextPage = { ...response, nextCursor: { topicName: 'orders', partitionIndex: 3 } };
  assert.deepEqual(decodeDescribeTopicPartitionsResponse(encodeDescribeTopicPartitionsResponse(nextPage)), nextPage);
});

test('DescribeTopicPartitions codecs reject invalid UUIDs, cursors, and marker values', () => {
  assert.throws(() => encodeDescribeTopicPartitionsRequest({ responsePartitionLimit: 0x8000_0000 }), /INT32/);
  assert.throws(() => encodeDescribeTopicPartitionsRequest({ cursor: { topicName: 'orders', partitionIndex: 0x8000_0000 } }), /INT32/);
  assert.throws(() => encodeDescribeTopicPartitionsRequest({ cursor: { topicName: 3, partitionIndex: 0 } }), /cursor topic name/);
  assert.throws(() => encodeDescribeTopicPartitionsRequest({ topics: [null] }), /topic name/);
  assert.throws(() => encodeDescribeTopicPartitionsResponse({
    throttleTimeMs: 0, topics: [{ errorCode: 0, name: 'orders', topicId: 'bad', isInternal: false, partitions: [] }],
  }), /UUID/);
  const invalidCursorMarker = new KafkaEncoder().writeCompactArray([], () => {})
    .writeInt32(10).writeInt8(0).toUint8Array();
  assert.throws(() => decodeDescribeTopicPartitionsRequest(invalidCursorMarker), /marker is invalid/);
});

test('DescribeTopicPartitions response applies omitted optional defaults', () => {
  const response = {
    throttleTimeMs: 0,
    topics: [{ errorCode: 0, name: null, partitions: [] }],
  };
  assert.deepEqual(decodeDescribeTopicPartitionsResponse(encodeDescribeTopicPartitionsResponse(response)), {
    throttleTimeMs: 0,
    topics: [{
      errorCode: 0, name: null, topicId, isInternal: false, partitions: [], topicAuthorizedOperations: -0x8000_0000,
    }],
    nextCursor: null,
  });
});
