import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeOffsetForLeaderEpochRequest, decodeOffsetForLeaderEpochResponse,
  encodeOffsetForLeaderEpochRequest, encodeOffsetForLeaderEpochResponse,
} from '../../dist/protocol/leader-epoch.js';

test('OffsetForLeaderEpoch codecs round trip versions 2 through 4', () => {
  for (const version of [2, 3, 4]) {
    const request = {
      replicaId: 1,
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 2, currentLeaderEpoch: 4, leaderEpoch: 3 }] }],
    };
    const expectedRequest = {
      ...(version >= 3 ? { replicaId: 1 } : {}),
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 2, currentLeaderEpoch: 4, leaderEpoch: 3 }] }],
    };
    assert.deepEqual(decodeOffsetForLeaderEpochRequest(version, encodeOffsetForLeaderEpochRequest(version, request)), expectedRequest);
    const response = {
      throttleTimeMs: 2,
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 2, errorCode: 0, leaderEpoch: 4, endOffset: 90n }] }],
    };
    assert.deepEqual(decodeOffsetForLeaderEpochResponse(version, encodeOffsetForLeaderEpochResponse(version, response)), response);
  }
});

test('OffsetForLeaderEpoch validates versions, request values, and response throttle time', () => {
  assert.throws(() => encodeOffsetForLeaderEpochRequest(1, { topics: [] }), /not supported/);
  assert.throws(() => encodeOffsetForLeaderEpochRequest(2, { replicaId: -3, topics: [] }), /replica ID/);
  assert.throws(() => encodeOffsetForLeaderEpochRequest(2, { topics: [{ name: 1, partitions: [] }] }), /topic name/);
  assert.throws(() => encodeOffsetForLeaderEpochRequest(2, {
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0x8000_0000, leaderEpoch: 0 }] }],
  }), /partition index/);
  assert.throws(() => encodeOffsetForLeaderEpochRequest(3, {
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, currentLeaderEpoch: -2, leaderEpoch: 0 }] }],
  }), /current leader epoch/);
  assert.throws(() => encodeOffsetForLeaderEpochRequest(2, {
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, leaderEpoch: 0x8000_0000 }] }],
  }), /requested epoch/);
  assert.throws(() => encodeOffsetForLeaderEpochResponse(4, { throttleTimeMs: -1, topics: [] }), /throttle time/);
  const negativeThrottle = new KafkaEncoder().writeInt32(-1).writeArray([], () => {}).toUint8Array();
  assert.throws(() => decodeOffsetForLeaderEpochResponse(2, negativeThrottle), /negative throttle/);
});
