import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeListOffsetsRequest,
  decodeListOffsetsRequestV1,
  decodeListOffsetsResponse,
  decodeListOffsetsResponseV1,
  encodeListOffsetsRequest,
  encodeListOffsetsRequestV1,
  encodeListOffsetsResponse,
  encodeListOffsetsResponseV1,
} from '../../dist/protocol/list-offsets.js';

test('ListOffsets request and response codecs round trip supported schema boundaries', () => {
  for (const version of [1, 2, 4, 5, 6, 9, 10, 11]) {
    const request = {
      replicaId: -1, isolationLevel: 1,
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 2, timestamp: -1n, currentLeaderEpoch: 7 }] }],
      timeoutMs: 5000,
    };
    const expectedRequest = {
      replicaId: -1,
      isolationLevel: version >= 2 ? 1 : 0,
      topics: [{ name: 'orders', partitions: [{
        partitionIndex: 2, timestamp: -1n, ...(version >= 4 ? { currentLeaderEpoch: 7 } : {}),
      }] }],
      timeoutMs: version >= 10 ? 5000 : 0,
    };
    assert.deepEqual(decodeListOffsetsRequest(version, encodeListOffsetsRequest(version, request)), expectedRequest);

    const response = {
      throttleTimeMs: 3,
      topics: [{ name: 'orders', partitions: [{
        partitionIndex: 2, errorCode: 0, timestamp: -1n, offset: 12n,
        ...(version >= 4 ? { leaderEpoch: 7 } : {}),
      }] }],
    };
    const expectedResponse = { ...response, throttleTimeMs: version >= 2 ? 3 : 0 };
    assert.deepEqual(decodeListOffsetsResponse(version, encodeListOffsetsResponse(version, response)), expectedResponse);
  }
  assert.deepEqual(decodeListOffsetsRequest(1, encodeListOffsetsRequestV1({
    topic: 'orders', partitions: [{ partitionIndex: 0, timestamp: -2n }],
  })), {
    replicaId: -1, isolationLevel: 0,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, timestamp: -2n }] }], timeoutMs: 0,
  });
});

test('ListOffsets v1 compatibility helpers preserve topic and partition fields', () => {
  const request = encodeListOffsetsRequestV1({
    topic: 'orders',
    partitions: [{ partitionIndex: 2, timestamp: -2n }],
  });
  assert.deepEqual(decodeListOffsetsRequestV1(request), [{
    name: 'orders',
    partitions: [{ partition: 2, timestamp: -2n }],
  }]);

  const response = encodeListOffsetsResponseV1([{
    name: 'orders',
    partitions: [{ partition: 2, errorCode: 0, timestamp: 100n, offset: 8n }],
  }]);
  assert.deepEqual(decodeListOffsetsResponseV1(response), [{
    name: 'orders',
    partitions: [{ partitionIndex: 2, errorCode: 0, timestamp: 100n, offset: 8n }],
  }]);
});

test('ListOffsets codecs reject invalid versions, fields, duplicates, and negative throttles', () => {
  assert.throws(() => encodeListOffsetsRequest(0, { topics: [] }), /not supported/);
  assert.throws(() => encodeListOffsetsRequest(12, { topics: [] }), /not supported/);
  assert.throws(() => encodeListOffsetsRequest(1, { replicaId: -3, topics: [] }), /replica ID/);
  assert.throws(() => encodeListOffsetsRequest(2, { isolationLevel: 2, topics: [] }), /isolation level/);
  assert.throws(() => encodeListOffsetsRequest(4, {
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, timestamp: 0n, currentLeaderEpoch: -2 }] }],
  }), /leader epoch/);
  assert.throws(() => encodeListOffsetsRequest(10, { topics: [], timeoutMs: -1 }), /timeout/);
  assert.throws(() => encodeListOffsetsResponse(2, { throttleTimeMs: -1, topics: [] }), /throttle time/);
  assert.throws(() => decodeListOffsetsResponse(2, encodeListOffsetsResponse(2, {
    throttleTimeMs: 0,
    topics: [{ name: 'orders', partitions: [
      { partitionIndex: 1, errorCode: 0, timestamp: 0n, offset: 1n },
      { partitionIndex: 1, errorCode: 0, timestamp: 0n, offset: 2n },
    ] }],
  })), /partition/);
});

test('ListOffsets decoders reject invalid request fields and malformed response identities', () => {
  const invalidIsolation = new KafkaEncoder()
    .writeInt32(-1)
    .writeInt8(2)
    .writeArray([], () => {})
    .toUint8Array();
  assert.throws(() => decodeListOffsetsRequest(2, invalidIsolation), /isolation level/u);

  const responseBytes = (topics, version = 2) => {
    const encoder = new KafkaEncoder();
    if (version >= 2) {encoder.writeInt32(0);}
    encoder.writeArray(topics, (topic, output) => {
      output.writeString(topic.name).writeArray(topic.partitions, (partition, nested) => {
        nested.writeInt32(partition.index).writeInt16(0).writeInt64(0n).writeInt64(1n);
        if (version >= 4) {nested.writeInt32(partition.leaderEpoch);}
      });
    });
    return encoder.toUint8Array();
  };
  const partition = { index: 0, leaderEpoch: -1 };
  assert.throws(() => decodeListOffsetsResponse(2, responseBytes([
    { name: 'orders', partitions: [] }, { name: 'orders', partitions: [] },
  ])), /repeats or omits topic/u);
  assert.throws(() => decodeListOffsetsResponse(2, responseBytes([
    { name: '', partitions: [] },
  ])), /repeats or omits topic/u);
  assert.throws(() => decodeListOffsetsResponse(2, responseBytes([
    { name: 'orders', partitions: [{ ...partition, index: -1 }] },
  ])), /repeats or invalidates partition/u);
  assert.throws(() => decodeListOffsetsResponse(4, responseBytes([
    { name: 'orders', partitions: [{ ...partition, leaderEpoch: -2 }] },
  ], 4)), /invalid leader epoch/u);
});
