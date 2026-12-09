import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeShareStateDeleteRequest,
  decodeShareStateDeleteResponse,
  decodeShareStateInitializeRequest,
  decodeShareStateInitializeResponse,
  decodeShareStateReadRequest,
  decodeShareStateReadResponse,
  decodeShareStateSummaryRequest,
  decodeShareStateSummaryResponse,
  decodeShareStateWriteRequest,
  decodeShareStateWriteResponse,
  encodeShareStateDeleteRequest,
  encodeShareStateDeleteResponse,
  encodeShareStateInitializeRequest,
  encodeShareStateInitializeResponse,
  encodeShareStateReadRequest,
  encodeShareStateReadResponse,
  encodeShareStateSummaryRequest,
  encodeShareStateSummaryResponse,
  encodeShareStateWriteRequest,
  encodeShareStateWriteResponse,
} from '../../dist/protocol/share-state.js';
import { encodeKafkaUuid } from '../../dist/protocol/uuid.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const batch = { firstOffset: 10n, lastOffset: 12n, deliveryState: 2, deliveryCount: 1 };
const results = [{ topicId, partitions: [{ partition: 2, errorCode: 0, errorMessage: null }] }];

test('share state request and response codecs round trip every operation', () => {
  const initialize = {
    groupId: 'group-a',
    topics: [{ topicId, partitions: [{ partition: 2, stateEpoch: 4, startOffset: 10n }] }],
  };
  assert.deepEqual(decodeShareStateInitializeRequest(encodeShareStateInitializeRequest(initialize)), initialize);
  assert.deepEqual(decodeShareStateInitializeResponse(encodeShareStateInitializeResponse({ results })), { results });

  const read = { groupId: 'group-a', topics: [{ topicId, partitions: [{ partition: 2, leaderEpoch: 5 }] }] };
  assert.deepEqual(decodeShareStateReadRequest(encodeShareStateReadRequest(read)), read);
  const readResponse = { results: [{ topicId, partitions: [{
    partition: 2, errorCode: 0, errorMessage: 'ok', stateEpoch: 4, startOffset: 10n, stateBatches: [batch],
  }] }] };
  assert.deepEqual(decodeShareStateReadResponse(encodeShareStateReadResponse(readResponse)), readResponse);

  const summaryRequest = { groupId: 'group-a', topics: [{ topicId, partitions: [{ partition: 2, leaderEpoch: 5 }] }] };
  for (const version of [0, 1]) {
    assert.deepEqual(decodeShareStateSummaryRequest(version,
      encodeShareStateSummaryRequest(version, summaryRequest)), summaryRequest);
    const summaryResponse = { results: [{ topicId, partitions: [{
      partition: 2, errorCode: 0, errorMessage: null, stateEpoch: 4, leaderEpoch: 5,
      startOffset: 10n, deliveryCompleteCount: 3,
    }] }] };
    const expectedResponse = version === 0 ? { results: [{ topicId, partitions: [{
      ...summaryResponse.results[0].partitions[0], deliveryCompleteCount: -1,
    }] }] } : summaryResponse;
    assert.deepEqual(decodeShareStateSummaryResponse(version,
      encodeShareStateSummaryResponse(version, summaryResponse)), expectedResponse);
  }

  for (const version of [0, 1]) {
    const write = { groupId: 'group-a', topics: [{ topicId, partitions: [{
      partition: 2, stateEpoch: 4, leaderEpoch: 5, startOffset: 10n,
      deliveryCompleteCount: 3, stateBatches: [batch],
    }] }] };
    const expectedWrite = version === 0 ? { ...write, topics: [{ topicId, partitions: [{
      ...write.topics[0].partitions[0], deliveryCompleteCount: -1,
    }] }] } : write;
    assert.deepEqual(decodeShareStateWriteRequest(version,
      encodeShareStateWriteRequest(version, write)), expectedWrite);
  }
  assert.deepEqual(decodeShareStateWriteResponse(encodeShareStateWriteResponse({ results })), { results });

  const remove = { groupId: 'group-a', topics: [{ topicId, partitions: [{ partition: 2 }] }] };
  assert.deepEqual(decodeShareStateDeleteRequest(encodeShareStateDeleteRequest(remove)), remove);
  assert.deepEqual(decodeShareStateDeleteResponse(encodeShareStateDeleteResponse({ results })), { results });
});

test('share state codecs validate versions, topic IDs, and state batches', () => {
  const summaryRequest = { groupId: 'g', topics: [] };
  const summaryResponse = { results: [] };
  assert.throws(() => encodeShareStateSummaryRequest(-1, summaryRequest), /version -1 is not supported/u);
  assert.throws(() => decodeShareStateSummaryRequest(2, new Uint8Array()), /version 2 is not supported/u);
  assert.throws(() => encodeShareStateSummaryResponse(-1, summaryResponse), /version -1 is not supported/u);
  assert.throws(() => decodeShareStateSummaryResponse(2, new Uint8Array()), /version 2 is not supported/u);
  assert.throws(() => encodeShareStateWriteRequest(-1, { groupId: 'g', topics: [] }), /version -1 is not supported/u);
  assert.throws(() => decodeShareStateWriteRequest(2, new Uint8Array()), /version 2 is not supported/u);
  assert.throws(() => encodeShareStateReadRequest({ groupId: 'g', topics: [{ topicId: 'bad', partitions: [] }] }), /16-byte base64url UUID/u);
  assert.throws(() => encodeShareStateDeleteRequest({ groupId: 'g', topics: [{ topicId: 'bad', partitions: [] }] }), /16-byte base64url UUID/u);

  const invalidBatches = [
    { ...batch, firstOffset: -1n },
    { ...batch, lastOffset: 9n },
    { ...batch, deliveryState: 1 },
    { ...batch, deliveryCount: -1 },
    { ...batch, deliveryCount: 0x8000 },
  ];
  for (const invalidBatch of invalidBatches) {
    const write = { groupId: 'g', topics: [{ topicId, partitions: [{
      partition: 0, stateEpoch: 0, leaderEpoch: 0, startOffset: 0n,
      deliveryCompleteCount: 0, stateBatches: [invalidBatch],
    }] }] };
    assert.throws(() => encodeShareStateWriteRequest(1, write), /batch contains invalid values/u);
    const response = { results: [{ topicId, partitions: [{
      partition: 0, errorCode: 0, errorMessage: null, stateEpoch: 0, startOffset: 0n,
      stateBatches: [invalidBatch],
    }] }] };
    assert.throws(() => encodeShareStateReadResponse(response), /batch contains invalid values/u);
    if (invalidBatch.deliveryCount <= 0x7fff) {
      assert.throws(() => decodeShareStateReadResponse(encodeReadResponseWithBatch(invalidBatch)), /batch contains invalid values/u);
    }
  }
});

function encodeReadResponseWithBatch(value) {
  return new KafkaEncoder().writeCompactArray([{ topicId }], (topic, output) => output
    .writeRawBytes(encodeKafkaUuid(topic.topicId))
    .writeCompactArray([value], (partition, partitionOutput) => partitionOutput
      .writeInt32(0).writeInt16(0).writeCompactNullableString(null)
      .writeInt32(0).writeInt64(0n)
      .writeCompactArray([partition], (stateBatch, batchOutput) => batchOutput
        .writeInt64(stateBatch.firstOffset).writeInt64(stateBatch.lastOffset)
        .writeInt8(stateBatch.deliveryState).writeInt16(stateBatch.deliveryCount).writeTaggedFields())
      .writeTaggedFields())
    .writeTaggedFields())
    .writeTaggedFields().toUint8Array();
}
