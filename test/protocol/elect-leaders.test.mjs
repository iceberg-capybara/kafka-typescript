import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeElectLeadersRequest, decodeElectLeadersResponse, encodeElectLeadersRequest, encodeElectLeadersResponse } from '../../dist/protocol/elect-leaders.js';

test('ElectLeaders request and response codecs round trip versions 0 through 2', () => {
  for (const version of [0, 1, 2]) {
    const request = {
      electionType: 0, topicPartitions: [{ topic: 'orders', partitions: [0, 2] }], timeoutMs: 5000,
    };
    const expectedRequest = version === 0
      ? request
      : request;
    assert.deepEqual(decodeElectLeadersRequest(version, encodeElectLeadersRequest(version, request)), expectedRequest);
    const response = {
      throttleTimeMs: 1, errorCode: 0,
      results: [{ name: 'orders', partitions: [{ partitionIndex: 2, errorCode: 0, errorMessage: null }] }],
    };
    const expectedResponse = {
      ...response,
      errorCode: version >= 1 ? 0 : 0,
    };
    assert.deepEqual(decodeElectLeadersResponse(version, encodeElectLeadersResponse(version, response)), expectedResponse);
  }
  assert.deepEqual(decodeElectLeadersRequest(0, encodeElectLeadersRequest(0)), {
    electionType: 0, topicPartitions: null, timeoutMs: 60_000,
  });
});

test('ElectLeaders codecs reject invalid versions and request values', () => {
  assert.throws(() => encodeElectLeadersRequest(3), /not supported/);
  assert.throws(() => encodeElectLeadersRequest(0, { electionType: 1 }), /only supports preferred/);
  assert.throws(() => encodeElectLeadersRequest(1, { electionType: 128 }), /INT8/);
  assert.throws(() => encodeElectLeadersRequest(2, { timeoutMs: 0x8000_0000 }), /INT32/);
  assert.throws(() => encodeElectLeadersRequest(0, {
    topicPartitions: [{ topic: 1, partitions: [] }],
  }), /topic name must be a string/u);
  assert.throws(() => encodeElectLeadersRequest(0, {
    topicPartitions: [{ topic: 'orders', partitions: [0x8000_0000] }],
  }), /INT32/);
});
