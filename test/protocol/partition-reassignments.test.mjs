import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAlterPartitionReassignmentsRequest, decodeAlterPartitionReassignmentsResponse,
  decodeListPartitionReassignmentsRequest, decodeListPartitionReassignmentsResponse,
  encodeAlterPartitionReassignmentsRequest, encodeAlterPartitionReassignmentsResponse,
  encodeListPartitionReassignmentsRequest, encodeListPartitionReassignmentsResponse,
} from '../../dist/protocol/partition-reassignments.js';

test('partition reassignment codecs round trip altered and ongoing assignments', () => {
  for (const version of [0, 1]) {
    const request = {
      timeoutMs: 5000, ...(version >= 1 ? { allowReplicationFactorChange: false } : {}),
      topics: [{ name: 'orders', partitions: [
        { partitionIndex: 0, replicas: [1, 2] }, { partitionIndex: 1, replicas: null },
      ] }],
    };
    const expectedRequest = {
      timeoutMs: 5000,
      allowReplicationFactorChange: version >= 1 ? false : true,
      topics: request.topics,
    };
    assert.deepEqual(decodeAlterPartitionReassignmentsRequest(version, encodeAlterPartitionReassignmentsRequest(version, request)), expectedRequest);
    const response = {
      throttleTimeMs: 2, allowReplicationFactorChange: false, errorCode: 0, errorMessage: null,
      responses: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0, errorMessage: null }] }],
    };
    const expectedResponse = { ...response, allowReplicationFactorChange: version >= 1 ? false : true };
    assert.deepEqual(decodeAlterPartitionReassignmentsResponse(version, encodeAlterPartitionReassignmentsResponse(version, response)), expectedResponse);
  }

  const listRequest = {
    timeoutMs: 3000, topics: [{ name: 'orders', partitionIndexes: [0, 2] }],
  };
  assert.deepEqual(decodeListPartitionReassignmentsRequest(encodeListPartitionReassignmentsRequest(listRequest)), listRequest);
  assert.deepEqual(decodeListPartitionReassignmentsRequest(encodeListPartitionReassignmentsRequest()), {
    timeoutMs: 60_000, topics: null,
  });
  const listResponse = {
    throttleTimeMs: 2, errorCode: 0, errorMessage: null,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, replicas: [1, 2], addingReplicas: [2], removingReplicas: [3],
    }] }],
  };
  assert.deepEqual(decodeListPartitionReassignmentsResponse(encodeListPartitionReassignmentsResponse(listResponse)), listResponse);
});

test('partition reassignment validates versions, ranges, and assignment IDs', () => {
  assert.throws(() => encodeAlterPartitionReassignmentsRequest(2, { topics: [] }), /not supported/);
  assert.throws(() => encodeAlterPartitionReassignmentsRequest(1, {
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0x8000_0000, replicas: [] }] }],
  }), /INT32/);
  assert.throws(() => encodeListPartitionReassignmentsRequest({ timeoutMs: 0x8000_0000 }), /INT32/);
  assert.throws(() => encodeListPartitionReassignmentsResponse({
    throttleTimeMs: 0, errorCode: 0, errorMessage: null,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, replicas: [0x8000_0000], addingReplicas: [], removingReplicas: [],
    }] }],
  }), /INT32/);
});
