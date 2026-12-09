import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeDescribeQuorumRequest, decodeDescribeQuorumResponse, encodeDescribeQuorumRequest, encodeDescribeQuorumResponse } from '../../dist/protocol/describe-quorum.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('DescribeQuorum request and response codecs round trip versions 0 through 2', () => {
  const request = { topics: [{ name: 'orders', partitions: [{ partitionIndex: 0 }, { partitionIndex: 2 }] }] };
  for (const version of [0, 1, 2]) {
    assert.deepEqual(decodeDescribeQuorumRequest(version, encodeDescribeQuorumRequest(version, request)), request);
    const currentVoter = {
      replicaId: 1,
      ...(version >= 2 ? { replicaDirectoryId: directoryId } : {}),
      logEndOffset: 100n,
      ...(version >= 1 ? { lastFetchTimestamp: 90n, lastCaughtUpTimestamp: 95n } : {}),
    };
    const response = {
      errorCode: 0,
      ...(version >= 2 ? { errorMessage: null } : {}),
      topics: [{ name: 'orders', partitions: [{
        partitionIndex: 0, errorCode: 0, ...(version >= 2 ? { errorMessage: null } : {}),
        leaderId: 1, leaderEpoch: 3, highWatermark: 100n, currentVoters: [currentVoter], observers: [],
      }] }],
      ...(version >= 2 ? { nodes: [{ nodeId: 1, listeners: [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }] }] } : {}),
    };
    assert.deepEqual(decodeDescribeQuorumResponse(version, encodeDescribeQuorumResponse(version, response)), response);
  }
});

test('DescribeQuorum codecs reject invalid versions and directory UUIDs', () => {
  assert.throws(() => encodeDescribeQuorumRequest(3, { topics: [] }), /not supported/);
  assert.throws(() => encodeDescribeQuorumResponse(2, {
    errorCode: 0,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, errorCode: 0, errorMessage: null, leaderId: 1, leaderEpoch: 0,
      highWatermark: 0n, currentVoters: [{ replicaId: 1, replicaDirectoryId: 'invalid', logEndOffset: 0n }],
      observers: [],
    }] }],
    nodes: [],
  }), /UUID/);
});
