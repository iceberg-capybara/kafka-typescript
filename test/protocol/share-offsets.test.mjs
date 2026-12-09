import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAlterShareGroupOffsetsRequest,
  decodeAlterShareGroupOffsetsResponse,
  decodeDeleteShareGroupOffsetsRequest,
  decodeDeleteShareGroupOffsetsResponse,
  decodeDescribeShareGroupOffsetsRequest,
  decodeDescribeShareGroupOffsetsResponse,
  encodeAlterShareGroupOffsetsRequest,
  encodeAlterShareGroupOffsetsResponse,
  encodeDeleteShareGroupOffsetsRequest,
  encodeDeleteShareGroupOffsetsResponse,
  encodeDescribeShareGroupOffsetsRequest,
  encodeDescribeShareGroupOffsetsResponse,
} from '../../dist/protocol/share-offsets.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('share group offset description round trips nullable and populated groups by version', () => {
  const request = {
    groups: [
      { groupId: 'share-a', topics: [{ topicName: 'orders', partitions: [{ partitionIndex: 0 }, { partitionIndex: 4 }] }] },
      { groupId: 'all-topics', topics: null },
    ],
  };
  for (const version of [0, 1]) {
    assert.deepEqual(decodeDescribeShareGroupOffsetsRequest(version,
      encodeDescribeShareGroupOffsetsRequest(version, request)), request);
  }

  const responseV0 = {
    throttleTimeMs: 9,
    groups: [{
      groupId: 'share-a',
      topics: [{
        topicName: 'orders', topicId,
        partitions: [{
          partitionIndex: 0, startOffset: 12n, leaderEpoch: 3,
          errorCode: 0, errorMessage: null,
        }],
      }],
      errorCode: 0, errorMessage: null,
    }],
  };
  assert.deepEqual(decodeDescribeShareGroupOffsetsResponse(0,
    encodeDescribeShareGroupOffsetsResponse(0, responseV0)), responseV0);

  const responseV1 = {
    throttleTimeMs: 11,
    groups: [{
      groupId: 'share-b',
      topics: [{
        topicName: 'payments', topicId,
        partitions: [{
          partitionIndex: 2, startOffset: 23n, leaderEpoch: 7, lag: 4n,
          errorCode: 5, errorMessage: 'not leader',
        }],
      }],
      errorCode: 5, errorMessage: 'partial result',
    }],
  };
  assert.deepEqual(decodeDescribeShareGroupOffsetsResponse(1,
    encodeDescribeShareGroupOffsetsResponse(1, responseV1)), responseV1);
});

test('share group offset alteration round trips requests and responses', () => {
  const request = {
    groupId: 'share-a',
    topics: [{ topicName: 'orders', partitions: [
      { partitionIndex: 1, startOffset: 100n },
      { partitionIndex: 2, startOffset: -1n },
    ] }],
  };
  assert.deepEqual(decodeAlterShareGroupOffsetsRequest(0,
    encodeAlterShareGroupOffsetsRequest(0, request)), request);

  const response = {
    throttleTimeMs: 3,
    errorCode: 0,
    errorMessage: null,
    responses: [{
      topicName: 'orders', topicId,
      partitions: [
        { partitionIndex: 1, errorCode: 0, errorMessage: null },
        { partitionIndex: 2, errorCode: 5, errorMessage: 'not leader' },
      ],
    }],
  };
  assert.deepEqual(decodeAlterShareGroupOffsetsResponse(0,
    encodeAlterShareGroupOffsetsResponse(0, response)), response);
});

test('share group offset deletion round trips requests and responses', () => {
  const request = { groupId: 'share-a', topics: [{ topicName: 'orders' }, { topicName: 'payments' }] };
  assert.deepEqual(decodeDeleteShareGroupOffsetsRequest(0,
    encodeDeleteShareGroupOffsetsRequest(0, request)), request);

  const response = {
    throttleTimeMs: 2,
    errorCode: 0,
    errorMessage: null,
    responses: [
      { topicName: 'orders', topicId, errorCode: 0, errorMessage: null },
      { topicName: 'payments', topicId, errorCode: 5, errorMessage: 'unknown group' },
    ],
  };
  assert.deepEqual(decodeDeleteShareGroupOffsetsResponse(0,
    encodeDeleteShareGroupOffsetsResponse(0, response)), response);
});

test('share group offset codecs reject unsupported versions, invalid values, and trailing bytes', () => {
  const request = { groups: [{ groupId: 'g', topics: [] }] };
  assert.throws(() => encodeDescribeShareGroupOffsetsRequest(-1, request), /API version -1 is not supported/u);
  assert.throws(() => decodeDescribeShareGroupOffsetsRequest(2, new Uint8Array()), /API version 2 is not supported/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsRequest(0.5, request), /API version 0.5 is not supported/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsRequest(0, { groups: [{ groupId: 1, topics: [] }] }), /group ID must be a string/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsRequest(0, {
    groups: [{ groupId: 'g', topics: [{ topicName: 1, partitions: [] }] }],
  }), /topic name must be a string/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsRequest(0, {
    groups: [{ groupId: 'g', topics: [{ topicName: 't', partitions: [{ partitionIndex: 0x8000_0000 }] }] }],
  }), /partition index must be an INT32/u);

  const describeResponse = {
    throttleTimeMs: 0,
    groups: [{
      groupId: 'g', topics: [{ topicName: 't', topicId, partitions: [] }],
      errorCode: 0, errorMessage: null,
    }],
  };
  const encodedDescribe = encodeDescribeShareGroupOffsetsResponse(1, describeResponse);
  assert.throws(() => decodeDescribeShareGroupOffsetsResponse(1,
    Uint8Array.from([...encodedDescribe, 0])), /unread bytes/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsResponse(0, {
    ...describeResponse, throttleTimeMs: 0x8000_0000,
  }), /throttle time must be an INT32/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsResponse(0, {
    throttleTimeMs: 0,
    groups: [{ ...describeResponse.groups[0], errorCode: 0x8000 }],
  }), /INT16 is outside its valid range/u);
  assert.throws(() => encodeDescribeShareGroupOffsetsResponse(0, {
    throttleTimeMs: 0,
    groups: [{
      groupId: 'g', topics: [{ topicName: 't', topicId: 'bad', partitions: [] }],
      errorCode: 0, errorMessage: null,
    }],
  }), /16-byte base64url UUID/u);

  for (const [name, encode, decode, valid] of [
    ['AlterShareGroupOffsets', encodeAlterShareGroupOffsetsRequest, decodeAlterShareGroupOffsetsRequest,
      { groupId: 'g', topics: [] }],
    ['DeleteShareGroupOffsets', encodeDeleteShareGroupOffsetsRequest, decodeDeleteShareGroupOffsetsRequest,
      { groupId: 'g', topics: [] }],
  ]) {
    assert.throws(() => encode(1, valid), new RegExp(`${name} API version 1 is not supported`, 'u'));
    assert.throws(() => decode(-1, new Uint8Array()), new RegExp(`${name} API version -1 is not supported`, 'u'));
  }

  assert.throws(() => encodeAlterShareGroupOffsetsRequest(0, { groupId: 1, topics: [] }), /group ID must be a string/u);
  assert.throws(() => encodeAlterShareGroupOffsetsRequest(0, {
    groupId: 'g', topics: [{ topicName: 1, partitions: [] }],
  }), /topic name must be a string/u);
  assert.throws(() => encodeAlterShareGroupOffsetsRequest(0, {
    groupId: 'g', topics: [{ topicName: 't', partitions: [{ partitionIndex: 0x8000_0000, startOffset: 1n }] }],
  }), /partition index must be an INT32/u);
  assert.throws(() => encodeAlterShareGroupOffsetsRequest(0, {
    groupId: 'g', topics: [{ topicName: 't', partitions: [{ partitionIndex: 0, startOffset: 1n << 63n }] }],
  }), /start offset must be an INT64/u);
  assert.throws(() => encodeAlterShareGroupOffsetsRequest(0, {
    groupId: 'g', topics: [{ topicName: 't', partitions: [{ partitionIndex: 0, startOffset: -(1n << 63n) - 1n }] }],
  }), /start offset must be an INT64/u);
  assert.throws(() => encodeAlterShareGroupOffsetsResponse(0, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null,
    responses: [{ topicName: 't', topicId: 'bad', partitions: [] }],
  }), /16-byte base64url UUID/u);
  for (const [response, pattern] of [
    [{ throttleTimeMs: 0x8000_0000, errorCode: 0, errorMessage: null, responses: [] }, /throttle time must be an INT32/u],
    [{ throttleTimeMs: 0, errorCode: 0x8000, errorMessage: null, responses: [] }, /error code must be an INT16/u],
    [{ throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [{ topicName: 1, topicId, partitions: [] }] }, /topic name must be a string/u],
    [{ throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [{ topicName: 't', topicId, partitions: [{ partitionIndex: 0x8000_0000, errorCode: 0, errorMessage: null }] }] }, /partition index must be an INT32/u],
    [{ throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [{ topicName: 't', topicId, partitions: [{ partitionIndex: 0, errorCode: 0x8000, errorMessage: null }] }] }, /partition error code must be an INT16/u],
  ]) {
    assert.throws(() => encodeAlterShareGroupOffsetsResponse(0, response), pattern);
  }
  const alterResponse = encodeAlterShareGroupOffsetsResponse(0, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
  });
  assert.throws(() => decodeAlterShareGroupOffsetsResponse(0,
    Uint8Array.from([...alterResponse, 0])), /unread bytes/u);
  assert.throws(() => decodeAlterShareGroupOffsetsResponse(0,
    encodeAlterShareGroupOffsetsResponse(0, {
      throttleTimeMs: -1, errorCode: 0, errorMessage: null, responses: [],
    })), /invalid throttle time/u);

  assert.throws(() => encodeDeleteShareGroupOffsetsRequest(0, { groupId: 1, topics: [] }), /group ID must be a string/u);
  assert.throws(() => encodeDeleteShareGroupOffsetsRequest(0, { groupId: 'g', topics: [{ topicName: 1 }] }), /topic name must be a string/u);
  assert.throws(() => encodeDeleteShareGroupOffsetsResponse(0, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null,
    responses: [{ topicName: 't', topicId: 'bad', errorCode: 0, errorMessage: null }],
  }), /16-byte base64url UUID/u);
  for (const [response, pattern] of [
    [{ throttleTimeMs: 0x8000_0000, errorCode: 0, errorMessage: null, responses: [] }, /throttle time must be an INT32/u],
    [{ throttleTimeMs: 0, errorCode: 0x8000, errorMessage: null, responses: [] }, /error code must be an INT16/u],
    [{ throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [{ topicName: 1, topicId, errorCode: 0, errorMessage: null }] }, /topic name must be a string/u],
    [{ throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [{ topicName: 't', topicId, errorCode: 0x8000, errorMessage: null }] }, /topic error code must be an INT16/u],
  ]) {
    assert.throws(() => encodeDeleteShareGroupOffsetsResponse(0, response), pattern);
  }
  const deleteResponse = encodeDeleteShareGroupOffsetsResponse(0, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
  });
  assert.throws(() => decodeDeleteShareGroupOffsetsResponse(0,
    Uint8Array.from([...deleteResponse, 0])), /unread bytes/u);
  assert.throws(() => decodeDeleteShareGroupOffsetsResponse(0,
    encodeDeleteShareGroupOffsetsResponse(0, {
      throttleTimeMs: -1, errorCode: 0, errorMessage: null, responses: [],
    })), /invalid throttle time/u);
});
