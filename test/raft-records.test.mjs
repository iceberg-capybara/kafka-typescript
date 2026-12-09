import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaDecoder } from '../dist/protocol/codec.js';
import {
  decodeAlterPartitionRequestV2,
  decodeAlterPartitionResponseV2,
  encodeAlterPartitionRequestV2,
  encodeAlterPartitionResponseV2,
} from '../dist/raft/alter-partition-protocol.js';
import { encodeKafkaLeaderChangeControlRecord } from '../dist/raft/control-record.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('AlterPartition v2 requests and responses round trip nested partitions', () => {
  const request = {
    brokerId: 3,
    brokerEpoch: 11n,
    topics: [{ topicId, partitions: [{
      partitionIndex: 4, leaderEpoch: 8, newIsr: [1, 2], leaderRecoveryState: 1, partitionEpoch: 9,
    }] }],
  };
  assert.deepEqual(decodeAlterPartitionRequestV2(encodeAlterPartitionRequestV2(request)), request);

  const response = {
    throttleTimeMs: 5,
    errorCode: 0,
    topics: [{ topicId, partitions: [{
      partitionIndex: 4, errorCode: 0, leaderId: 3, leaderEpoch: 8,
      isr: [1, 2], leaderRecoveryState: 1, partitionEpoch: 9,
    }] }],
  };
  assert.deepEqual(decodeAlterPartitionResponseV2(encodeAlterPartitionResponseV2(response)), response);
  assert.throws(() => encodeAlterPartitionRequestV2({ ...request, topics: [{ topicId: 'bad', partitions: [] }] }), /16-byte base64url UUID/u);
  assert.throws(() => encodeAlterPartitionResponseV2({ ...response, topics: [{ topicId: 'bad', partitions: [] }] }), /16-byte base64url UUID/u);
});

test('leader change control records sort grants and reject invalid voter sets', () => {
  const record = encodeKafkaLeaderChangeControlRecord({
    leaderId: 2,
    voters: [{ nodeId: 1 }, { nodeId: 2 }, { nodeId: 3 }],
    grantingVoters: [3, 1],
  });
  const key = new KafkaDecoder(record.key);
  assert.equal(key.readInt16(), 0);
  assert.equal(key.readInt16(), 2);
  key.expectEnd();

  const value = new KafkaDecoder(record.value);
  assert.equal(value.readInt16(), 0);
  assert.equal(value.readInt32(), 2);
  assert.deepEqual(value.readCompactArray((input) => {
    const nodeId = input.readInt32();
    input.readTaggedFields();
    return nodeId;
  }), [1, 2, 3]);
  assert.deepEqual(value.readCompactArray((input) => {
    const nodeId = input.readInt32();
    input.readTaggedFields();
    return nodeId;
  }), [1, 3]);
  value.readTaggedFields();
  value.expectEnd();

  const invalidSets = [
    { leaderId: 4, voters: [{ nodeId: 1 }], grantingVoters: [1] },
    { leaderId: 1, voters: [{ nodeId: 1 }, { nodeId: 1 }], grantingVoters: [1] },
    { leaderId: 1, voters: [{ nodeId: 1 }], grantingVoters: [] },
    { leaderId: 1, voters: [{ nodeId: 1 }], grantingVoters: [2] },
    { leaderId: 1, voters: [{ nodeId: 1 }, { nodeId: 2 }], grantingVoters: [1, 1] },
  ];
  for (const invalid of invalidSets) {
    assert.throws(() => encodeKafkaLeaderChangeControlRecord(invalid), /invalid voter set/u);
  }
});
