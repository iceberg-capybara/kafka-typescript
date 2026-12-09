import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeAddRaftVoterRequest,
  decodeAddRaftVoterResponse,
  decodeRemoveRaftVoterRequest,
  decodeRemoveRaftVoterResponse,
  decodeUpdateRaftVoterRequest,
  decodeUpdateRaftVoterResponse,
  encodeAddRaftVoterRequest,
  encodeAddRaftVoterResponse,
  encodeRemoveRaftVoterRequest,
  encodeRemoveRaftVoterResponse,
  encodeUpdateRaftVoterRequest,
  encodeUpdateRaftVoterResponse,
} from '../../dist/protocol/raft-voters.js';
import { encodeKafkaUuid } from '../../dist/protocol/uuid.js';

const voterDirectoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const listeners = [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }];

test('AddRaftVoter, RemoveRaftVoter, and UpdateRaftVoter round trip their schemas', () => {
  const addBase = {
    clusterId: 'cluster-a', timeoutMs: 5000, voterId: 2, voterDirectoryId, listeners,
  };
  assert.deepEqual(decodeAddRaftVoterRequest(0, encodeAddRaftVoterRequest(0, addBase)), addBase);
  assert.deepEqual(decodeAddRaftVoterRequest(1, encodeAddRaftVoterRequest(1, addBase)), {
    ...addBase, ackWhenCommitted: true,
  });
  assert.deepEqual(decodeAddRaftVoterRequest(1, encodeAddRaftVoterRequest(1, {
    ...addBase, ackWhenCommitted: false,
  })), { ...addBase, ackWhenCommitted: false });

  const remove = { clusterId: null, voterId: 2, voterDirectoryId };
  assert.deepEqual(decodeRemoveRaftVoterRequest(encodeRemoveRaftVoterRequest(remove)), remove);

  const update = {
    clusterId: 'cluster-a', currentLeaderEpoch: -1, voterId: 3, voterDirectoryId, listeners,
    minSupportedKRaftVersion: 1, maxSupportedKRaftVersion: 2,
  };
  assert.deepEqual(decodeUpdateRaftVoterRequest(0, encodeUpdateRaftVoterRequest(0, update)), update);

  const addResponse = { throttleTimeMs: 3, errorCode: 47, errorMessage: 'retry' };
  assert.deepEqual(decodeAddRaftVoterResponse(0, encodeAddRaftVoterResponse(0, addResponse)), addResponse);
  assert.deepEqual(decodeAddRaftVoterResponse(1, encodeAddRaftVoterResponse(1, {
    errorCode: 0,
  })), { throttleTimeMs: 0, errorCode: 0, errorMessage: null });
  const removeResponse = { errorCode: 0, errorMessage: null };
  assert.deepEqual(decodeRemoveRaftVoterResponse(encodeRemoveRaftVoterResponse(removeResponse)), {
    throttleTimeMs: 0, ...removeResponse,
  });

  const updateResponse = {
    throttleTimeMs: 4, errorCode: 0,
    currentLeader: { leaderId: 3, leaderEpoch: 6, host: 'controller.local', port: 9093 },
  };
  assert.deepEqual(decodeUpdateRaftVoterResponse(0, encodeUpdateRaftVoterResponse(0, updateResponse)), updateResponse);
});

test('Raft voter codecs reject unsupported versions and invalid voter data', () => {
  const add = { clusterId: null, timeoutMs: 0, voterId: 1, voterDirectoryId, listeners };
  const update = {
    clusterId: null, currentLeaderEpoch: 0, voterId: 1, voterDirectoryId, listeners,
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  };
  assert.throws(() => encodeAddRaftVoterRequest(-1, add), /version -1 is not supported/u);
  assert.throws(() => decodeAddRaftVoterRequest(2, new Uint8Array()), /version 2 is not supported/u);
  assert.throws(() => encodeUpdateRaftVoterRequest(1, update), /version 1 is not supported/u);
  assert.throws(() => decodeUpdateRaftVoterRequest(-1, new Uint8Array()), /version -1 is not supported/u);
  assert.throws(() => encodeAddRaftVoterResponse(2, { errorCode: 0 }), /version 2 is not supported/u);
  assert.throws(() => decodeAddRaftVoterResponse(-1, new Uint8Array()), /version -1 is not supported/u);
  assert.throws(() => encodeUpdateRaftVoterResponse(1, {
    errorCode: 0, currentLeader: { leaderId: 1, leaderEpoch: 1, host: 'host', port: 9093 },
  }), /version 1 is not supported/u);
  assert.throws(() => decodeUpdateRaftVoterResponse(2, new Uint8Array()), /version 2 is not supported/u);

  for (const voterId of [-1, 0x8000_0000, Number.MAX_SAFE_INTEGER]) {
    assert.throws(() => encodeAddRaftVoterRequest(0, { ...add, voterId }), /voter ID/u);
    assert.throws(() => encodeRemoveRaftVoterRequest({ clusterId: null, voterId, voterDirectoryId }), /voter ID/u);
  }
  assert.throws(() => encodeAddRaftVoterRequest(0, { ...add, voterDirectoryId: 'bad' }), /16-byte base64url UUID/u);
  assert.throws(() => encodeRemoveRaftVoterRequest({ ...add, voterDirectoryId: 'bad' }), /16-byte base64url UUID/u);
  assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, voterDirectoryId: 'bad' }), /16-byte base64url UUID/u);

  for (const invalidListeners of [
    [],
    [{ name: '', host: 'host', port: 1 }],
    [{ name: 'A', host: '', port: 1 }],
    [{ name: 'A', host: 'host', port: 0 }],
    [{ name: 'A', host: 'host', port: 0x1_0000 }],
    [{ name: 'A', host: 'host', port: 1 }, { name: 'A', host: 'other', port: 2 }],
  ]) {
    assert.throws(() => encodeAddRaftVoterRequest(0, { ...add, listeners: invalidListeners }), /listener/u);
    assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, listeners: invalidListeners }), /listener/u);
  }
  assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, currentLeaderEpoch: -2 }), /leader epoch/u);
  assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, currentLeaderEpoch: 0x8000_0000 }), /leader epoch/u);
  assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, minSupportedKRaftVersion: -1 }), /version range/u);
  assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, minSupportedKRaftVersion: 2, maxSupportedKRaftVersion: 1 }), /version range/u);
  assert.throws(() => encodeUpdateRaftVoterRequest(0, { ...update, maxSupportedKRaftVersion: 0x8000 }), /version range/u);

  const invalidRemove = new KafkaEncoder().writeCompactNullableString(null).writeInt32(-1)
    .writeRawBytes(encodeKafkaUuid(voterDirectoryId)).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeRemoveRaftVoterRequest(invalidRemove), /voter ID/u);
  const invalidAdd = new KafkaEncoder().writeCompactNullableString(null).writeInt32(0).writeInt32(-1)
    .writeRawBytes(encodeKafkaUuid(voterDirectoryId))
    .writeCompactArray(listeners, (listener, output) => output.writeCompactString(listener.name)
      .writeCompactString(listener.host).writeUInt16(listener.port).writeTaggedFields())
    .writeTaggedFields().toUint8Array();
  assert.throws(() => decodeAddRaftVoterRequest(0, invalidAdd), /voter ID/u);
  assert.throws(() => decodeUpdateRaftVoterResponse(0, new KafkaEncoder()
    .writeInt32(0).writeInt16(0).writeTaggedFields().toUint8Array()), /missing the current leader/u);
});
