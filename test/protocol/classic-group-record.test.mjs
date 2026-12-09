import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeKafkaClassicGroupMetadataKey,
  decodeKafkaClassicGroupMetadataValue,
  encodeKafkaClassicGroupMetadataKey,
  encodeKafkaClassicGroupMetadataValue,
} from '../../dist/protocol/classic-group-record.js';

test('classic group metadata keys and values round trip Kafka record versions 0 through 4', () => {
  const key = encodeKafkaClassicGroupMetadataKey('orders-reader');
  assert.deepEqual(decodeKafkaClassicGroupMetadataKey(2, key.subarray(2)), { groupId: 'orders-reader' });
  assert.equal(decodeKafkaClassicGroupMetadataKey(3, key.subarray(2)), null);

  for (const version of [0, 1, 2, 3, 4]) {
    const groupInstanceId = version >= 3 ? 'orders-reader-a' : null;
    const currentStateTimestamp = version >= 2 ? 123n : -1n;
    const value = {
      protocolType: 'consumer',
      generationId: 7,
      protocolName: 'range',
      leaderId: 'member-a',
      currentStateTimestamp,
      members: [{
        memberId: 'member-a',
        groupInstanceId,
        clientId: 'orders-app',
        clientHost: '/127.0.0.1',
        rebalanceTimeoutMs: 5_000,
        sessionTimeoutMs: 3_000,
        subscription: Uint8Array.of(1, 2, 3),
        assignment: Uint8Array.of(4, 5, 6),
      }],
    };
    const decoded = decodeKafkaClassicGroupMetadataValue(encodeKafkaClassicGroupMetadataValue(value, version));
    assert.deepEqual(decoded, {
      ...value,
      members: [{
        ...value.members[0],
        rebalanceTimeoutMs: version === 0 ? value.members[0].sessionTimeoutMs : value.members[0].rebalanceTimeoutMs,
      }],
    });
  }
});

test('classic group metadata decoders reject malformed keys, versions, and leader state', () => {
  assert.throws(() => decodeKafkaClassicGroupMetadataKey(2, Uint8Array.of(0, 0)), /must have a group ID/u);
  assert.throws(() => decodeKafkaClassicGroupMetadataValue(Uint8Array.of(0)), /ended before a field/u);
  assert.throws(() => decodeKafkaClassicGroupMetadataValue(Uint8Array.of(0, 5)), /unsupported value version/u);
  assert.throws(() => encodeKafkaClassicGroupMetadataKey(''), /must have a group ID/u);
  assert.throws(() => encodeKafkaClassicGroupMetadataValue({
    protocolType: 'consumer',
    generationId: 1,
    protocolName: 'range',
    leaderId: 'missing-member',
    currentStateTimestamp: 1n,
    members: [{
      memberId: 'member-a',
      groupInstanceId: null,
      clientId: 'orders-app',
      clientHost: '/127.0.0.1',
      rebalanceTimeoutMs: 5_000,
      sessionTimeoutMs: 3_000,
      subscription: Uint8Array.of(1),
      assignment: Uint8Array.of(2),
    }],
  }), /missing its protocol or leader/u);
});
