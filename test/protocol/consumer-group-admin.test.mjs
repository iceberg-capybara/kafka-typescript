import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeConsumerGroupDescribeRequest,
  decodeConsumerGroupDescribeResponse,
  encodeConsumerGroupDescribeRequest,
  encodeConsumerGroupDescribeResponse,
} from '../../dist/protocol/consumer-group-admin.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAQ';

test('ConsumerGroupDescribe request and response codecs round trip versions 0 and 1', () => {
  const request = { groupIds: ['group-a', 'group-b'], includeAuthorizedOperations: true };
  for (const version of [0, 1]) {
    assert.deepEqual(decodeConsumerGroupDescribeRequest(version, encodeConsumerGroupDescribeRequest(version, request)), request);
    const response = {
      throttleTimeMs: 3,
      groups: [{
        errorCode: 0, errorMessage: null, groupId: 'group-a', groupState: 'Stable', groupEpoch: 4,
        assignmentEpoch: 5, assignorName: 'range', members: [{
          memberId: 'member-a', instanceId: 'instance-a', rackId: 'rack-a', memberEpoch: 4,
          clientId: 'client-a', clientHost: '127.0.0.1', subscribedTopicNames: ['orders'],
          subscribedTopicRegex: null,
          assignment: { topicPartitions: [{ topicId, topicName: 'orders', partitions: [0, 1] }] },
          targetAssignment: { topicPartitions: [] }, ...(version >= 1 ? { memberType: 1 } : {}),
        }],
        authorizedOperations: 3,
      }],
    };
    assert.deepEqual(decodeConsumerGroupDescribeResponse(version, encodeConsumerGroupDescribeResponse(version, response)), response);
  }
});

test('ConsumerGroupDescribe codecs reject unsupported versions and malformed topic IDs', () => {
  assert.throws(() => encodeConsumerGroupDescribeRequest(2, { groupIds: [] }), /not supported/);
  assert.throws(() => encodeConsumerGroupDescribeResponse(0, {
    throttleTimeMs: 0,
    groups: [{
      errorCode: 0, groupId: 'g', groupState: 'Stable', groupEpoch: 0, assignmentEpoch: 0,
      assignorName: 'range', members: [{
        memberId: 'm', memberEpoch: 0, clientId: 'c', clientHost: 'h', subscribedTopicNames: [], subscribedTopicRegex: null,
        assignment: { topicPartitions: [{ topicId: 'bad', topicName: 'orders', partitions: [] }] },
        targetAssignment: { topicPartitions: [] },
      }], authorizedOperations: 0,
    }],
  }), /base64url UUID/);
});

test('ConsumerGroupDescribe codecs cover omitted defaults and reject negative throttle times', () => {
  const request = encodeConsumerGroupDescribeRequest(0, { groupIds: [] });
  assert.deepEqual(decodeConsumerGroupDescribeRequest(0, request), {
    groupIds: [],
    includeAuthorizedOperations: false,
  });

  const emptyResponse = { throttleTimeMs: 0, groups: [] };
  assert.deepEqual(decodeConsumerGroupDescribeResponse(0, encodeConsumerGroupDescribeResponse(0, emptyResponse)),
    emptyResponse);

  const negativeThrottle = new KafkaEncoder()
    .writeInt32(-1)
    .writeCompactArray([], () => {})
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeConsumerGroupDescribeResponse(0, negativeThrottle), /invalid throttle/u);
});

test('ConsumerGroupDescribe decoders reject null collections with schema-specific errors', () => {
  const nullGroupIds = new KafkaEncoder()
    .writeCompactNullableArray(null, () => {})
    .writeBoolean(false)
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeConsumerGroupDescribeRequest(0, nullGroupIds), /null group list/u);

  const makeResponse = (nullField) => {
    const encoder = new KafkaEncoder().writeInt32(0);
    encoder.writeCompactNullableArray(nullField === 'groups' ? null : [{}], (_group, group) => {
      group.writeInt16(0)
        .writeCompactNullableString(null)
        .writeCompactString('group-a')
        .writeCompactString('Stable')
        .writeInt32(0)
        .writeInt32(0)
        .writeCompactString('range');
      group.writeCompactNullableArray(nullField === 'members' ? null : [{}], (_member, member) => {
        member.writeCompactString('member-a')
          .writeCompactNullableString(null)
          .writeCompactNullableString(null)
          .writeInt32(0)
          .writeCompactString('client-a')
          .writeCompactString('127.0.0.1')
          .writeCompactNullableArray(nullField === 'subscriptions' ? null : [], () => {})
          .writeCompactNullableString(null);
        const writeAssignment = (output, includeNullList) => {
          if (nullField === 'assignment-topics' && includeNullList) {
            output.writeCompactNullableArray(null, () => {}).writeTaggedFields();
            return;
          }
          const topicPartitions = nullField === 'partitions' && includeNullList ? [{}] : [];
          output.writeCompactNullableArray(topicPartitions, (_topicPartition, topic) => {
            topic.writeRawBytes(Buffer.from(topicId, 'base64url'))
              .writeCompactString('orders')
              .writeCompactNullableArray(nullField === 'partitions' ? null : [], () => {})
              .writeTaggedFields();
          }).writeTaggedFields();
        };
        writeAssignment(member, true);
        writeAssignment(member, false);
        member.writeTaggedFields();
      });
      group.writeInt32(0).writeTaggedFields();
    }).writeTaggedFields();
    return encoder.toUint8Array();
  };

  const cases = [
    ['groups', /invalid throttle or group list/u],
    ['members', /null member list/u],
    ['subscriptions', /null subscription list/u],
    ['assignment-topics', /null topic list/u],
    ['partitions', /null partition list/u],
  ];
  for (const [field, message] of cases) {
    assert.throws(() => decodeConsumerGroupDescribeResponse(0, makeResponse(field)), message);
  }
});

