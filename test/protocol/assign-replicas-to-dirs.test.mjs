import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAssignReplicasToDirsRequest,
  decodeAssignReplicasToDirsResponse,
  encodeAssignReplicasToDirsRequest,
  encodeAssignReplicasToDirsResponse,
} from '../../dist/protocol/assign-replicas-to-dirs.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import { KafkaProtocolError } from '../../dist/errors.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const topicId = 'AgICAgICAgICAgICAgICAg';

test('AssignReplicasToDirs request preserves directory, topic, and partition assignments', () => {
  const request = {
    brokerId: 7,
    brokerEpoch: 12n,
    directories: [{ id: directoryId, topics: [{ topicId, partitions: [{ partitionIndex: 0 }, { partitionIndex: 3 }] }] }],
  };
  assert.deepEqual(decodeAssignReplicasToDirsRequest(0, encodeAssignReplicasToDirsRequest(0, request)), request);
});

test('AssignReplicasToDirs response preserves top-level and partition errors', () => {
  const response = {
    throttleTimeMs: 9,
    errorCode: 0,
    directories: [{
      id: directoryId,
      topics: [{
        topicId,
        partitions: [{ partitionIndex: 0, errorCode: 0 }, { partitionIndex: 3, errorCode: 100 }],
      }],
    }],
  };
  assert.deepEqual(decodeAssignReplicasToDirsResponse(0, encodeAssignReplicasToDirsResponse(0, response)), response);
});

test('AssignReplicasToDirs rejects unsupported versions, malformed UUIDs, and negative partitions', () => {
  assert.throws(() => encodeAssignReplicasToDirsRequest(1, { brokerId: 1, brokerEpoch: 1n, directories: [] }),
    KafkaProtocolError);
  assert.throws(() => encodeAssignReplicasToDirsRequest(0, {
    brokerId: 1,
    brokerEpoch: 1n,
    directories: [{ id: 'bad', topics: [] }],
  }), KafkaProtocolError);
  const malformed = new KafkaEncoder()
    .writeInt32(1)
    .writeInt64(1n)
    .writeCompactArray([{ id: directoryId }], (directory, output) => {
      output.writeRawBytes(Buffer.from(directory.id, 'base64url'))
        .writeCompactArray([{ topicId }], (topic, topicOutput) => {
          topicOutput.writeRawBytes(Buffer.from(topic.topicId, 'base64url'))
            .writeCompactArray([-1], (partition, partitionOutput) => {
              partitionOutput.writeInt32(partition).writeTaggedFields();
            })
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeAssignReplicasToDirsRequest(0, malformed), KafkaProtocolError);
});
