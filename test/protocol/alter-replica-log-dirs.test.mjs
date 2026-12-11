import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAlterReplicaLogDirsRequest,
  decodeAlterReplicaLogDirsResponse,
  encodeAlterReplicaLogDirsRequest,
  encodeAlterReplicaLogDirsResponse,
} from '../../dist/protocol/alter-replica-log-dirs.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';

test('AlterReplicaLogDirs request and response codecs round trip classic and flexible versions', () => {
  const request = { dirs: [{ path: '/data/kafka', topics: [{ name: 'orders', partitions: [0, 2] }] }] };
  const response = {
    throttleTimeMs: 2,
    results: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }, { partitionIndex: 2, errorCode: 3 }] }],
  };
  for (const version of [1, 2]) {
    assert.deepEqual(decodeAlterReplicaLogDirsRequest(version, encodeAlterReplicaLogDirsRequest(version, request)), request);
    assert.deepEqual(decodeAlterReplicaLogDirsResponse(version, encodeAlterReplicaLogDirsResponse(version, response)), response);
  }
  assert.throws(() => encodeAlterReplicaLogDirsRequest(0, request), /not supported/);
  assert.throws(() => decodeAlterReplicaLogDirsResponse(3, new Uint8Array()), /not supported/);
});

test('AlterReplicaLogDirs decoders reject null collections with schema-specific errors', () => {
  const makeRequest = (version, nullField) => {
    const flexible = version === 2;
    const writeString = (output, value) => flexible
      ? output.writeCompactString(value)
      : output.writeString(value);
    const writeArray = (output, values, writeValue) => flexible
      ? output.writeCompactNullableArray(values, writeValue)
      : output.writeNullableArray(values, writeValue);
    const writeTopic = (_topic, output) => {
      writeString(output, 'orders');
      writeArray(output, nullField === 'partitions' ? null : [], () => {});
      if (flexible) {output.writeTaggedFields();}
    };
    const writeDirectory = (_directory, output) => {
      writeString(output, '/data');
      writeArray(output, nullField === 'topics' ? null : [{}], writeTopic);
      if (flexible) {output.writeTaggedFields();}
    };
    const encoder = new KafkaEncoder();
    writeArray(encoder, nullField === 'directories' ? null : [{}], writeDirectory);
    if (flexible) {encoder.writeTaggedFields();}
    return encoder.toUint8Array();
  };
  const makeResponse = (version, nullField) => {
    const flexible = version === 2;
    const writeString = (output, value) => flexible
      ? output.writeCompactString(value)
      : output.writeString(value);
    const writeArray = (output, values, writeValue) => flexible
      ? output.writeCompactNullableArray(values, writeValue)
      : output.writeNullableArray(values, writeValue);
    const encoder = new KafkaEncoder().writeInt32(0);
    writeArray(encoder, nullField === 'results' ? null : [{}], (_topic, output) => {
      writeString(output, 'orders');
      writeArray(output, nullField === 'partitions' ? null : [], () => {});
      if (flexible) {output.writeTaggedFields();}
    });
    if (flexible) {encoder.writeTaggedFields();}
    return encoder.toUint8Array();
  };

  for (const version of [1, 2]) {
    for (const [field, message] of [
      ['directories', /null directory list/u],
      ['topics', /null topic list/u],
      ['partitions', /null partition list/u],
    ]) {
      assert.throws(() => decodeAlterReplicaLogDirsRequest(version, makeRequest(version, field)), message);
    }
    for (const [field, message] of [
      ['results', /null result list/u],
      ['partitions', /null partition list/u],
    ]) {
      assert.throws(() => decodeAlterReplicaLogDirsResponse(version, makeResponse(version, field)), message);
    }
  }
});
