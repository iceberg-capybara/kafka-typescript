import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeListConfigResourcesRequest,
  decodeListConfigResourcesResponse,
  encodeListConfigResourcesRequest,
  encodeListConfigResourcesResponse,
  kafkaConfigResourceTypes,
} from '../../dist/protocol/config-resources.js';

test('ListConfigResources v0 and v1 requests and responses round trip', () => {
  assert.deepEqual(decodeListConfigResourcesRequest(0, encodeListConfigResourcesRequest(0)), {
    resourceTypes: [kafkaConfigResourceTypes.clientMetrics],
  });
  const request = { resourceTypes: [kafkaConfigResourceTypes.topic, kafkaConfigResourceTypes.group] };
  assert.deepEqual(decodeListConfigResourcesRequest(1, encodeListConfigResourcesRequest(1, request)), request);
  const response0 = {
    throttleTimeMs: 1, errorCode: 0,
    resources: [{ resourceName: 'client-a', resourceType: kafkaConfigResourceTypes.clientMetrics }],
  };
  assert.deepEqual(decodeListConfigResourcesResponse(0, encodeListConfigResourcesResponse(0, response0)), response0);
  const response1 = {
    throttleTimeMs: 2, errorCode: 0,
    resources: [{ resourceName: 'orders', resourceType: kafkaConfigResourceTypes.topic }],
  };
  assert.deepEqual(decodeListConfigResourcesResponse(1, encodeListConfigResourcesResponse(1, response1)), response1);
});

test('ListConfigResources rejects unsupported types and invalid response fields', () => {
  assert.throws(() => encodeListConfigResourcesRequest(0, { resourceTypes: [kafkaConfigResourceTypes.topic] }), /only client-metrics/);
  assert.throws(() => encodeListConfigResourcesRequest(1, { resourceTypes: [1000] }), /invalid resource type/);
  assert.throws(() => encodeListConfigResourcesResponse(0, {
    throttleTimeMs: -1, errorCode: 0, resources: [],
  }), /invalid fields/);
  assert.throws(() => encodeListConfigResourcesResponse(0, {
    throttleTimeMs: 0, errorCode: 0, resources: [{ resourceName: 'orders', resourceType: kafkaConfigResourceTypes.topic }],
  }), /responses support only client-metrics/);
  assert.throws(() => encodeListConfigResourcesRequest(2), /not supported/);
  const negativeThrottle = new KafkaEncoder().writeInt32(-1).writeInt16(0)
    .writeCompactArray([], () => {}).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeListConfigResourcesResponse(1, negativeThrottle), /invalid throttle time/);
});
