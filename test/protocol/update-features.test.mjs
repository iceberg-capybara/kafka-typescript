import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeUpdateFeaturesRequest, decodeUpdateFeaturesResponse,
  encodeUpdateFeaturesRequest, encodeUpdateFeaturesResponse,
} from '../../dist/protocol/update-features.js';

test('UpdateFeatures codecs round trip versions 0 through 2', () => {
  for (const version of [0, 1, 2]) {
    const featureUpdates = version === 0
      ? [{ feature: 'metadata.version', maxVersionLevel: 3, allowDowngrade: true }]
      : [{ feature: 'metadata.version', maxVersionLevel: 3, upgradeType: 2 }];
    const request = { timeoutMs: 5000, featureUpdates, validateOnly: true };
    const expectedRequest = { timeoutMs: 5000, featureUpdates, validateOnly: version >= 1 };
    assert.deepEqual(decodeUpdateFeaturesRequest(version, encodeUpdateFeaturesRequest(version, request)), expectedRequest);
    const response = {
      throttleTimeMs: 2, errorCode: 0, errorMessage: null,
      results: [{ feature: 'metadata.version', errorCode: 0, errorMessage: null }],
    };
    const expectedResponse = { ...response, results: version <= 1 ? response.results : [] };
    assert.deepEqual(decodeUpdateFeaturesResponse(version, encodeUpdateFeaturesResponse(version, response)), expectedResponse);
  }
});

test('UpdateFeatures validates feature update versions and fields', () => {
  assert.throws(() => encodeUpdateFeaturesRequest(3, { timeoutMs: 1, featureUpdates: [], validateOnly: false }), /not supported/);
  assert.throws(() => encodeUpdateFeaturesRequest(0, { timeoutMs: -1, featureUpdates: [], validateOnly: false }), /invalid timeout/);
  assert.throws(() => encodeUpdateFeaturesRequest(2, {
    timeoutMs: 1, featureUpdates: [{ feature: '', maxVersionLevel: 0 }], validateOnly: false,
  }), /invalid feature update/);
  assert.throws(() => encodeUpdateFeaturesRequest(2, {
    timeoutMs: 1, featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 0, upgradeType: 128 }], validateOnly: false,
  }), /invalid upgrade type/);
  assert.throws(() => encodeUpdateFeaturesRequest(2, {
    timeoutMs: 0x8000_0000, featureUpdates: [], validateOnly: false,
  }), /invalid timeout/);
  assert.throws(() => encodeUpdateFeaturesRequest(2, {
    timeoutMs: 1, featureUpdates: {}, validateOnly: false,
  }), /invalid timeout/);
  assert.throws(() => encodeUpdateFeaturesRequest(1, {
    timeoutMs: 1, featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 0x8000 }], validateOnly: false,
  }), /invalid feature update/);
  assert.throws(() => encodeUpdateFeaturesRequest(1, {
    timeoutMs: 1, featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 1.5 }], validateOnly: false,
  }), /invalid feature update/);
});

test('UpdateFeatures decoders reject negative timeouts and throttle times', () => {
  const request = new KafkaEncoder().writeInt32(-1).writeCompactArray([], () => {})
    .writeTaggedFields().toUint8Array();
  assert.throws(() => decodeUpdateFeaturesRequest(0, request), /invalid timeout/);
  const response = new KafkaEncoder().writeInt32(-1).writeInt16(0).writeCompactNullableString(null)
    .writeCompactArray([], () => {}).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeUpdateFeaturesResponse(0, response), /invalid throttle/);
});
