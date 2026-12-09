import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeControllerLifecycleResponse,
  decodeControllerRegistrationRequest,
  decodeUnregisterControllerRequest,
  encodeControllerLifecycleResponse,
  encodeControllerRegistrationRequest,
  encodeUnregisterControllerRequest,
} from '../../dist/protocol/controller-lifecycle.js';

const incarnationId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const registration = {
  controllerId: 2,
  incarnationId,
  zkMigrationReady: true,
  listeners: [{ name: 'CONTROLLER', host: 'localhost', port: 9093, securityProtocol: 0 }],
  features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
};

test('controller registration and lifecycle responses round trip', () => {
  assert.deepEqual(decodeControllerRegistrationRequest(0,
    encodeControllerRegistrationRequest(0, registration)), registration);
  const response = { throttleTimeMs: 4, errorCode: 0, errorMessage: 'registered' };
  assert.deepEqual(decodeControllerLifecycleResponse(encodeControllerLifecycleResponse(response)), response);

  const unregister = { controllerId: 2 };
  assert.deepEqual(decodeUnregisterControllerRequest(0, encodeUnregisterControllerRequest(0, unregister)), unregister);
});

test('controller lifecycle codecs reject invalid versions, identities, and capabilities', () => {
  assert.throws(() => encodeControllerRegistrationRequest(1, registration), /version 1 is not supported/u);
  assert.throws(() => decodeControllerRegistrationRequest(-1, new Uint8Array()), /version -1 is not supported/u);
  assert.throws(() => encodeUnregisterControllerRequest(1, { controllerId: 0 }), /version 1 is not supported/u);
  assert.throws(() => decodeUnregisterControllerRequest(1, new Uint8Array()), /version 1 is not supported/u);

  for (const controllerId of [-1, 0x8000_0000, Number.NaN]) {
    assert.throws(() => encodeControllerRegistrationRequest(0, { ...registration, controllerId }), /controller ID/u);
    assert.throws(() => encodeUnregisterControllerRequest(0, { controllerId }), /controller ID/u);
  }
  assert.throws(() => encodeControllerRegistrationRequest(0, { ...registration, incarnationId: 'bad' }), /UUID/u);
  for (const listeners of [
    [],
    [registration.listeners[0], { ...registration.listeners[0], host: 'other' }],
    [{ ...registration.listeners[0], name: '' }],
    [{ ...registration.listeners[0], host: '' }],
    [{ ...registration.listeners[0], port: 0 }],
    [{ ...registration.listeners[0], port: 0x1_0000 }],
    [{ ...registration.listeners[0], securityProtocol: -1 }],
    [{ ...registration.listeners[0], securityProtocol: 4 }],
  ]) {
    assert.throws(() => encodeControllerRegistrationRequest(0, { ...registration, listeners }), /capabilit/u);
  }
  for (const features of [
    [registration.features[0], { ...registration.features[0] }],
    [{ ...registration.features[0], name: '' }],
    [{ ...registration.features[0], minSupportedVersion: -1 }],
    [{ ...registration.features[0], minSupportedVersion: 0x8000 }],
    [{ ...registration.features[0], maxSupportedVersion: -1 }],
    [{ ...registration.features[0], maxSupportedVersion: 0x8000 }],
    [{ ...registration.features[0], minSupportedVersion: 2, maxSupportedVersion: 1 }],
  ]) {
    assert.throws(() => encodeControllerRegistrationRequest(0, { ...registration, features }), /capabilit/u);
  }

  assert.throws(() => encodeControllerLifecycleResponse({ throttleTimeMs: -1, errorCode: 0, errorMessage: null }), /invalid fields/u);
  assert.throws(() => encodeControllerLifecycleResponse({ throttleTimeMs: 0, errorCode: 0x8000, errorMessage: null }), /invalid fields/u);
  assert.throws(() => decodeControllerLifecycleResponse(new KafkaEncoder()
    .writeInt32(-1).writeInt16(0).writeCompactNullableString(null).writeTaggedFields().toUint8Array()), /invalid throttle/u);
  const invalidUnregister = new KafkaEncoder().writeInt32(-1).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeUnregisterControllerRequest(0, invalidUnregister), /controller ID/u);
});
