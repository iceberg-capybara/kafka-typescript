import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeGetTelemetrySubscriptionsRequest, decodeGetTelemetrySubscriptionsResponse,
  decodePushTelemetryRequest, decodePushTelemetryResponse,
  encodeGetTelemetrySubscriptionsRequest, encodeGetTelemetrySubscriptionsResponse,
  encodePushTelemetryRequest, encodePushTelemetryResponse,
} from '../../dist/protocol/telemetry.js';

const clientInstanceId = 'AAAAAAAAAAAAAAAAAAAAAA';

test('telemetry subscription and push codecs round trip v0 payloads', () => {
  const request = { clientInstanceId };
  assert.deepEqual(decodeGetTelemetrySubscriptionsRequest(0, encodeGetTelemetrySubscriptionsRequest(0, request)), request);
  const response = {
    throttleTimeMs: 1, errorCode: 0, clientInstanceId, subscriptionId: 4,
    acceptedCompressionTypes: [0, 1], pushIntervalMs: 1000, telemetryMaxBytes: 100_000,
    deltaTemporality: true, requestedMetrics: ['kafka.server.request.count', 'kafka.network.bytes'],
  };
  assert.deepEqual(decodeGetTelemetrySubscriptionsResponse(0, encodeGetTelemetrySubscriptionsResponse(0, response)), response);
  const pushRequest = {
    clientInstanceId, subscriptionId: 4, terminating: false, compressionType: 1, metrics: Uint8Array.of(1, 2, 3),
  };
  assert.deepEqual(decodePushTelemetryRequest(0, encodePushTelemetryRequest(0, pushRequest)), pushRequest);
  const pushResponse = { throttleTimeMs: 2, errorCode: 0 };
  assert.deepEqual(decodePushTelemetryResponse(0, encodePushTelemetryResponse(0, pushResponse)), pushResponse);
});

test('telemetry codecs validate versions, UUIDs, integer ranges, and throttles', () => {
  assert.throws(() => encodeGetTelemetrySubscriptionsRequest(1, { clientInstanceId }), /not supported/);
  assert.throws(() => encodeGetTelemetrySubscriptionsRequest(0, { clientInstanceId: 'bad' }), /UUID/);
  assert.throws(() => encodeGetTelemetrySubscriptionsResponse(0, {
    throttleTimeMs: 0, errorCode: 0, clientInstanceId, subscriptionId: 0,
    acceptedCompressionTypes: [128], pushIntervalMs: 0, telemetryMaxBytes: 0,
    deltaTemporality: false, requestedMetrics: [],
  }), /INT8/);
  const response = {
    throttleTimeMs: 0, errorCode: 0, clientInstanceId, subscriptionId: 0,
    acceptedCompressionTypes: [], pushIntervalMs: 0, telemetryMaxBytes: 0,
    deltaTemporality: false, requestedMetrics: [],
  };
  assert.throws(() => encodeGetTelemetrySubscriptionsResponse(0, { ...response, throttleTimeMs: -0x8000_0001 }), /INT32/);
  assert.throws(() => encodeGetTelemetrySubscriptionsResponse(0, { ...response, errorCode: 0x8000 }), /INT16/);
  assert.throws(() => encodeGetTelemetrySubscriptionsResponse(0, { ...response, subscriptionId: 0x8000_0000 }), /INT32/);
  assert.throws(() => encodeGetTelemetrySubscriptionsResponse(0, { ...response, pushIntervalMs: 0x8000_0000 }), /INT32/);
  assert.throws(() => encodeGetTelemetrySubscriptionsResponse(0, { ...response, telemetryMaxBytes: 0x8000_0000 }), /INT32/);
  assert.throws(() => encodePushTelemetryRequest(0, {
    clientInstanceId, subscriptionId: 0x8000_0000, terminating: false, compressionType: 0, metrics: new Uint8Array(),
  }), /INT32/);
  assert.throws(() => encodePushTelemetryRequest(0, {
    clientInstanceId, subscriptionId: 0, terminating: false, compressionType: 128, metrics: new Uint8Array(),
  }), /INT8/);
  assert.throws(() => encodePushTelemetryResponse(0, { throttleTimeMs: -0x8000_0001, errorCode: 0 }), /INT32/);
  assert.throws(() => encodePushTelemetryResponse(0, { throttleTimeMs: 0, errorCode: 0x8000 }), /INT16/);
  assert.throws(() => decodePushTelemetryResponse(0, encodePushTelemetryResponse(0, {
    throttleTimeMs: -1, errorCode: 0,
  })), /negative throttle/);
});

test('telemetry subscription response rejects negative interval and payload limits', () => {
  const response = {
    throttleTimeMs: 0, errorCode: 0, clientInstanceId, subscriptionId: 0,
    acceptedCompressionTypes: [], pushIntervalMs: 0, telemetryMaxBytes: 0,
    deltaTemporality: false, requestedMetrics: [],
  };
  const valid = encodeGetTelemetrySubscriptionsResponse(0, response);
  const invalidInterval = valid.slice();
  new DataView(invalidInterval.buffer).setInt32(27, -1, false);
  assert.throws(() => decodeGetTelemetrySubscriptionsResponse(0, invalidInterval), /invalid fields/);
  const invalidLimit = valid.slice();
  new DataView(invalidLimit.buffer).setInt32(31, -1, false);
  assert.throws(() => decodeGetTelemetrySubscriptionsResponse(0, invalidLimit), /invalid fields/);
});
