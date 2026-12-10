import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeSaslAuthenticateRequest,
  decodeSaslAuthenticateRequestV0,
  decodeSaslAuthenticateResponse,
  decodeSaslAuthenticateResponseV0,
  encodeSaslAuthenticateRequest,
  decodeSaslHandshakeRequest,
  decodeSaslHandshakeResponse,
  encodeSaslAuthenticateResponse,
  encodeSaslAuthenticateRequestV0,
  encodeSaslAuthenticateResponseV0,
  encodeSaslHandshakeRequest,
  encodeSaslHandshakeResponse,
} from '../../dist/protocol/sasl.js';

test('SASL handshake and authenticate codecs round trip requests and responses', () => {
  const handshakeRequest = encodeSaslHandshakeRequest('SCRAM-SHA-256');
  assert.equal(decodeSaslHandshakeRequest(0, handshakeRequest), 'SCRAM-SHA-256');
  const handshakeResponse = { errorCode: 0, mechanisms: ['PLAIN', 'SCRAM-SHA-256'] };
  assert.deepEqual(decodeSaslHandshakeResponse(encodeSaslHandshakeResponse(1, handshakeResponse)), handshakeResponse);

  const authRequest = Uint8Array.of(1, 2, 3, 4);
  assert.deepEqual(decodeSaslAuthenticateRequestV0(encodeSaslAuthenticateRequestV0(authRequest)), authRequest);
  const authResponse = { errorCode: 0, errorMessage: null, authBytes: Uint8Array.of(5, 6) };
  assert.deepEqual(decodeSaslAuthenticateResponseV0(encodeSaslAuthenticateResponseV0(authResponse)), authResponse);
});

test('SaslAuthenticate v1 and v2 match the Kafka wire layouts', () => {
  const request = Uint8Array.of(1, 2);
  assert.deepEqual(encodeSaslAuthenticateRequest(1, request),
    Uint8Array.of(0, 0, 0, 2, 1, 2));
  assert.deepEqual(encodeSaslAuthenticateRequest(2, request), Uint8Array.of(3, 1, 2, 0));
  assert.deepEqual(decodeSaslAuthenticateRequest(1, Uint8Array.of(0, 0, 0, 2, 1, 2)), request);
  assert.deepEqual(decodeSaslAuthenticateRequest(2, Uint8Array.of(3, 1, 2, 0)), request);

  const response = {
    errorCode: 0,
    errorMessage: null,
    authBytes: request,
    sessionLifetimeMs: 100n,
  };
  assert.deepEqual(encodeSaslAuthenticateResponse(1, response), Uint8Array.of(
    0, 0, 0xff, 0xff, 0, 0, 0, 2, 1, 2,
    0, 0, 0, 0, 0, 0, 0, 100,
  ));
  assert.deepEqual(encodeSaslAuthenticateResponse(2, response), Uint8Array.of(
    0, 0, 0, 3, 1, 2,
    0, 0, 0, 0, 0, 0, 0, 100, 0,
  ));
  for (const version of [1, 2]) {
    assert.deepEqual(decodeSaslAuthenticateResponse(version,
      encodeSaslAuthenticateResponse(version, response)), response);
  }
  assert.throws(() => decodeSaslAuthenticateResponse(1, Uint8Array.of(
    0, 0, 0xff, 0xff, 0, 0, 0, 0,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
  )), /negative session lifetime/u);
});

test('SASL handshake codecs reject unsupported versions and invalid successful mechanism lists', () => {
  assert.throws(() => decodeSaslHandshakeRequest(2, new Uint8Array()), /not supported/);
  assert.throws(() => encodeSaslHandshakeResponse(-1, { errorCode: 0, mechanisms: ['PLAIN'] }), /not supported/);
  assert.throws(() => decodeSaslHandshakeResponse(Uint8Array.of(0, 0, 0, 0, 0, 0)), /invalid mechanism list/);
  assert.deepEqual(decodeSaslHandshakeResponse(Uint8Array.of(0, 1, 0, 0, 0, 0)), { errorCode: 1, mechanisms: [] });
});
