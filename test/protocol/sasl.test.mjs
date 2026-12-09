import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeSaslAuthenticateRequestV0,
  decodeSaslAuthenticateResponseV0,
  decodeSaslHandshakeRequest,
  decodeSaslHandshakeResponse,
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

test('SASL handshake codecs reject unsupported versions and invalid successful mechanism lists', () => {
  assert.throws(() => decodeSaslHandshakeRequest(2, new Uint8Array()), /not supported/);
  assert.throws(() => encodeSaslHandshakeResponse(-1, { errorCode: 0, mechanisms: ['PLAIN'] }), /not supported/);
  assert.throws(() => decodeSaslHandshakeResponse(Uint8Array.of(0, 0, 0, 0, 0, 0)), /invalid mechanism list/);
  assert.deepEqual(decodeSaslHandshakeResponse(Uint8Array.of(0, 1, 0, 0, 0, 0)), { errorCode: 1, mechanisms: [] });
});
