import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const saslHandshakeApiKey = 17;
export const saslAuthenticateApiKey = 36;

export interface KafkaSaslHandshakeResponse {
  readonly errorCode: number;
  readonly mechanisms: readonly string[];
}

export interface KafkaSaslAuthenticateResponse {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly authBytes: Uint8Array;
  readonly sessionLifetimeMs?: bigint;
}

export function decodeSaslHandshakeRequest(apiVersion: number, body: Uint8Array): string {
  if (apiVersion < 0 || apiVersion > 1) {
    throw new KafkaProtocolError(`SaslHandshake API version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const mechanism = decoder.readString();
  decoder.expectEnd(`SaslHandshake v${apiVersion} request`);
  return mechanism;
}

export function encodeSaslHandshakeResponse(
  apiVersion: number,
  response: KafkaSaslHandshakeResponse,
): Uint8Array {
  if (apiVersion < 0 || apiVersion > 1) {
    throw new KafkaProtocolError(`SaslHandshake API version ${apiVersion} is not supported`);
  }
  return new KafkaEncoder()
    .writeInt16(response.errorCode)
    .writeArray(response.mechanisms, (mechanism, output) => output.writeString(mechanism))
    .toUint8Array();
}

export function decodeSaslAuthenticateRequestV0(body: Uint8Array): Uint8Array {
  const decoder = new KafkaDecoder(body);
  const authBytes = decoder.readBytes();
  decoder.expectEnd('SaslAuthenticate v0 request');
  return authBytes;
}

export function decodeSaslAuthenticateRequest(apiVersion: number, body: Uint8Array): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`SaslAuthenticate API version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const authBytes = apiVersion >= 2 ? decoder.readCompactBytes() : decoder.readBytes();
  if (apiVersion >= 2) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`SaslAuthenticate v${apiVersion} request`);
  return authBytes;
}

export function encodeSaslAuthenticateResponseV0(response: KafkaSaslAuthenticateResponse): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(response.errorCode)
    .writeNullableString(response.errorMessage)
    .writeBytes(response.authBytes)
    .toUint8Array();
}

export function encodeSaslAuthenticateResponse(
  apiVersion: number,
  response: KafkaSaslAuthenticateResponse,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`SaslAuthenticate API version ${apiVersion} is not supported`);
  }
  if (apiVersion === 0) {
    return encodeSaslAuthenticateResponseV0(response);
  }
  const sessionLifetimeMs = response.sessionLifetimeMs ?? 0n;
  if (apiVersion === 1) {
    return new KafkaEncoder()
      .writeInt16(response.errorCode)
      .writeNullableString(response.errorMessage)
      .writeBytes(response.authBytes)
      .writeInt64(sessionLifetimeMs)
      .toUint8Array();
  }
  return new KafkaEncoder()
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactBytes(response.authBytes)
    .writeInt64(sessionLifetimeMs)
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeSaslHandshakeRequest(mechanism: string): Uint8Array {
  return new KafkaEncoder().writeString(mechanism).toUint8Array();
}

export function decodeSaslHandshakeResponse(body: Uint8Array): KafkaSaslHandshakeResponse {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const mechanisms = decoder.readArray((input) => input.readString());
  decoder.expectEnd('SaslHandshake v1 response');
  if (errorCode === 0 && (mechanisms.length === 0 ||
    mechanisms.some((mechanism) => mechanism.length === 0))) {
    throw new KafkaProtocolError('SaslHandshake response has an invalid mechanism list');
  }
  return { errorCode, mechanisms };
}

export function encodeSaslAuthenticateRequestV0(authBytes: Uint8Array): Uint8Array {
  return new KafkaEncoder().writeBytes(authBytes).toUint8Array();
}

export function decodeSaslAuthenticateResponseV0(body: Uint8Array): KafkaSaslAuthenticateResponse {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readNullableString();
  const authBytes = decoder.readBytes();
  decoder.expectEnd('SaslAuthenticate v0 response');
  return { errorCode, errorMessage, authBytes };
}

export function decodeSaslAuthenticateResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaSaslAuthenticateResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`SaslAuthenticate API version ${apiVersion} is not supported`);
  }
  if (apiVersion === 0) {
    return decodeSaslAuthenticateResponseV0(body);
  }
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const errorMessage = apiVersion >= 2
    ? decoder.readCompactNullableString()
    : decoder.readNullableString();
  const authBytes = apiVersion >= 2 ? decoder.readCompactBytes() : decoder.readBytes();
  const sessionLifetimeMs = decoder.readInt64();
  if (sessionLifetimeMs < 0n) {
    throw new KafkaProtocolError('SaslAuthenticate response has a negative session lifetime');
  }
  if (apiVersion >= 2) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`SaslAuthenticate v${apiVersion} response`);
  return { errorCode, errorMessage, authBytes, sessionLifetimeMs };
}

export function encodeSaslAuthenticateRequest(apiVersion: number, authBytes: Uint8Array): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`SaslAuthenticate API version ${apiVersion} is not supported`);
  }
  if (apiVersion < 2) {
    return encodeSaslAuthenticateRequestV0(authBytes);
  }
  return new KafkaEncoder().writeCompactBytes(authBytes).writeTaggedFields().toUint8Array();
}
