import { isIP } from 'node:net';
import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import {
  encodeRequestFrame,
  requestHeaderVersionForApi,
  responseHeaderVersionForApi,
} from './frame.js';

export const envelopeApiKey = 58;

export interface KafkaEnvelopeRequest {
  readonly requestData: Uint8Array;
  readonly requestPrincipal: Uint8Array | null;
  readonly clientHostAddress: Uint8Array;
}

export interface KafkaEnvelopeResponse {
  readonly responseData: Uint8Array | null;
  readonly errorCode: number;
}

export interface KafkaEnvelopePrincipal {
  readonly principal: string;
  readonly tokenAuthenticated: boolean;
}

export function decodeEnvelopeRequest(body: Uint8Array): KafkaEnvelopeRequest {
  const decoder = new KafkaDecoder(body);
  const requestData = decoder.readCompactBytes();
  const requestPrincipal = decoder.readCompactNullableBytes();
  const clientHostAddress = decoder.readCompactBytes();
  decoder.readTaggedFields();
  decoder.expectEnd('Envelope request');
  return { requestData, requestPrincipal, clientHostAddress };
}

export function encodeEnvelopeRequest(request: KafkaEnvelopeRequest): Uint8Array {
  return new KafkaEncoder()
    .writeCompactBytes(request.requestData)
    .writeCompactNullableBytes(request.requestPrincipal)
    .writeCompactBytes(request.clientHostAddress)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeEnvelopeResponse(body: Uint8Array): KafkaEnvelopeResponse {
  const decoder = new KafkaDecoder(body);
  const responseData = decoder.readCompactNullableBytes();
  const errorCode = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.expectEnd('Envelope response');
  return { responseData, errorCode };
}

export function encodeEnvelopeResponse(response: KafkaEnvelopeResponse): Uint8Array {
  return new KafkaEncoder()
    .writeCompactNullableBytes(response.responseData)
    .writeInt16(response.errorCode)
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeEnvelopePrincipal(principal: string, tokenAuthenticated: boolean): Uint8Array {
  const separator = principal.indexOf(':');
  if (separator <= 0) {
    throw new KafkaProtocolError('Kafka principal must include a principal type and name');
  }
  return new KafkaEncoder()
    .writeInt16(0)
    .writeCompactString(principal.slice(0, separator))
    .writeCompactString(principal.slice(separator + 1))
    .writeBoolean(tokenAuthenticated)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeEnvelopePrincipal(bytes: Uint8Array): KafkaEnvelopePrincipal {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version !== 0) {
    throw new KafkaProtocolError(`Unsupported serialized Kafka principal version: ${version}`);
  }
  const type = decoder.readCompactString();
  const name = decoder.readCompactString();
  if (type.length === 0) {
    throw new KafkaProtocolError('Kafka principal type must not be empty');
  }
  const tokenAuthenticatedByte = decoder.readUInt8();
  if (tokenAuthenticatedByte !== 0 && tokenAuthenticatedByte !== 1) {
    throw new KafkaProtocolError('Kafka principal token authentication flag must be 0 or 1');
  }
  decoder.readTaggedFields();
  decoder.expectEnd('Serialized Kafka principal');
  return { principal: `${type}:${name}`, tokenAuthenticated: tokenAuthenticatedByte === 1 };
}

export function encodeEnvelopeClientHostAddress(host: string): Uint8Array {
  const family = isIP(host.split('%')[0] ?? '');
  if (family === 4) {
    return encodeIpv4(host);
  }
  if (family === 6) {
    return encodeIpv6(host);
  }
  throw new KafkaProtocolError(`Invalid Kafka client IP address: ${host}`);
}

export function decodeEnvelopeClientHostAddress(bytes: Uint8Array): string {
  if (bytes.byteLength === 4) {
    return [...bytes].join('.');
  }
  if (bytes.byteLength !== 16) {
    throw new KafkaProtocolError('Kafka client IP address must contain 4 or 16 bytes');
  }
  if (bytes.subarray(0, 10).every((value) => value === 0) &&
    bytes[10] === 0xff && bytes[11] === 0xff) {
    return [...bytes.subarray(12)].join('.');
  }
  const words = Array.from({ length: 8 }, (_, index) =>
    ((bytes[index * 2] ?? 0) << 8) | (bytes[index * 2 + 1] ?? 0));
  let bestStart = -1;
  let bestLength = 1;
  for (let start = 0; start < words.length;) {
    if (words[start] !== 0) {
      start += 1;
      continue;
    }
    let end = start + 1;
    while (end < words.length && words[end] === 0) {
      end += 1;
    }
    if (end - start > bestLength) {
      bestStart = start;
      bestLength = end - start;
    }
    start = end;
  }
  if (bestStart < 0) {
    return words.map((word) => word.toString(16)).join(':');
  }
  const left = words.slice(0, bestStart).map((word) => word.toString(16)).join(':');
  const right = words.slice(bestStart + bestLength).map((word) => word.toString(16)).join(':');
  return `${left}::${right}`;
}

export function encodeEnvelopeEmbeddedRequest(
  apiKey: number,
  apiVersion: number,
  correlationId: number,
  clientId: string | null,
  body: Uint8Array,
): Uint8Array {
  const frame = encodeRequestFrame({
    apiKey,
    apiVersion,
    correlationId,
    clientId,
    headerVersion: requestHeaderVersionForApi(apiKey, apiVersion),
  }, body);
  return frame.subarray(4);
}

export function encodeEnvelopeEmbeddedResponse(
  apiKey: number,
  apiVersion: number,
  correlationId: number,
  body: Uint8Array,
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt32(correlationId);
  if (responseHeaderVersionForApi(apiKey, apiVersion) === 1) {
    encoder.writeTaggedFields();
  }
  return encoder.writeRawBytes(body).toUint8Array();
}

export function decodeEnvelopeEmbeddedResponse(
  apiKey: number,
  apiVersion: number,
  expectedCorrelationId: number,
  bytes: Uint8Array,
): Uint8Array {
  const decoder = new KafkaDecoder(bytes);
  const correlationId = decoder.readInt32();
  if (correlationId !== expectedCorrelationId) {
    throw new KafkaProtocolError(
      `Kafka forwarded response correlation ID ${correlationId} does not match request ${expectedCorrelationId}`,
    );
  }
  if (responseHeaderVersionForApi(apiKey, apiVersion) === 1) {
    decoder.readTaggedFields();
  }
  return decoder.readRawBytes(decoder.remaining);
}

function encodeIpv4(host: string): Uint8Array {
  const octets = host.split('.').map(Number);
  if (octets.length !== 4 || octets.some((value) => !Number.isInteger(value) || value < 0 || value > 255)) {
    throw new KafkaProtocolError(`Invalid Kafka client IPv4 address: ${host}`);
  }
  return Uint8Array.from(octets);
}

function encodeIpv6(host: string): Uint8Array {
  let address = (host.split('%')[0] ?? '').toLowerCase();
  if (address.includes('.')) {
    const lastColon = address.lastIndexOf(':');
    if (lastColon < 0) {
      throw new KafkaProtocolError(`Invalid Kafka client IPv6 address: ${host}`);
    }
    const ipv4Bytes = encodeIpv4(address.slice(lastColon + 1));
    const first = ((ipv4Bytes[0] ?? 0) << 8) | (ipv4Bytes[1] ?? 0);
    const second = ((ipv4Bytes[2] ?? 0) << 8) | (ipv4Bytes[3] ?? 0);
    address = `${address.slice(0, lastColon)}:${first.toString(16)}:${second.toString(16)}`;
  }
  const halves = address.split('::');
  if (halves.length > 2) {
    throw new KafkaProtocolError(`Invalid Kafka client IPv6 address: ${host}`);
  }
  const left = halves[0] ? halves[0].split(':') : [];
  const right = halves.length === 2 && halves[1] ? halves[1].split(':') : [];
  const missing = 8 - left.length - right.length;
  if ((halves.length === 1 && missing !== 0) || (halves.length === 2 && missing < 1)) {
    throw new KafkaProtocolError(`Invalid Kafka client IPv6 address: ${host}`);
  }
  const parts = [...left, ...Array.from({ length: missing }, () => '0'), ...right];
  if (parts.length !== 8 || parts.some((part) => !/^[0-9a-f]{1,4}$/u.test(part))) {
    throw new KafkaProtocolError(`Invalid Kafka client IPv6 address: ${host}`);
  }
  const bytes = new Uint8Array(16);
  for (let index = 0; index < parts.length; index += 1) {
    const value = Number.parseInt(parts[index] ?? '', 16);
    bytes[index * 2] = (value >> 8) & 0xff;
    bytes[index * 2 + 1] = value & 0xff;
  }
  return bytes;
}
