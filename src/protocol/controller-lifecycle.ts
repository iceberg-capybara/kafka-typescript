import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const controllerRegistrationApiKey = 70;
export const controllerRegistrationMinVersion = 0;
export const controllerRegistrationMaxVersion = 0;
export const unregisterControllerApiKey = 94;
export const unregisterControllerMinVersion = 0;
export const unregisterControllerMaxVersion = 0;

export interface KafkaControllerRegistrationEndpoint {
  readonly name: string;
  readonly host: string;
  readonly port: number;
  readonly securityProtocol: number;
}

export interface KafkaControllerFeature {
  readonly name: string;
  readonly minSupportedVersion: number;
  readonly maxSupportedVersion: number;
}

export interface KafkaControllerRegistrationRequest {
  readonly controllerId: number;
  readonly incarnationId: string;
  readonly zkMigrationReady: boolean;
  readonly listeners: readonly KafkaControllerRegistrationEndpoint[];
  readonly features: readonly KafkaControllerFeature[];
}

export interface KafkaUnregisterControllerRequest {
  readonly controllerId: number;
}

export interface KafkaControllerLifecycleResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

function validateVersion(version: number, name: string): void {
  if (version !== 0) {
    throw new KafkaProtocolError(`${name} API version ${version} is not supported`);
  }
}

function validateControllerId(controllerId: number, name: string): void {
  if (!Number.isSafeInteger(controllerId) || controllerId < 0 || controllerId > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} controller ID must be a non-negative INT32`);
  }
}

function validateRegistration(request: KafkaControllerRegistrationRequest): void {
  validateControllerId(request.controllerId, 'ControllerRegistration');
  encodeKafkaUuid(request.incarnationId, 'Kafka controller incarnation ID');
  if (request.listeners.length === 0 || new Set(request.listeners.map(({ name }) => name)).size !== request.listeners.length ||
    new Set(request.features.map(({ name }) => name)).size !== request.features.length) {
    throw new KafkaProtocolError('ControllerRegistration request contains an empty or repeated capability');
  }
  if (request.listeners.some(({ name, host, port, securityProtocol }) => name.length === 0 || host.length === 0 ||
    !Number.isSafeInteger(port) || port < 1 || port > 0xffff || !Number.isSafeInteger(securityProtocol) ||
    securityProtocol < 0 || securityProtocol > 3) ||
    request.features.some(({ name, minSupportedVersion, maxSupportedVersion }) => name.length === 0 ||
      !Number.isSafeInteger(minSupportedVersion) || minSupportedVersion < 0 || minSupportedVersion > 0x7fff ||
      !Number.isSafeInteger(maxSupportedVersion) || maxSupportedVersion < minSupportedVersion ||
      maxSupportedVersion > 0x7fff)) {
    throw new KafkaProtocolError('ControllerRegistration request contains invalid controller capabilities');
  }
}

export function encodeControllerRegistrationRequest(
  apiVersion: number,
  request: KafkaControllerRegistrationRequest,
): Uint8Array {
  validateVersion(apiVersion, 'ControllerRegistration');
  validateRegistration(request);
  return new KafkaEncoder()
    .writeInt32(request.controllerId)
    .writeRawBytes(encodeKafkaUuid(request.incarnationId, 'Kafka controller incarnation ID'))
    .writeBoolean(request.zkMigrationReady)
    .writeCompactArray(request.listeners, (listener, output) => {
      output.writeCompactString(listener.name)
        .writeCompactString(listener.host)
        .writeUInt16(listener.port)
        .writeInt16(listener.securityProtocol)
        .writeTaggedFields();
    })
    .writeCompactArray(request.features, (feature, output) => {
      output.writeCompactString(feature.name)
        .writeInt16(feature.minSupportedVersion)
        .writeInt16(feature.maxSupportedVersion)
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeControllerRegistrationRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaControllerRegistrationRequest {
  validateVersion(apiVersion, 'ControllerRegistration');
  const input = new KafkaDecoder(body);
  const controllerId = input.readInt32();
  const incarnationId = decodeKafkaUuid(input.readRawBytesView(16), 'Kafka controller incarnation ID');
  const zkMigrationReady = input.readBoolean();
  const listeners = input.readCompactArray((entry) => {
    const listener = {
      name: entry.readCompactString(),
      host: entry.readCompactString(),
      port: entry.readUInt16(),
      securityProtocol: entry.readInt16(),
    };
    entry.readTaggedFields();
    return listener;
  });
  const features = input.readCompactArray((entry) => {
    const feature = {
      name: entry.readCompactString(),
      minSupportedVersion: entry.readInt16(),
      maxSupportedVersion: entry.readInt16(),
    };
    entry.readTaggedFields();
    return feature;
  });
  input.readTaggedFields();
  input.expectEnd('ControllerRegistration v0 request');
  const request = { controllerId, incarnationId, zkMigrationReady, listeners, features };
  validateRegistration(request);
  return request;
}

export function encodeControllerLifecycleResponse(response: KafkaControllerLifecycleResponse): Uint8Array {
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0 ||
    !Number.isSafeInteger(response.errorCode) || response.errorCode < -0x8000 || response.errorCode > 0x7fff) {
    throw new KafkaProtocolError('Controller lifecycle response contains invalid fields');
  }
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeControllerLifecycleResponse(body: Uint8Array): KafkaControllerLifecycleResponse {
  const input = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: input.readInt32(),
    errorCode: input.readInt16(),
    errorMessage: input.readCompactNullableString(),
  };
  input.readTaggedFields();
  input.expectEnd('Controller lifecycle response');
  if (response.throttleTimeMs < 0) {
    throw new KafkaProtocolError('Controller lifecycle response contains an invalid throttle time');
  }
  return response;
}

export function encodeUnregisterControllerRequest(
  apiVersion: number,
  request: KafkaUnregisterControllerRequest,
): Uint8Array {
  validateVersion(apiVersion, 'UnregisterController');
  validateControllerId(request.controllerId, 'UnregisterController');
  return new KafkaEncoder().writeInt32(request.controllerId).writeTaggedFields().toUint8Array();
}

export function decodeUnregisterControllerRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaUnregisterControllerRequest {
  validateVersion(apiVersion, 'UnregisterController');
  const input = new KafkaDecoder(body);
  const request = { controllerId: input.readInt32() };
  input.readTaggedFields();
  input.expectEnd('UnregisterController v0 request');
  validateControllerId(request.controllerId, 'UnregisterController');
  return request;
}
