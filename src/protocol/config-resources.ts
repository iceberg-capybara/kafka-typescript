import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const listConfigResourcesApiKey = 74;
export const listConfigResourcesMinVersion = 0;
export const listConfigResourcesMaxVersion = 1;

export const kafkaConfigResourceTypes = {
  topic: 2,
  broker: 4,
  brokerLogger: 8,
  clientMetrics: 16,
  group: 32,
} as const;

export interface KafkaListConfigResourcesRequest {
  readonly resourceTypes?: readonly number[];
}

export interface KafkaListConfigResource {
  readonly resourceName: string;
  readonly resourceType: number;
}

export interface KafkaListConfigResourcesResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly resources: readonly KafkaListConfigResource[];
}

function validateVersion(version: number): void {
  if (!Number.isSafeInteger(version) || version < listConfigResourcesMinVersion ||
    version > listConfigResourcesMaxVersion) {
    throw new KafkaProtocolError(`ListConfigResources API version ${version} is not supported`);
  }
}

function validateResourceTypes(resourceTypes: readonly number[]): void {
  if (resourceTypes.some((resourceType) => !Number.isSafeInteger(resourceType) ||
    resourceType < -0x80 || resourceType > 0x7f)) {
    throw new KafkaProtocolError('ListConfigResources request contains an invalid resource type');
  }
}

export function encodeListConfigResourcesRequest(
  apiVersion: number,
  request: KafkaListConfigResourcesRequest = {},
): Uint8Array {
  validateVersion(apiVersion);
  const resourceTypes = request.resourceTypes ?? [];
  validateResourceTypes(resourceTypes);
  if (apiVersion === 0) {
    if (resourceTypes.length > 0 &&
      (resourceTypes.length !== 1 || resourceTypes[0] !== kafkaConfigResourceTypes.clientMetrics)) {
      throw new KafkaProtocolError('ListConfigResources v0 supports only client-metrics resources');
    }
    return new KafkaEncoder().writeTaggedFields().toUint8Array();
  }
  return new KafkaEncoder()
    .writeCompactArray(resourceTypes, (resourceType, output) => output.writeInt8(resourceType))
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeListConfigResourcesRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaListConfigResourcesRequest {
  validateVersion(apiVersion);
  const input = new KafkaDecoder(body);
  const resourceTypes = apiVersion === 0
    ? [kafkaConfigResourceTypes.clientMetrics]
    : input.readCompactArray((entry) => entry.readInt8());
  input.readTaggedFields();
  input.expectEnd(`ListConfigResources v${apiVersion} request`);
  validateResourceTypes(resourceTypes);
  return { resourceTypes };
}

export function encodeListConfigResourcesResponse(
  apiVersion: number,
  response: KafkaListConfigResourcesResponse,
): Uint8Array {
  validateVersion(apiVersion);
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0 ||
    !Number.isSafeInteger(response.errorCode) || response.errorCode < -0x8000 || response.errorCode > 0x7fff) {
    throw new KafkaProtocolError('ListConfigResources response contains invalid fields');
  }
  validateResourceTypes(response.resources.map(({ resourceType }) => resourceType));
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactArray(response.resources, (resource, output) => {
      output.writeCompactString(resource.resourceName);
      if (apiVersion >= 1) {
        output.writeInt8(resource.resourceType);
      } else if (resource.resourceType !== kafkaConfigResourceTypes.clientMetrics) {
        throw new KafkaProtocolError('ListConfigResources v0 responses support only client-metrics resources');
      }
      output.writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeListConfigResourcesResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaListConfigResourcesResponse {
  validateVersion(apiVersion);
  const input = new KafkaDecoder(body);
  const throttleTimeMs = input.readInt32();
  const errorCode = input.readInt16();
  const resources = input.readCompactArray((entry) => {
    const resource = {
      resourceName: entry.readCompactString(),
      resourceType: apiVersion >= 1 ? entry.readInt8() : kafkaConfigResourceTypes.clientMetrics,
    };
    entry.readTaggedFields();
    return resource;
  });
  input.readTaggedFields();
  input.expectEnd(`ListConfigResources v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('ListConfigResources response contains an invalid throttle time');
  }
  return { throttleTimeMs, errorCode, resources };
}
