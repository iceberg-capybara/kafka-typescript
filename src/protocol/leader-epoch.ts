import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const offsetForLeaderEpochApiKey = 23;
export const offsetForLeaderEpochApiMinVersion = 2;
export const offsetForLeaderEpochApiMaxVersion = 4;

export interface KafkaOffsetForLeaderEpochRequestPartition {
  readonly partitionIndex: number;
  readonly currentLeaderEpoch?: number;
  readonly leaderEpoch: number;
}

export interface KafkaOffsetForLeaderEpochRequestTopic {
  readonly name: string;
  readonly partitions: readonly KafkaOffsetForLeaderEpochRequestPartition[];
}

export interface KafkaOffsetForLeaderEpochRequest {
  readonly replicaId?: number;
  readonly topics: readonly KafkaOffsetForLeaderEpochRequestTopic[];
}

export interface KafkaOffsetForLeaderEpochResponsePartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly leaderEpoch: number;
  readonly endOffset: bigint;
}

export interface KafkaOffsetForLeaderEpochResponseTopic {
  readonly name: string;
  readonly partitions: readonly KafkaOffsetForLeaderEpochResponsePartition[];
}

export interface KafkaOffsetForLeaderEpochResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaOffsetForLeaderEpochResponseTopic[];
}

function validateVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < offsetForLeaderEpochApiMinVersion ||
    apiVersion > offsetForLeaderEpochApiMaxVersion) {
    throw new KafkaProtocolError(`OffsetForLeaderEpoch API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= 4;
}

function validateReplicaId(replicaId: number): void {
  if (!Number.isSafeInteger(replicaId) || replicaId < -2 || replicaId > 0x7fff_ffff) {
    throw new KafkaProtocolError('OffsetForLeaderEpoch replica ID is outside its valid range');
  }
}

function validateRequest(request: KafkaOffsetForLeaderEpochRequest): void {
  validateReplicaId(request.replicaId ?? -2);
  for (const topic of request.topics) {
    if (typeof topic.name !== 'string') {
      throw new KafkaProtocolError('OffsetForLeaderEpoch topic name must be a string');
    }
    for (const partition of topic.partitions) {
      if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < -0x8000_0000 ||
        partition.partitionIndex > 0x7fff_ffff) {
        throw new KafkaProtocolError('OffsetForLeaderEpoch partition index is outside its valid range');
      }
      const currentLeaderEpoch = partition.currentLeaderEpoch ?? -1;
      if (!Number.isSafeInteger(currentLeaderEpoch) || currentLeaderEpoch < -1 ||
        currentLeaderEpoch > 0x7fff_ffff) {
        throw new KafkaProtocolError('OffsetForLeaderEpoch current leader epoch is outside its valid range');
      }
      if (!Number.isSafeInteger(partition.leaderEpoch) || partition.leaderEpoch < -0x8000_0000 ||
        partition.leaderEpoch > 0x7fff_ffff) {
        throw new KafkaProtocolError('OffsetForLeaderEpoch requested epoch is outside its valid range');
      }
    }
  }
}

function writeArray<Value>(
  output: KafkaEncoder,
  apiVersion: number,
  values: readonly Value[],
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactArray(values, writeValue);
  } else {
    output.writeArray(values, writeValue);
  }
}

function readArray<Value>(
  input: KafkaDecoder,
  apiVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  return isFlexible(apiVersion) ? input.readCompactArray(readValue) : input.readArray(readValue);
}

function writeString(output: KafkaEncoder, apiVersion: number, value: string): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactString(value);
  } else {
    output.writeString(value);
  }
}

function readString(input: KafkaDecoder, apiVersion: number): string {
  return isFlexible(apiVersion) ? input.readCompactString() : input.readString();
}

export function encodeOffsetForLeaderEpochRequest(
  apiVersion: number,
  request: KafkaOffsetForLeaderEpochRequest,
): Uint8Array {
  validateVersion(apiVersion);
  validateRequest(request);
  const encoder = new KafkaEncoder();
  if (apiVersion >= 3) {
    encoder.writeInt32(request.replicaId ?? -2);
  }
  writeArray(encoder, apiVersion, request.topics, (topic, topicOutput) => {
    writeString(topicOutput, apiVersion, topic.name);
    writeArray(topicOutput, apiVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt32(partition.currentLeaderEpoch ?? -1)
        .writeInt32(partition.leaderEpoch);
      if (isFlexible(apiVersion)) {
        partitionOutput.writeTaggedFields();
      }
    });
    if (isFlexible(apiVersion)) {
      topicOutput.writeTaggedFields();
    }
  });
  if (isFlexible(apiVersion)) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeOffsetForLeaderEpochRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaOffsetForLeaderEpochRequest {
  validateVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const replicaId = apiVersion >= 3 ? decoder.readInt32() : undefined;
  const topics = readArray(decoder, apiVersion, (topicInput) => {
    const name = readString(topicInput, apiVersion);
    const partitions = readArray(topicInput, apiVersion, (partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const currentLeaderEpoch = partitionInput.readInt32();
      const leaderEpoch = partitionInput.readInt32();
      if (isFlexible(apiVersion)) {
        partitionInput.readTaggedFields();
      }
      return { partitionIndex, currentLeaderEpoch, leaderEpoch };
    });
    if (isFlexible(apiVersion)) {
      topicInput.readTaggedFields();
    }
    return { name, partitions };
  });
  if (isFlexible(apiVersion)) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`OffsetForLeaderEpoch v${apiVersion} request`);
  const request = { ...(replicaId === undefined ? {} : { replicaId }), topics };
  validateRequest(request);
  return request;
}

export function encodeOffsetForLeaderEpochResponse(
  apiVersion: number,
  response: KafkaOffsetForLeaderEpochResponse,
): Uint8Array {
  validateVersion(apiVersion);
  const throttleTimeMs = response.throttleTimeMs ?? 0;
  if (!Number.isSafeInteger(throttleTimeMs) || throttleTimeMs < 0 || throttleTimeMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('OffsetForLeaderEpoch throttle time must be a non-negative INT32');
  }
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  writeArray(encoder, apiVersion, response.topics, (topic, topicOutput) => {
    writeString(topicOutput, apiVersion, topic.name);
    writeArray(topicOutput, apiVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt16(partition.errorCode)
        .writeInt32(partition.partitionIndex)
        .writeInt32(partition.leaderEpoch)
        .writeInt64(partition.endOffset);
      if (isFlexible(apiVersion)) {
        partitionOutput.writeTaggedFields();
      }
    });
    if (isFlexible(apiVersion)) {
      topicOutput.writeTaggedFields();
    }
  });
  if (isFlexible(apiVersion)) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeOffsetForLeaderEpochResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaOffsetForLeaderEpochResponse {
  validateVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = readArray(decoder, apiVersion, (topicInput) => {
    const name = readString(topicInput, apiVersion);
    const partitions = readArray(topicInput, apiVersion, (partitionInput) => {
      const errorCode = partitionInput.readInt16();
      const partitionIndex = partitionInput.readInt32();
      const leaderEpoch = partitionInput.readInt32();
      const endOffset = partitionInput.readInt64();
      if (isFlexible(apiVersion)) {
        partitionInput.readTaggedFields();
      }
      return { partitionIndex, errorCode, leaderEpoch, endOffset };
    });
    if (isFlexible(apiVersion)) {
      topicInput.readTaggedFields();
    }
    return { name, partitions };
  });
  if (isFlexible(apiVersion)) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`OffsetForLeaderEpoch v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError(`OffsetForLeaderEpoch v${apiVersion} response has a negative throttle time`);
  }
  return { throttleTimeMs, topics };
}
