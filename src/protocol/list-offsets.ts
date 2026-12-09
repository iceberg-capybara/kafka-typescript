import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const listOffsetsApiKey = 2;
export const listOffsetsApiMinVersion = 1;
export const listOffsetsApiMaxVersion = 11;

export const listOffsetsEarliestTimestamp = -2n;
export const listOffsetsLatestTimestamp = -1n;
export const listOffsetsMaxTimestamp = -3n;
export const listOffsetsEarliestLocalTimestamp = -4n;
export const listOffsetsLatestTieredTimestamp = -5n;
export const listOffsetsEarliestPendingUploadTimestamp = -6n;

export interface KafkaListOffsetsRequestPartition {
  readonly partitionIndex: number;
  readonly timestamp: bigint;
  readonly currentLeaderEpoch?: number;
}

export interface KafkaListOffsetsRequestTopic {
  readonly name: string;
  readonly partitions: readonly KafkaListOffsetsRequestPartition[];
}

export interface KafkaListOffsetsRequest {
  readonly replicaId?: number;
  readonly isolationLevel?: 0 | 1;
  readonly topics: readonly KafkaListOffsetsRequestTopic[];
  readonly timeoutMs?: number;
}

export interface KafkaListOffsetsPartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly timestamp: bigint;
  readonly offset: bigint;
  readonly leaderEpoch?: number;
}

export interface KafkaListOffsetsTopicResponse {
  readonly name: string;
  readonly partitions: readonly KafkaListOffsetsPartitionResponse[];
}

export interface KafkaListOffsetsResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaListOffsetsTopicResponse[];
}

const flexibleVersion = 6;

function validateVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < listOffsetsApiMinVersion ||
    apiVersion > listOffsetsApiMaxVersion) {
    throw new KafkaProtocolError(`ListOffsets API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= flexibleVersion;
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

function validateRequest(request: KafkaListOffsetsRequest): void {
  const replicaId = request.replicaId ?? -1;
  if (!Number.isSafeInteger(replicaId) || replicaId < -2 || replicaId > 0x7fff_ffff) {
    throw new KafkaProtocolError('ListOffsets replica ID is outside its valid range');
  }
  const isolationLevel = request.isolationLevel ?? 0;
  if (isolationLevel !== 0 && isolationLevel !== 1) {
    throw new KafkaProtocolError('ListOffsets isolation level must be READ_UNCOMMITTED or READ_COMMITTED');
  }
  const timeoutMs = request.timeoutMs ?? 0;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('ListOffsets timeout must be a non-negative INT32');
  }
  for (const topic of request.topics) {
    for (const partition of topic.partitions) {
      if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < -0x8000_0000 ||
        partition.partitionIndex > 0x7fff_ffff) {
        throw new KafkaProtocolError('ListOffsets partition index is outside its valid range');
      }
      if (partition.currentLeaderEpoch !== undefined &&
        (!Number.isSafeInteger(partition.currentLeaderEpoch) || partition.currentLeaderEpoch < -1 ||
          partition.currentLeaderEpoch > 0x7fff_ffff)) {
        throw new KafkaProtocolError('ListOffsets current leader epoch is outside its valid range');
      }
    }
  }
}

export function encodeListOffsetsRequest(
  apiVersion: number,
  request: KafkaListOffsetsRequest,
): Uint8Array {
  validateVersion(apiVersion);
  validateRequest(request);
  const encoder = new KafkaEncoder()
    .writeInt32(request.replicaId ?? -1);
  if (apiVersion >= 2) {
    encoder.writeInt8(request.isolationLevel ?? 0);
  }
  writeArray(encoder, apiVersion, request.topics, (topic, output) => {
    writeString(output, apiVersion, topic.name);
    writeArray(output, apiVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex);
      if (apiVersion >= 4) {
        partitionOutput.writeInt32(partition.currentLeaderEpoch ?? -1);
      }
      partitionOutput.writeInt64(partition.timestamp);
      if (isFlexible(apiVersion)) {
        partitionOutput.writeTaggedFields();
      }
    });
    if (isFlexible(apiVersion)) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= 10) {
    encoder.writeInt32(request.timeoutMs ?? 0);
  }
  if (isFlexible(apiVersion)) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeListOffsetsRequest(apiVersion: number, body: Uint8Array): KafkaListOffsetsRequest {
  validateVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const replicaId = decoder.readInt32();
  const isolationLevel = apiVersion >= 2 ? decoder.readInt8() as 0 | 1 : 0;
  const topics = readArray(decoder, apiVersion, (input) => {
    const name = readString(input, apiVersion);
    const partitions = readArray(input, apiVersion, (partition) => {
      const partitionIndex = partition.readInt32();
      const currentLeaderEpoch = apiVersion >= 4 ? partition.readInt32() : undefined;
      const timestamp = partition.readInt64();
      if (isFlexible(apiVersion)) {
        partition.readTaggedFields();
      }
      return {
        partitionIndex,
        timestamp,
        ...(currentLeaderEpoch === undefined ? {} : { currentLeaderEpoch }),
      };
    });
    if (isFlexible(apiVersion)) {
      input.readTaggedFields();
    }
    return { name, partitions };
  });
  const timeoutMs = apiVersion >= 10 ? decoder.readInt32() : 0;
  if (isFlexible(apiVersion)) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ListOffsets v${apiVersion} request`);
  const request = { replicaId, isolationLevel, topics, timeoutMs };
  validateRequest(request);
  return request;
}

export function encodeListOffsetsResponse(
  apiVersion: number,
  response: KafkaListOffsetsResponse,
): Uint8Array {
  validateVersion(apiVersion);
  const throttleTimeMs = response.throttleTimeMs ?? 0;
  if (!Number.isSafeInteger(throttleTimeMs) || throttleTimeMs < 0 || throttleTimeMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('ListOffsets throttle time must be a non-negative INT32');
  }
  const encoder = new KafkaEncoder();
  if (apiVersion >= 2) {
    encoder.writeInt32(throttleTimeMs);
  }
  writeArray(encoder, apiVersion, response.topics, (topic, output) => {
    writeString(output, apiVersion, topic.name);
    writeArray(output, apiVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt16(partition.errorCode)
        .writeInt64(partition.timestamp)
        .writeInt64(partition.offset);
      if (apiVersion >= 4) {
        partitionOutput.writeInt32(partition.leaderEpoch ?? -1);
      }
      if (isFlexible(apiVersion)) {
        partitionOutput.writeTaggedFields();
      }
    });
    if (isFlexible(apiVersion)) {
      output.writeTaggedFields();
    }
  });
  if (isFlexible(apiVersion)) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeListOffsetsResponse(apiVersion: number, body: Uint8Array): KafkaListOffsetsResponse {
  validateVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 2 ? decoder.readInt32() : 0;
  const topics = readArray(decoder, apiVersion, (input) => {
    const name = readString(input, apiVersion);
    const partitions = readArray(input, apiVersion, (partition) => {
      const partitionIndex = partition.readInt32();
      const errorCode = partition.readInt16();
      const timestamp = partition.readInt64();
      const offset = partition.readInt64();
      const leaderEpoch = apiVersion >= 4 ? partition.readInt32() : undefined;
      if (isFlexible(apiVersion)) {
        partition.readTaggedFields();
      }
      return {
        partitionIndex,
        errorCode,
        timestamp,
        offset,
        ...(leaderEpoch === undefined ? {} : { leaderEpoch }),
      };
    });
    if (isFlexible(apiVersion)) {
      input.readTaggedFields();
    }
    return { name, partitions };
  });
  if (isFlexible(apiVersion)) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ListOffsets v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError(`ListOffsets v${apiVersion} response has a negative throttle time`);
  }
  const topicNames = new Set<string>();
  for (const topic of topics) {
    if (topic.name.length === 0 || topicNames.has(topic.name)) {
      throw new KafkaProtocolError(`ListOffsets response repeats or omits topic ${topic.name}`);
    }
    topicNames.add(topic.name);
    const partitionIds = new Set<number>();
    for (const partition of topic.partitions) {
      if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
        partitionIds.has(partition.partitionIndex)) {
        throw new KafkaProtocolError(
          `ListOffsets response repeats or invalidates partition ${partition.partitionIndex}`,
        );
      }
      if (partition.leaderEpoch !== undefined && partition.leaderEpoch < -1) {
        throw new KafkaProtocolError('ListOffsets response has an invalid leader epoch');
      }
      partitionIds.add(partition.partitionIndex);
    }
  }
  return { throttleTimeMs, topics };
}

export function encodeListOffsetsRequestV1(options: {
  readonly topic: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly timestamp: bigint }[];
}): Uint8Array {
  return encodeListOffsetsRequest(1, {
    replicaId: -1,
    topics: [{ name: options.topic, partitions: options.partitions }],
  });
}

export function decodeListOffsetsResponseV1(body: Uint8Array): readonly KafkaListOffsetsTopicResponse[] {
  return decodeListOffsetsResponse(1, body).topics;
}

export function decodeListOffsetsRequestV1(body: Uint8Array): readonly {
  readonly name: string;
  readonly partitions: readonly { readonly partition: number; readonly timestamp: bigint }[];
}[] {
  return decodeListOffsetsRequest(1, body).topics.map((topic) => ({
    name: topic.name,
    partitions: topic.partitions.map(({ partitionIndex, timestamp }) => ({
      partition: partitionIndex,
      timestamp,
    })),
  }));
}

export function encodeListOffsetsResponseV1(topics: readonly {
  readonly name: string;
  readonly partitions: readonly {
    readonly partition: number;
    readonly errorCode: number;
    readonly timestamp: bigint;
    readonly offset: bigint;
  }[];
}[]): Uint8Array {
  return encodeListOffsetsResponse(1, {
    throttleTimeMs: 0,
    topics: topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partition,
        errorCode: partition.errorCode,
        timestamp: partition.timestamp,
        offset: partition.offset,
      })),
    })),
  });
}
