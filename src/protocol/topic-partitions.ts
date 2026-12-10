import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const describeTopicPartitionsApiKey = 75;
export const describeTopicPartitionsApiVersion = 0;
export const describeTopicPartitionsDefaultLimit = 2_000;

const zeroTopicId = Buffer.alloc(16).toString('base64url');
const authorizedOperationsOmitted = -0x8000_0000;

export interface KafkaTopicPartitionCursor {
  readonly topicName: string;
  readonly partitionIndex: number;
}

export interface KafkaDescribeTopicPartitionsRequest {
  readonly topics?: readonly string[];
  readonly responsePartitionLimit?: number;
  readonly cursor?: KafkaTopicPartitionCursor | null;
}

export interface KafkaDescribeTopicPartition {
  readonly errorCode: number;
  readonly partitionIndex: number;
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly replicaNodes: readonly number[];
  readonly isrNodes: readonly number[];
  readonly eligibleLeaderReplicas: readonly number[] | null;
  readonly lastKnownElr: readonly number[] | null;
  readonly offlineReplicas: readonly number[];
}

export interface KafkaDescribeTopicPartitionsTopic {
  readonly errorCode: number;
  readonly name: string | null;
  readonly topicId: string;
  readonly isInternal: boolean;
  readonly partitions: readonly KafkaDescribeTopicPartition[];
  readonly topicAuthorizedOperations?: number;
}

export interface KafkaDescribeTopicPartitionsResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaDescribeTopicPartitionsTopic[];
  readonly nextCursor: KafkaTopicPartitionCursor | null;
}

function validateInt32(value: number, label: string): void {
  if (!Number.isSafeInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${label} must be an INT32`);
  }
}

function writeCursor(output: KafkaEncoder, cursor: KafkaTopicPartitionCursor | null): void {
  if (cursor === null) {
    output.writeInt8(-1);
    return;
  }
  validateInt32(cursor.partitionIndex, 'DescribeTopicPartitions cursor partition index');
  output.writeInt8(1)
    .writeCompactString(cursor.topicName)
    .writeInt32(cursor.partitionIndex)
    .writeTaggedFields();
}

function readCursor(input: KafkaDecoder): KafkaTopicPartitionCursor | null {
  const marker = input.readInt8();
  if (marker === -1) {
    return null;
  }
  if (marker !== 1) {
    throw new KafkaProtocolError('DescribeTopicPartitions nullable cursor marker is invalid');
  }
  const cursor = {
    topicName: input.readCompactString(),
    partitionIndex: input.readInt32(),
  };
  input.readTaggedFields();
  return cursor;
}

export function encodeDescribeTopicPartitionsRequest(
  request: KafkaDescribeTopicPartitionsRequest = {},
): Uint8Array {
  const topics = request.topics ?? [];
  const responsePartitionLimit = request.responsePartitionLimit ?? describeTopicPartitionsDefaultLimit;
  validateInt32(responsePartitionLimit, 'DescribeTopicPartitions response partition limit');
  const cursor = request.cursor ?? null;
  if (cursor !== null && typeof cursor.topicName !== 'string') {
    throw new KafkaProtocolError('DescribeTopicPartitions cursor topic name must be a string');
  }
  const encoder = new KafkaEncoder();
  encoder.writeCompactArray(topics, (topicName, output) => {
    if (typeof topicName !== 'string') {
      throw new KafkaProtocolError('DescribeTopicPartitions topic name must be a string');
    }
    output.writeCompactString(topicName).writeTaggedFields();
  });
  encoder.writeInt32(responsePartitionLimit);
  writeCursor(encoder, cursor);
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeTopicPartitionsRequest(body: Uint8Array): KafkaDescribeTopicPartitionsRequest & {
  readonly topics: readonly string[];
  readonly responsePartitionLimit: number;
  readonly cursor: KafkaTopicPartitionCursor | null;
} {
  const decoder = new KafkaDecoder(body);
  const topics = decoder.readCompactArray((input) => {
    const topicName = input.readCompactString();
    input.readTaggedFields();
    return topicName;
  });
  const responsePartitionLimit = decoder.readInt32();
  const cursor = readCursor(decoder);
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeTopicPartitions v0 request');
  return { topics, responsePartitionLimit, cursor };
}

function writeInt32Array(output: KafkaEncoder, values: readonly number[] | null, nullable: boolean): void {
  const writeValue = (value: number, encoder: KafkaEncoder) => encoder.writeInt32(value);
  if (nullable) {
    output.writeCompactNullableArray(values, writeValue);
  } else {
    output.writeCompactArray(values ?? [], writeValue);
  }
}

function readInt32Array(input: KafkaDecoder, nullable: boolean): readonly number[] | null {
  return nullable
    ? input.readCompactArray((decoder) => decoder.readInt32(), true)
    : input.readCompactArray((decoder) => decoder.readInt32());
}

export function encodeDescribeTopicPartitionsResponse(
  response: Omit<KafkaDescribeTopicPartitionsResponse, 'nextCursor'> & {
    readonly nextCursor?: KafkaTopicPartitionCursor | null;
  },
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  encoder.writeCompactArray(response.topics, (topic, output) => {
    output.writeInt16(topic.errorCode)
      .writeCompactNullableString(topic.name)
      .writeRawBytes(encodeKafkaUuid(topic.topicId ?? zeroTopicId, 'DescribeTopicPartitions topic ID'))
      .writeBoolean(topic.isInternal ?? false)
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt16(partition.errorCode)
          .writeInt32(partition.partitionIndex)
          .writeInt32(partition.leaderId)
          .writeInt32(partition.leaderEpoch);
        writeInt32Array(partitionOutput, partition.replicaNodes, false);
        writeInt32Array(partitionOutput, partition.isrNodes, false);
        writeInt32Array(partitionOutput, partition.eligibleLeaderReplicas, true);
        writeInt32Array(partitionOutput, partition.lastKnownElr, true);
        writeInt32Array(partitionOutput, partition.offlineReplicas, false);
        partitionOutput.writeTaggedFields();
      })
      .writeInt32(topic.topicAuthorizedOperations ?? authorizedOperationsOmitted)
      .writeTaggedFields();
  });
  writeCursor(encoder, response.nextCursor ?? null);
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeTopicPartitionsResponse(body: Uint8Array): KafkaDescribeTopicPartitionsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readCompactArray((input) => {
    const errorCode = input.readInt16();
    const name = input.readCompactNullableString();
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'DescribeTopicPartitions topic ID');
    const isInternal = input.readBoolean();
    const partitions = input.readCompactArray((partitionInput) => {
      const partition = {
        errorCode: partitionInput.readInt16(),
        partitionIndex: partitionInput.readInt32(),
        leaderId: partitionInput.readInt32(),
        leaderEpoch: partitionInput.readInt32(),
        replicaNodes: readInt32Array(partitionInput, false) ?? [],
        isrNodes: readInt32Array(partitionInput, false) ?? [],
        eligibleLeaderReplicas: readInt32Array(partitionInput, true),
        lastKnownElr: readInt32Array(partitionInput, true),
        offlineReplicas: readInt32Array(partitionInput, false) ?? [],
      };
      partitionInput.readTaggedFields();
      return partition;
    });
    const topicAuthorizedOperations = input.readInt32();
    input.readTaggedFields();
    return { errorCode, name, topicId, isInternal, partitions, topicAuthorizedOperations };
  });
  const nextCursor = readCursor(decoder);
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeTopicPartitions v0 response');
  return { throttleTimeMs, topics, nextCursor };
}
