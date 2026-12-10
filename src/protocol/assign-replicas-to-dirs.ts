import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const assignReplicasToDirsApiKey = 73;
export const assignReplicasToDirsMinVersion = 0;
export const assignReplicasToDirsMaxVersion = 0;

export interface KafkaAssignReplicasToDirsRequestPartition {
  readonly partitionIndex: number;
}

export interface KafkaAssignReplicasToDirsRequestTopic {
  readonly topicId: string;
  readonly partitions: readonly KafkaAssignReplicasToDirsRequestPartition[];
}

export interface KafkaAssignReplicasToDirsRequestDirectory {
  readonly id: string;
  readonly topics: readonly KafkaAssignReplicasToDirsRequestTopic[];
}

export interface KafkaAssignReplicasToDirsRequest {
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
  readonly directories: readonly KafkaAssignReplicasToDirsRequestDirectory[];
}

export interface KafkaAssignReplicasToDirsResponsePartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
}

export interface KafkaAssignReplicasToDirsResponseTopic {
  readonly topicId: string;
  readonly partitions: readonly KafkaAssignReplicasToDirsResponsePartition[];
}

export interface KafkaAssignReplicasToDirsResponseDirectory {
  readonly id: string;
  readonly topics: readonly KafkaAssignReplicasToDirsResponseTopic[];
}

export interface KafkaAssignReplicasToDirsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly directories: readonly KafkaAssignReplicasToDirsResponseDirectory[];
}

function assertVersion(apiVersion: number): void {
  if (apiVersion !== assignReplicasToDirsMinVersion) {
    throw new KafkaProtocolError(`AssignReplicasToDirs API version ${apiVersion} is not supported`);
  }
}

function uuidBytes(value: string, label: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(`${label} must be a 16-byte base64url UUID`);
  }
  return bytes;
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytesView(16)).toString('base64url');
}

export function encodeAssignReplicasToDirsRequest(
  apiVersion: number,
  request: KafkaAssignReplicasToDirsRequest,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(request.brokerId)
    .writeInt64(request.brokerEpoch)
    .writeCompactArray(request.directories, (directory, directoryOutput) => {
      directoryOutput.writeRawBytes(uuidBytes(directory.id, 'Kafka directory ID'))
        .writeCompactArray(directory.topics, (topic, topicOutput) => {
          topicOutput.writeRawBytes(uuidBytes(topic.topicId, 'Kafka topic ID'))
            .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
              partitionOutput.writeInt32(partition.partitionIndex)
                .writeTaggedFields();
            })
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAssignReplicasToDirsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAssignReplicasToDirsRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const brokerId = decoder.readInt32();
  const brokerEpoch = decoder.readInt64();
  const directories = decoder.readCompactArray((directoryInput) => {
    const id = readUuid(directoryInput);
    const topics = directoryInput.readCompactArray((topicInput) => {
      const topicId = readUuid(topicInput);
      const partitions = topicInput.readCompactArray((partitionInput) => {
        const partitionIndex = partitionInput.readInt32();
        partitionInput.readTaggedFields();
        if (partitionIndex < 0) {
          throw new KafkaProtocolError('AssignReplicasToDirs partition index must be non-negative');
        }
        return { partitionIndex };
      });
      topicInput.readTaggedFields();
      return { topicId, partitions };
    });
    directoryInput.readTaggedFields();
    return { id, topics };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('AssignReplicasToDirs request');
  if (brokerId < 0 || brokerEpoch < -1n) {
    throw new KafkaProtocolError('AssignReplicasToDirs request has an invalid broker identity');
  }
  return { brokerId, brokerEpoch, directories };
}

export function encodeAssignReplicasToDirsResponse(
  apiVersion: number,
  response: KafkaAssignReplicasToDirsResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactArray(response.directories, (directory, directoryOutput) => {
      directoryOutput.writeRawBytes(uuidBytes(directory.id, 'Kafka directory ID'))
        .writeCompactArray(directory.topics, (topic, topicOutput) => {
          topicOutput.writeRawBytes(uuidBytes(topic.topicId, 'Kafka topic ID'))
            .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
              partitionOutput.writeInt32(partition.partitionIndex)
                .writeInt16(partition.errorCode)
                .writeTaggedFields();
            })
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAssignReplicasToDirsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAssignReplicasToDirsResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const directories = decoder.readCompactArray((directoryInput) => {
    const id = readUuid(directoryInput);
    const topics = directoryInput.readCompactArray((topicInput) => {
      const topicId = readUuid(topicInput);
      const partitions = topicInput.readCompactArray((partitionInput) => {
        const partitionIndex = partitionInput.readInt32();
        const partitionErrorCode = partitionInput.readInt16();
        partitionInput.readTaggedFields();
        return { partitionIndex, errorCode: partitionErrorCode };
      });
      topicInput.readTaggedFields();
      return { topicId, partitions };
    });
    directoryInput.readTaggedFields();
    return { id, topics };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('AssignReplicasToDirs response');
  return { throttleTimeMs, errorCode, directories };
}
