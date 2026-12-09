import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const alterReplicaLogDirsApiKey = 34;
export const alterReplicaLogDirsMinVersion = 1;
export const alterReplicaLogDirsMaxVersion = 2;

export interface KafkaAlterReplicaLogDirsRequestTopic {
  readonly name: string;
  readonly partitions: readonly number[];
}

export interface KafkaAlterReplicaLogDirsRequestDirectory {
  readonly path: string;
  readonly topics: readonly KafkaAlterReplicaLogDirsRequestTopic[];
}

export interface KafkaAlterReplicaLogDirsRequest {
  readonly dirs: readonly KafkaAlterReplicaLogDirsRequestDirectory[];
}

export interface KafkaAlterReplicaLogDirsPartitionResult {
  readonly partitionIndex: number;
  readonly errorCode: number;
}

export interface KafkaAlterReplicaLogDirsTopicResult {
  readonly name: string;
  readonly partitions: readonly KafkaAlterReplicaLogDirsPartitionResult[];
}

export interface KafkaAlterReplicaLogDirsResponse {
  readonly throttleTimeMs: number;
  readonly results: readonly KafkaAlterReplicaLogDirsTopicResult[];
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < alterReplicaLogDirsMinVersion ||
    apiVersion > alterReplicaLogDirsMaxVersion) {
    throw new KafkaProtocolError(`AlterReplicaLogDirs API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= 2;
}

export function encodeAlterReplicaLogDirsRequest(
  apiVersion: number,
  request: KafkaAlterReplicaLogDirsRequest,
): Uint8Array {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const encoder = new KafkaEncoder();
  const writeDirectory = (directory: KafkaAlterReplicaLogDirsRequestDirectory, output: KafkaEncoder): void => {
    const writeTopic = (topic: KafkaAlterReplicaLogDirsRequestTopic, topicOutput: KafkaEncoder): void => {
      if (flexible) {
        topicOutput.writeCompactString(topic.name)
          .writeCompactArray(topic.partitions, (partition, nested) => {
            nested.writeInt32(partition);
          })
          .writeTaggedFields();
      } else {
        topicOutput.writeString(topic.name)
          .writeArray(topic.partitions, (partition, nested) => {
            nested.writeInt32(partition);
          });
      }
    };
    if (flexible) {
      output.writeCompactString(directory.path)
        .writeCompactArray(directory.topics, writeTopic)
        .writeTaggedFields();
    } else {
      output.writeString(directory.path).writeArray(directory.topics, writeTopic);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(request.dirs, writeDirectory).writeTaggedFields();
  } else {
    encoder.writeArray(request.dirs, writeDirectory);
  }
  return encoder.toUint8Array();
}

export function decodeAlterReplicaLogDirsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterReplicaLogDirsRequest {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const decoder = new KafkaDecoder(body);
  const readTopic = (input: KafkaDecoder): KafkaAlterReplicaLogDirsRequestTopic => {
    const name = flexible ? input.readCompactString() : input.readString();
    const partitions = flexible
      ? input.readCompactArray((nested) => nested.readInt32(), true)
      : input.readArray((nested) => nested.readInt32(), true);
    if (flexible) {
      input.readTaggedFields();
    }
    if (partitions === null) {
      throw new KafkaProtocolError('AlterReplicaLogDirs request has a null partition list');
    }
    return { name, partitions };
  };
  const readDirectory = (input: KafkaDecoder): KafkaAlterReplicaLogDirsRequestDirectory => {
    const path = flexible ? input.readCompactString() : input.readString();
    const topics = flexible
      ? input.readCompactArray(readTopic, true)
      : input.readArray(readTopic, true);
    if (flexible) {
      input.readTaggedFields();
    }
    if (topics === null) {
      throw new KafkaProtocolError('AlterReplicaLogDirs request has a null topic list');
    }
    return { path, topics };
  };
  const dirs = flexible
    ? decoder.readCompactArray(readDirectory, true)
    : decoder.readArray(readDirectory, true);
  if (dirs === null) {
    throw new KafkaProtocolError('AlterReplicaLogDirs request has a null directory list');
  }
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd('AlterReplicaLogDirs request');
  return { dirs };
}

export function encodeAlterReplicaLogDirsResponse(
  apiVersion: number,
  response: KafkaAlterReplicaLogDirsResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  const writeTopic = (topic: KafkaAlterReplicaLogDirsTopicResult, output: KafkaEncoder): void => {
    const writePartition = (partition: KafkaAlterReplicaLogDirsPartitionResult, nested: KafkaEncoder): void => {
      nested.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode);
      if (flexible) {
        nested.writeTaggedFields();
      }
    };
    if (flexible) {
      output.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, writePartition)
        .writeTaggedFields();
    } else {
      output.writeString(topic.name).writeArray(topic.partitions, writePartition);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(response.results, writeTopic).writeTaggedFields();
  } else {
    encoder.writeArray(response.results, writeTopic);
  }
  return encoder.toUint8Array();
}

export function decodeAlterReplicaLogDirsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterReplicaLogDirsResponse {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const readTopic = (input: KafkaDecoder): KafkaAlterReplicaLogDirsTopicResult => {
    const name = flexible ? input.readCompactString() : input.readString();
    const partitions = flexible
      ? input.readCompactArray((nested) => {
        const partition = { partitionIndex: nested.readInt32(), errorCode: nested.readInt16() };
        nested.readTaggedFields();
        return partition;
      }, true)
      : input.readArray((nested) => ({ partitionIndex: nested.readInt32(), errorCode: nested.readInt16() }), true);
    if (flexible) {
      input.readTaggedFields();
    }
    if (partitions === null) {
      throw new KafkaProtocolError('AlterReplicaLogDirs response has a null partition list');
    }
    return { name, partitions };
  };
  const results = flexible
    ? decoder.readCompactArray(readTopic, true)
    : decoder.readArray(readTopic, true);
  if (results === null) {
    throw new KafkaProtocolError('AlterReplicaLogDirs response has a null result list');
  }
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd('AlterReplicaLogDirs response');
  return { throttleTimeMs, results };
}
