import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';

export const voteApiKey = 52;

export interface KafkaVotePartitionRequest {
  readonly partitionIndex: number;
  readonly replicaEpoch: number;
  readonly replicaId: number;
  readonly replicaDirectoryId: string | null;
  readonly voterDirectoryId: string | null;
  readonly lastOffsetEpoch: number;
  readonly lastOffset: bigint;
  readonly preVote: boolean;
}

export interface KafkaVoteTopicRequest {
  readonly name: string;
  readonly partitions: readonly KafkaVotePartitionRequest[];
}

export interface KafkaVoteRequest {
  readonly apiVersion: number;
  readonly clusterId: string | null;
  readonly voterId: number;
  readonly topics: readonly KafkaVoteTopicRequest[];
}

export interface KafkaVotePartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly voteGranted: boolean;
}

export interface KafkaVoteTopicResponse {
  readonly name: string;
  readonly partitions: readonly KafkaVotePartitionResponse[];
}

export interface KafkaVoteNodeEndpoint {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaVoteResponse {
  readonly apiVersion: number;
  readonly errorCode: number;
  readonly topics: readonly KafkaVoteTopicResponse[];
  readonly nodeEndpoints?: readonly KafkaVoteNodeEndpoint[];
}

export function encodeVoteRequest(request: KafkaVoteRequest): Uint8Array {
  assertVoteVersion(request.apiVersion);
  const encoder = new KafkaEncoder()
    .writeCompactNullableString(request.clusterId);
  if (request.apiVersion >= 1) {
    encoder.writeInt32(request.voterId);
  }
  encoder.writeCompactArray(request.topics, (topic, topicOutput) => {
    topicOutput.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, output) => {
      output.writeInt32(partition.partitionIndex)
        .writeInt32(partition.replicaEpoch)
        .writeInt32(partition.replicaId);
      if (request.apiVersion >= 1) {
        output.writeRawBytes(uuidBytes(partition.replicaDirectoryId, 'Kafka replica directory ID'))
          .writeRawBytes(uuidBytes(partition.voterDirectoryId, 'Kafka voter directory ID'));
      }
      output.writeInt32(partition.lastOffsetEpoch)
        .writeInt64(partition.lastOffset);
      if (request.apiVersion >= 2) {
        output.writeBoolean(partition.preVote);
      }
      output.writeTaggedFields();
    }).writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeVoteRequest(apiVersion: number, bytes: Uint8Array): KafkaVoteRequest {
  assertVoteVersion(apiVersion);
  const decoder = new KafkaDecoder(bytes);
  const clusterId = decoder.readCompactNullableString();
  const voterId = apiVersion >= 1 ? decoder.readInt32() : -1;
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const replicaEpoch = partitionInput.readInt32();
      const replicaId = partitionInput.readInt32();
      const replicaDirectoryId = apiVersion >= 1 ? readUuid(partitionInput) : null;
      const voterDirectoryId = apiVersion >= 1 ? readUuid(partitionInput) : null;
      const lastOffsetEpoch = partitionInput.readInt32();
      const lastOffset = partitionInput.readInt64();
      const preVote = apiVersion >= 2 ? partitionInput.readBoolean() : false;
      partitionInput.readTaggedFields();
      return {
        partitionIndex,
        replicaEpoch,
        replicaId,
        replicaDirectoryId,
        voterDirectoryId,
        lastOffsetEpoch,
        lastOffset,
        preVote,
      };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`Vote v${apiVersion} request`);
  return { apiVersion, clusterId, voterId, topics };
}

export function encodeVoteResponse(response: KafkaVoteResponse): Uint8Array {
  assertVoteVersion(response.apiVersion);
  const encoder = new KafkaEncoder().writeInt16(response.errorCode).writeCompactArray(
    response.topics,
    (topic, output) => {
      output.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeInt32(partition.leaderId)
          .writeInt32(partition.leaderEpoch)
          .writeBoolean(partition.voteGranted)
          .writeTaggedFields();
      }).writeTaggedFields();
    },
  );

  const tags = new Map<number, Uint8Array>();
  if (response.apiVersion >= 1 && response.nodeEndpoints !== undefined) {
    const endpoints = new KafkaEncoder().writeCompactArray(response.nodeEndpoints, (endpoint, output) => {
      output.writeInt32(endpoint.nodeId)
        .writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port)
        .writeTaggedFields();
    }).toUint8Array();
    tags.set(0, endpoints);
  }
  encoder.writeTaggedFields(tags);
  return encoder.toUint8Array();
}

export function decodeVoteResponse(apiVersion: number, bytes: Uint8Array): KafkaVoteResponse {
  assertVoteVersion(apiVersion);
  const decoder = new KafkaDecoder(bytes);
  const errorCode = decoder.readInt16();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partition = {
        partitionIndex: partitionInput.readInt32(),
        errorCode: partitionInput.readInt16(),
        leaderId: partitionInput.readInt32(),
        leaderEpoch: partitionInput.readInt32(),
        voteGranted: partitionInput.readBoolean(),
      };
      partitionInput.readTaggedFields();
      return partition;
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const taggedFields = decoder.readTaggedFields();
  decoder.expectEnd(`Vote v${apiVersion} response`);
  let nodeEndpoints: KafkaVoteNodeEndpoint[] | undefined;
  const endpointTag = taggedFields.get(0);
  if (apiVersion >= 1 && endpointTag) {
    const endpointDecoder = new KafkaDecoder(endpointTag);
    nodeEndpoints = endpointDecoder.readCompactArray((input) => {
      const endpoint = {
        nodeId: input.readInt32(),
        host: input.readCompactString(),
        port: input.readUInt16(),
      };
      input.readTaggedFields();
      return endpoint;
    });
    endpointDecoder.expectEnd('Vote node endpoints tag');
  }
  return {
    apiVersion,
    errorCode,
    topics,
    ...(nodeEndpoints === undefined ? {} : { nodeEndpoints }),
  };
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytes(16)).toString('base64url');
}

function uuidBytes(value: string | null, label: string): Uint8Array {
  if (value === null) {
    throw new KafkaProtocolError(`${label} is required for Vote API versions 1 and 2`);
  }
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(`${label} must be a 16-byte base64url UUID`);
  }
  return bytes;
}

function assertVoteVersion(apiVersion: number): void {
  if (!Number.isSafeInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`Vote API version ${apiVersion} is not supported`);
  }
}
