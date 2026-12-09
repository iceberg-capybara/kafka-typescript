import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';

export const beginQuorumEpochApiKey = 53;
export const endQuorumEpochApiKey = 54;
export const quorumEpochApiVersion = 1;

export interface KafkaBeginQuorumEpochPartitionRequest {
  readonly partitionIndex: number;
  readonly voterDirectoryId: string;
  readonly leaderId: number;
  readonly leaderEpoch: number;
}

export interface KafkaBeginQuorumEpochRequest {
  readonly clusterId: string | null;
  readonly voterId: number;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly KafkaBeginQuorumEpochPartitionRequest[];
  }[];
  readonly leaderEndpoints: readonly KafkaControllerEndpoint[];
}

export interface KafkaBeginQuorumEpochPartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly leaderId: number;
  readonly leaderEpoch: number;
}

export interface KafkaBeginQuorumEpochResponse {
  readonly errorCode: number;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly KafkaBeginQuorumEpochPartitionResponse[];
  }[];
  readonly nodeEndpoints?: readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
  }[];
}

export interface KafkaEndQuorumEpochRequest {
  readonly clusterId: string | null;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly leaderId: number;
      readonly leaderEpoch: number;
      readonly preferredCandidates: readonly {
        readonly candidateId: number;
        readonly candidateDirectoryId: string;
      }[];
    }[];
  }[];
  readonly leaderEndpoints: readonly KafkaControllerEndpoint[];
}

export type KafkaEndQuorumEpochResponse = KafkaBeginQuorumEpochResponse;

export function encodeBeginQuorumEpochRequest(request: KafkaBeginQuorumEpochRequest): Uint8Array {
  const encoder = new KafkaEncoder()
    .writeCompactNullableString(request.clusterId)
    .writeInt32(request.voterId)
    .writeCompactArray(request.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, output) => {
        output.writeInt32(partition.partitionIndex)
          .writeRawBytes(uuidBytes(partition.voterDirectoryId))
          .writeInt32(partition.leaderId)
          .writeInt32(partition.leaderEpoch)
          .writeTaggedFields();
      }).writeTaggedFields();
    })
    .writeCompactArray(request.leaderEndpoints, (endpoint, output) => {
      output.writeCompactString(endpoint.name)
        .writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port)
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeBeginQuorumEpochRequest(bytes: Uint8Array): KafkaBeginQuorumEpochRequest {
  const decoder = new KafkaDecoder(bytes);
  const clusterId = decoder.readCompactNullableString();
  const voterId = decoder.readInt32();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partition = {
        partitionIndex: partitionInput.readInt32(),
        voterDirectoryId: readUuid(partitionInput),
        leaderId: partitionInput.readInt32(),
        leaderEpoch: partitionInput.readInt32(),
      };
      partitionInput.readTaggedFields();
      return partition;
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const leaderEndpoints = decoder.readCompactArray((endpointInput) => {
    const endpoint = {
      name: endpointInput.readCompactString(),
      host: endpointInput.readCompactString(),
      port: endpointInput.readUInt16(),
    };
    endpointInput.readTaggedFields();
    return endpoint;
  });
  decoder.readTaggedFields();
  decoder.expectEnd('BeginQuorumEpoch v1 request');
  return { clusterId, voterId, topics, leaderEndpoints };
}

export function encodeBeginQuorumEpochResponse(response: KafkaBeginQuorumEpochResponse): Uint8Array {
  const encoder = new KafkaEncoder()
    .writeInt16(response.errorCode)
    .writeCompactArray(response.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, output) => {
        output.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeInt32(partition.leaderId)
          .writeInt32(partition.leaderEpoch)
          .writeTaggedFields();
      }).writeTaggedFields();
    });
  const taggedFields = new Map<number, Uint8Array>();
  if (response.nodeEndpoints !== undefined) {
    taggedFields.set(0, new KafkaEncoder().writeCompactArray(response.nodeEndpoints, (endpoint, output) => {
      output.writeInt32(endpoint.nodeId)
        .writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port)
        .writeTaggedFields();
    }).toUint8Array());
  }
  encoder.writeTaggedFields(taggedFields);
  return encoder.toUint8Array();
}

export function decodeBeginQuorumEpochResponse(bytes: Uint8Array): KafkaBeginQuorumEpochResponse {
  return decodeQuorumEpochResponse(bytes, 'BeginQuorumEpoch');
}

function decodeQuorumEpochResponse(bytes: Uint8Array, apiName: string): KafkaBeginQuorumEpochResponse {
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
      };
      partitionInput.readTaggedFields();
      return partition;
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const taggedFields = decoder.readTaggedFields();
  decoder.expectEnd(`${apiName} v1 response`);
  const endpointsTag = taggedFields.get(0);
  if (endpointsTag === undefined) {
    return { errorCode, topics };
  }
  const endpointsDecoder = new KafkaDecoder(endpointsTag);
  const nodeEndpoints = endpointsDecoder.readCompactArray((input) => {
    const endpoint = {
      nodeId: input.readInt32(),
      host: input.readCompactString(),
      port: input.readUInt16(),
    };
    input.readTaggedFields();
    return endpoint;
  });
  endpointsDecoder.expectEnd(`${apiName} node endpoints tag`);
  return { errorCode, topics, nodeEndpoints };
}

export function encodeEndQuorumEpochRequest(request: KafkaEndQuorumEpochRequest): Uint8Array {
  const encoder = new KafkaEncoder()
    .writeCompactNullableString(request.clusterId)
    .writeCompactArray(request.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, output) => {
        output.writeInt32(partition.partitionIndex)
          .writeInt32(partition.leaderId)
          .writeInt32(partition.leaderEpoch)
          .writeCompactArray(partition.preferredCandidates, (candidate, candidateOutput) => {
            candidateOutput.writeInt32(candidate.candidateId)
              .writeRawBytes(uuidBytes(candidate.candidateDirectoryId))
              .writeTaggedFields();
          })
          .writeTaggedFields();
      }).writeTaggedFields();
    })
    .writeCompactArray(request.leaderEndpoints, (endpoint, output) => {
      output.writeCompactString(endpoint.name)
        .writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port)
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeEndQuorumEpochRequest(bytes: Uint8Array): KafkaEndQuorumEpochRequest {
  const decoder = new KafkaDecoder(bytes);
  const clusterId = decoder.readCompactNullableString();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const leaderId = partitionInput.readInt32();
      const leaderEpoch = partitionInput.readInt32();
      const preferredCandidates = partitionInput.readCompactArray((candidateInput) => {
        const candidate = {
          candidateId: candidateInput.readInt32(),
          candidateDirectoryId: readUuid(candidateInput),
        };
        candidateInput.readTaggedFields();
        return candidate;
      });
      partitionInput.readTaggedFields();
      return { partitionIndex, leaderId, leaderEpoch, preferredCandidates };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const leaderEndpoints = decoder.readCompactArray((endpointInput) => {
    const endpoint = {
      name: endpointInput.readCompactString(),
      host: endpointInput.readCompactString(),
      port: endpointInput.readUInt16(),
    };
    endpointInput.readTaggedFields();
    return endpoint;
  });
  decoder.readTaggedFields();
  decoder.expectEnd('EndQuorumEpoch v1 request');
  return { clusterId, topics, leaderEndpoints };
}

export const encodeEndQuorumEpochResponse = encodeBeginQuorumEpochResponse;

export function decodeEndQuorumEpochResponse(bytes: Uint8Array): KafkaEndQuorumEpochResponse {
  return decodeQuorumEpochResponse(bytes, 'EndQuorumEpoch');
}

function uuidBytes(value: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError('Kafka voter directory ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytes(16)).toString('base64url');
}
