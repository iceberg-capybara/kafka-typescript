import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';
import type { KafkaShareTopicPartitions } from './share.js';

export type KafkaShareGroupRecordKey =
  | { readonly type: 'share-group-member-metadata'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'share-group-metadata'; readonly groupId: string }
  | { readonly type: 'share-group-target-assignment-metadata'; readonly groupId: string }
  | { readonly type: 'share-group-target-assignment'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'share-group-current-assignment'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'share-group-state-partition-metadata'; readonly groupId: string };

export type KafkaShareGroupRecordValue =
  | {
    readonly type: 'share-group-member-metadata';
    readonly rackId: string | null;
    readonly clientId: string;
    readonly clientHost: string;
    readonly subscribedTopicNames: readonly string[];
  }
  | { readonly type: 'share-group-metadata'; readonly groupEpoch: number; readonly metadataHash: bigint }
  | {
    readonly type: 'share-group-target-assignment-metadata';
    readonly assignmentEpoch: number;
    readonly assignmentTimestamp: bigint;
  }
  | { readonly type: 'share-group-target-assignment'; readonly partitions: readonly KafkaShareTopicPartitions[] }
  | {
    readonly type: 'share-group-current-assignment';
    readonly memberEpoch: number;
    readonly previousMemberEpoch: number;
    readonly state: number;
    readonly assignedPartitions: readonly KafkaShareTopicPartitions[];
  }
  | {
    readonly type: 'share-group-state-partition-metadata';
    readonly initializingTopics: readonly KafkaShareGroupStateTopicPartitions[];
    readonly initializedTopics: readonly KafkaShareGroupStateTopicPartitions[];
    readonly deletingTopics: readonly KafkaShareGroupStateTopic[];
  };

export interface KafkaShareGroupStateTopic {
  readonly topicId: string;
  readonly topicName: string;
}

export interface KafkaShareGroupStateTopicPartitions extends KafkaShareGroupStateTopic {
  readonly partitions: readonly number[];
}

const recordTypeByKey = {
  'share-group-member-metadata': 10,
  'share-group-metadata': 11,
  'share-group-target-assignment-metadata': 12,
  'share-group-target-assignment': 13,
  'share-group-current-assignment': 14,
  'share-group-state-partition-metadata': 15,
} as const;

const supportedRecordTypes = new Set<number>(Object.values(recordTypeByKey));

export function encodeShareGroupRecordKey(key: KafkaShareGroupRecordKey): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(recordTypeByKey[key.type]).writeString(key.groupId);
  if ('memberId' in key) {
    encoder.writeString(key.memberId);
  }
  return encoder.toUint8Array();
}

export function decodeShareGroupRecordKey(
  recordType: number,
  body: Uint8Array,
): KafkaShareGroupRecordKey | null {
  if (!supportedRecordTypes.has(recordType)) {
    return null;
  }
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  let key: KafkaShareGroupRecordKey;
  switch (recordType) {
    case 10:
      key = { type: 'share-group-member-metadata', groupId, memberId: decoder.readString() };
      break;
    case 11:
      key = { type: 'share-group-metadata', groupId };
      break;
    case 12:
      key = { type: 'share-group-target-assignment-metadata', groupId };
      break;
    case 13:
      key = { type: 'share-group-target-assignment', groupId, memberId: decoder.readString() };
      break;
    case 14:
      key = { type: 'share-group-current-assignment', groupId, memberId: decoder.readString() };
      break;
    case 15:
      key = { type: 'share-group-state-partition-metadata', groupId };
      break;
    default:
      return null;
  }
  decoder.expectEnd(`Kafka ${key.type} key`);
  if (groupId.length === 0 || ('memberId' in key && key.memberId.length === 0)) {
    throw new KafkaProtocolError(`Kafka ${key.type} key contains an empty identifier`);
  }
  return key;
}

export function encodeShareGroupRecordValue(value: KafkaShareGroupRecordValue): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(0);
  switch (value.type) {
    case 'share-group-member-metadata':
      return encoder.writeCompactNullableString(value.rackId)
        .writeCompactString(value.clientId)
        .writeCompactString(value.clientHost)
        .writeCompactArray(value.subscribedTopicNames, (topic, output) => output.writeCompactString(topic))
        .writeTaggedFields()
        .toUint8Array();
    case 'share-group-metadata':
      return encoder.writeInt32(value.groupEpoch)
        .writeInt64(value.metadataHash)
        .writeTaggedFields()
        .toUint8Array();
    case 'share-group-target-assignment-metadata': {
      const tags = value.assignmentTimestamp === 0n
        ? new Map<number, Uint8Array>()
        : new Map([[0, new KafkaEncoder().writeInt64(value.assignmentTimestamp).toUint8Array()]]);
      return encoder.writeInt32(value.assignmentEpoch).writeTaggedFields(tags).toUint8Array();
    }
    case 'share-group-target-assignment':
      writeTopicPartitions(encoder, value.partitions);
      return encoder.writeTaggedFields().toUint8Array();
    case 'share-group-current-assignment':
      encoder.writeInt32(value.memberEpoch)
        .writeInt32(value.previousMemberEpoch)
        .writeInt8(value.state);
      writeTopicPartitions(encoder, value.assignedPartitions);
      return encoder.writeTaggedFields().toUint8Array();
    case 'share-group-state-partition-metadata':
      writeStateTopicPartitions(encoder, value.initializingTopics);
      writeStateTopicPartitions(encoder, value.initializedTopics);
      encoder.writeCompactArray(value.deletingTopics, (topic, output) => {
        output.writeRawBytes(uuidBytes(topic.topicId))
          .writeCompactString(topic.topicName)
          .writeTaggedFields();
      });
      return encoder.writeTaggedFields().toUint8Array();
  }
}

export function decodeShareGroupRecordValue(
  key: KafkaShareGroupRecordKey,
  bytes: Uint8Array,
): KafkaShareGroupRecordValue {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka ${key.type} value version ${version} is not supported`);
  }
  switch (key.type) {
    case 'share-group-member-metadata': {
      const rackId = decoder.readCompactNullableString();
      const clientId = decoder.readCompactString();
      const clientHost = decoder.readCompactString();
      const subscribedTopicNames = decoder.readCompactArray((input) => input.readCompactString());
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka share group member metadata value');
      return { type: key.type, rackId, clientId, clientHost, subscribedTopicNames };
    }
    case 'share-group-metadata': {
      const groupEpoch = decoder.readInt32();
      const metadataHash = decoder.readInt64();
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka share group metadata value');
      return { type: key.type, groupEpoch, metadataHash };
    }
    case 'share-group-target-assignment-metadata': {
      const assignmentEpoch = decoder.readInt32();
      const tags = decoder.readTaggedFields();
      let assignmentTimestamp = 0n;
      const timestampTag = tags.get(0);
      if (timestampTag !== undefined) {
        const tagDecoder = new KafkaDecoder(timestampTag);
        assignmentTimestamp = tagDecoder.readInt64();
        tagDecoder.expectEnd('Kafka share group assignment timestamp tag');
      }
      decoder.expectEnd('Kafka share group target assignment metadata value');
      return { type: key.type, assignmentEpoch, assignmentTimestamp };
    }
    case 'share-group-target-assignment': {
      const partitions = readTopicPartitions(decoder);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka share group target assignment value');
      return { type: key.type, partitions };
    }
    case 'share-group-current-assignment': {
      const memberEpoch = decoder.readInt32();
      const previousMemberEpoch = decoder.readInt32();
      const state = decoder.readInt8();
      const assignedPartitions = readTopicPartitions(decoder);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka share group current assignment value');
      return { type: key.type, memberEpoch, previousMemberEpoch, state, assignedPartitions };
    }
    case 'share-group-state-partition-metadata': {
      const initializingTopics = readStateTopicPartitions(decoder);
      const initializedTopics = readStateTopicPartitions(decoder);
      const deletingTopics = decoder.readCompactArray((input) => {
        const topic = {
          topicId: uuidString(input.readRawBytesView(16)),
          topicName: input.readCompactString(),
        };
        input.readTaggedFields();
        return topic;
      });
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka share group state partition metadata value');
      return { type: key.type, initializingTopics, initializedTopics, deletingTopics };
    }
  }
}

function writeStateTopicPartitions(
  encoder: KafkaEncoder,
  topics: readonly KafkaShareGroupStateTopicPartitions[],
): void {
  encoder.writeCompactArray(topics, (topic, output) => {
    output.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactString(topic.topicName)
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition);
      })
      .writeTaggedFields();
  });
}

function readStateTopicPartitions(decoder: KafkaDecoder): KafkaShareGroupStateTopicPartitions[] {
  return decoder.readCompactArray((input) => {
    const topicId = uuidString(input.readRawBytesView(16));
    const topicName = input.readCompactString();
    const partitions = input.readCompactArray((partition) => partition.readInt32());
    input.readTaggedFields();
    return { topicId, topicName, partitions };
  });
}

function writeTopicPartitions(encoder: KafkaEncoder, topics: readonly KafkaShareTopicPartitions[]): void {
  encoder.writeCompactArray(topics, (topic, output) => {
    output.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => partitionOutput.writeInt32(partition));
  });
}

function readTopicPartitions(decoder: KafkaDecoder): KafkaShareTopicPartitions[] {
  return decoder.readCompactArray((input) => ({
    topicId: uuidString(input.readRawBytesView(16)),
    partitions: input.readCompactArray((partition) => partition.readInt32()),
  }));
}

function uuidBytes(value: string): Uint8Array {
  return encodeKafkaUuid(value, 'Kafka share group record topic ID');
}

function uuidString(value: Uint8Array): string {
  return decodeKafkaUuid(value, 'Kafka share group record topic ID');
}
