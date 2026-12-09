import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import type {
  KafkaStreamsGroupCopartitionGroup,
  KafkaStreamsGroupKeyValue,
  KafkaStreamsGroupSubtopology,
  KafkaStreamsGroupTaskIds,
  KafkaStreamsGroupTopology,
  KafkaStreamsGroupTopicInfo,
} from './streams-group.js';

export type KafkaStreamsGroupRecordKey =
  | { readonly type: 'streams-group-metadata'; readonly groupId: string }
  | { readonly type: 'streams-group-member-metadata'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'streams-group-target-assignment-metadata'; readonly groupId: string }
  | { readonly type: 'streams-group-target-assignment'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'streams-group-current-assignment'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'streams-group-topology'; readonly groupId: string };

export interface KafkaStreamsGroupRecordTaskIds extends KafkaStreamsGroupTaskIds {
  readonly assignmentEpochs?: readonly number[] | null;
}

export interface KafkaStreamsGroupMemberMetadataRecord extends Extract<
  KafkaStreamsGroupRecordKey,
  { readonly type: 'streams-group-member-metadata' }
> {
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly clientId: string;
  readonly clientHost: string;
  readonly rebalanceTimeoutMs: number;
  readonly topologyEpoch: number;
  readonly processId: string;
  readonly userEndpoint: { readonly host: string; readonly port: number } | null;
  readonly clientTags: readonly KafkaStreamsGroupKeyValue[];
}

export type KafkaStreamsGroupRecordValue =
  | {
    readonly type: 'streams-group-metadata';
    readonly groupEpoch: number;
    readonly metadataHash: bigint;
    readonly validatedTopologyEpoch: number;
    readonly lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[] | null;
    readonly storedDescriptionTopologyEpoch: number;
    readonly failedDescriptionTopologyEpoch: number;
  }
  | KafkaStreamsGroupMemberMetadataRecord
  | {
    readonly type: 'streams-group-target-assignment-metadata';
    readonly assignmentEpoch: number;
    readonly assignmentTimestamp: bigint;
  }
  | {
    readonly type: 'streams-group-target-assignment';
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }
  | {
    readonly type: 'streams-group-current-assignment';
    readonly memberEpoch: number;
    readonly previousMemberEpoch: number;
    readonly state: number;
    readonly activeTasks: readonly KafkaStreamsGroupRecordTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupRecordTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupRecordTaskIds[];
    readonly activeTasksPendingRevocation: readonly KafkaStreamsGroupRecordTaskIds[];
    readonly standbyTasksPendingRevocation: readonly KafkaStreamsGroupRecordTaskIds[];
    readonly warmupTasksPendingRevocation: readonly KafkaStreamsGroupRecordTaskIds[];
  }
  | { readonly type: 'streams-group-topology'; readonly topology: KafkaStreamsGroupTopology };

const recordTypeByKey = {
  'streams-group-metadata': 17,
  'streams-group-member-metadata': 19,
  'streams-group-target-assignment-metadata': 20,
  'streams-group-target-assignment': 21,
  'streams-group-current-assignment': 22,
  'streams-group-topology': 23,
} as const;

const supportedRecordTypes = new Set<number>(Object.values(recordTypeByKey));

export function encodeStreamsGroupRecordKey(key: KafkaStreamsGroupRecordKey): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(recordTypeByKey[key.type]).writeString(key.groupId);
  if ('memberId' in key) {
    encoder.writeString(key.memberId);
  }
  return encoder.toUint8Array();
}

export function decodeStreamsGroupRecordKey(
  recordType: number,
  body: Uint8Array,
): KafkaStreamsGroupRecordKey | null {
  if (!supportedRecordTypes.has(recordType)) {
    return null;
  }
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  let key: KafkaStreamsGroupRecordKey;
  switch (recordType) {
    case 17:
      key = { type: 'streams-group-metadata', groupId };
      break;
    case 19:
      key = { type: 'streams-group-member-metadata', groupId, memberId: decoder.readString() };
      break;
    case 20:
      key = { type: 'streams-group-target-assignment-metadata', groupId };
      break;
    case 21:
      key = { type: 'streams-group-target-assignment', groupId, memberId: decoder.readString() };
      break;
    case 22:
      key = { type: 'streams-group-current-assignment', groupId, memberId: decoder.readString() };
      break;
    case 23:
      key = { type: 'streams-group-topology', groupId };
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

function writeKeyValue(value: KafkaStreamsGroupKeyValue, output: KafkaEncoder): void {
  output.writeCompactString(value.key)
    .writeCompactString(value.value)
    .writeTaggedFields();
}

function readKeyValue(input: KafkaDecoder): KafkaStreamsGroupKeyValue {
  const value = { key: input.readCompactString(), value: input.readCompactString() };
  input.readTaggedFields();
  return value;
}

function writeTopicInfo(value: KafkaStreamsGroupTopicInfo, output: KafkaEncoder): void {
  output.writeCompactString(value.name)
    .writeInt32(value.partitions)
    .writeInt16(value.replicationFactor)
    .writeCompactArray(value.topicConfigs, writeKeyValue)
    .writeTaggedFields();
}

function readTopicInfo(input: KafkaDecoder): KafkaStreamsGroupTopicInfo {
  const value = {
    name: input.readCompactString(),
    partitions: input.readInt32(),
    replicationFactor: input.readInt16(),
    topicConfigs: input.readCompactArray(readKeyValue),
  };
  input.readTaggedFields();
  return value;
}

function writeTaskIds(
  value: KafkaStreamsGroupTaskIds | KafkaStreamsGroupRecordTaskIds,
  output: KafkaEncoder,
  includeAssignmentEpochs: boolean,
): void {
  output.writeCompactString(value.subtopologyId)
    .writeCompactArray(value.partitions, (partition, encoder) => encoder.writeInt32(partition));
  const assignmentEpochs = 'assignmentEpochs' in value ? value.assignmentEpochs : null;
  const tags = includeAssignmentEpochs && assignmentEpochs !== null && assignmentEpochs !== undefined
    ? new Map([[0, new KafkaEncoder().writeCompactArray(assignmentEpochs,
      (epoch, encoder) => encoder.writeInt32(epoch)).toUint8Array()]])
    : new Map<number, Uint8Array>();
  output.writeTaggedFields(tags);
}

function readTaskIds(input: KafkaDecoder, includeAssignmentEpochs: boolean): KafkaStreamsGroupRecordTaskIds {
  const subtopologyId = input.readCompactString();
  const partitions = input.readCompactArray((partition) => partition.readInt32());
  const tags = input.readTaggedFields();
  let assignmentEpochs: readonly number[] | null = null;
  if (includeAssignmentEpochs) {
    const assignmentEpochsBytes = tags.get(0);
    if (assignmentEpochsBytes !== undefined) {
      const epochDecoder = new KafkaDecoder(assignmentEpochsBytes);
      assignmentEpochs = epochDecoder.readCompactArray((epoch) => epoch.readInt32(), true);
      epochDecoder.expectEnd('Kafka streams group assignment epochs tag');
    }
  }
  return {
    subtopologyId,
    partitions,
    ...(includeAssignmentEpochs ? { assignmentEpochs } : {}),
  };
}

function writeTaskIdsArray(
  values: readonly (KafkaStreamsGroupTaskIds | KafkaStreamsGroupRecordTaskIds)[],
  output: KafkaEncoder,
  includeAssignmentEpochs: boolean,
): void {
  output.writeCompactArray(values, (value, encoder) => writeTaskIds(value, encoder, includeAssignmentEpochs));
}

function readTaskIdsArray(input: KafkaDecoder, includeAssignmentEpochs: boolean): KafkaStreamsGroupRecordTaskIds[] {
  return input.readCompactArray((value) => readTaskIds(value, includeAssignmentEpochs));
}

function writeCopartitionGroup(value: KafkaStreamsGroupCopartitionGroup, output: KafkaEncoder): void {
  output.writeCompactArray(value.sourceTopics, (index, encoder) => encoder.writeInt16(index))
    .writeCompactArray(value.sourceTopicRegex, (index, encoder) => encoder.writeInt16(index))
    .writeCompactArray(value.repartitionSourceTopics, (index, encoder) => encoder.writeInt16(index))
    .writeTaggedFields();
}

function readCopartitionGroup(input: KafkaDecoder): KafkaStreamsGroupCopartitionGroup {
  const value = {
    sourceTopics: input.readCompactArray((index) => index.readInt16()),
    sourceTopicRegex: input.readCompactArray((index) => index.readInt16()),
    repartitionSourceTopics: input.readCompactArray((index) => index.readInt16()),
  };
  input.readTaggedFields();
  return value;
}

function writeSubtopology(value: KafkaStreamsGroupSubtopology, output: KafkaEncoder): void {
  output.writeCompactString(value.subtopologyId)
    .writeCompactArray(value.sourceTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.sourceTopicRegex, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.stateChangelogTopics, writeTopicInfo)
    .writeCompactArray(value.repartitionSinkTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.repartitionSourceTopics, writeTopicInfo)
    .writeCompactArray(value.copartitionGroups, writeCopartitionGroup)
    .writeTaggedFields();
}

function readSubtopology(input: KafkaDecoder): KafkaStreamsGroupSubtopology {
  const value = {
    subtopologyId: input.readCompactString(),
    sourceTopics: input.readCompactArray((topic) => topic.readCompactString()),
    sourceTopicRegex: input.readCompactArray((topic) => topic.readCompactString()),
    stateChangelogTopics: input.readCompactArray(readTopicInfo),
    repartitionSinkTopics: input.readCompactArray((topic) => topic.readCompactString()),
    repartitionSourceTopics: input.readCompactArray(readTopicInfo),
    copartitionGroups: input.readCompactArray(readCopartitionGroup),
  };
  input.readTaggedFields();
  return value;
}

function writeTopology(value: KafkaStreamsGroupTopology, output: KafkaEncoder): void {
  output.writeInt32(value.epoch)
    .writeCompactArray(value.subtopologies, writeSubtopology)
    .writeTaggedFields();
}

function readTopology(input: KafkaDecoder): KafkaStreamsGroupTopology {
  const value = {
    epoch: input.readInt32(),
    subtopologies: input.readCompactArray(readSubtopology),
  };
  input.readTaggedFields();
  return value;
}

function encodeRecordValue(value: KafkaStreamsGroupRecordValue): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(0);
  switch (value.type) {
    case 'streams-group-metadata': {
      const tags = new Map<number, Uint8Array>();
      if (value.validatedTopologyEpoch !== -1) {
        tags.set(0, new KafkaEncoder().writeInt32(value.validatedTopologyEpoch).toUint8Array());
      }
      if (value.lastAssignmentConfigs !== null) {
        tags.set(1, new KafkaEncoder().writeCompactArray(value.lastAssignmentConfigs, writeKeyValue).toUint8Array());
      }
      if (value.storedDescriptionTopologyEpoch !== -1) {
        tags.set(2, new KafkaEncoder().writeInt32(value.storedDescriptionTopologyEpoch).toUint8Array());
      }
      if (value.failedDescriptionTopologyEpoch !== -1) {
        tags.set(3, new KafkaEncoder().writeInt32(value.failedDescriptionTopologyEpoch).toUint8Array());
      }
      return encoder.writeInt32(value.groupEpoch)
        .writeInt64(value.metadataHash)
        .writeTaggedFields(tags)
        .toUint8Array();
    }
    case 'streams-group-member-metadata':
      encoder.writeCompactNullableString(value.instanceId)
        .writeCompactNullableString(value.rackId)
        .writeCompactString(value.clientId)
        .writeCompactString(value.clientHost)
        .writeInt32(value.rebalanceTimeoutMs)
        .writeInt32(value.topologyEpoch)
        .writeCompactString(value.processId);
      writeNullableEndpoint(value.userEndpoint, encoder);
      return encoder.writeCompactArray(value.clientTags, writeKeyValue)
        .writeTaggedFields()
        .toUint8Array();
    case 'streams-group-target-assignment-metadata': {
      const tags = value.assignmentTimestamp === 0n
        ? new Map<number, Uint8Array>()
        : new Map([[0, new KafkaEncoder().writeInt64(value.assignmentTimestamp).toUint8Array()]]);
      return encoder.writeInt32(value.assignmentEpoch).writeTaggedFields(tags).toUint8Array();
    }
    case 'streams-group-target-assignment':
      writeTaskIdsArray(value.activeTasks, encoder, false);
      writeTaskIdsArray(value.standbyTasks, encoder, false);
      writeTaskIdsArray(value.warmupTasks, encoder, false);
      return encoder.writeTaggedFields().toUint8Array();
    case 'streams-group-current-assignment':
      encoder.writeInt32(value.memberEpoch)
        .writeInt32(value.previousMemberEpoch)
        .writeInt8(value.state);
      writeTaskIdsArray(value.activeTasks, encoder, true);
      writeTaskIdsArray(value.standbyTasks, encoder, true);
      writeTaskIdsArray(value.warmupTasks, encoder, true);
      writeTaskIdsArray(value.activeTasksPendingRevocation, encoder, true);
      writeTaskIdsArray(value.standbyTasksPendingRevocation, encoder, true);
      writeTaskIdsArray(value.warmupTasksPendingRevocation, encoder, true);
      return encoder.writeTaggedFields().toUint8Array();
    case 'streams-group-topology':
      writeTopology(value.topology, encoder);
      return encoder.toUint8Array();
  }
}

export function encodeStreamsGroupRecordValue(value: KafkaStreamsGroupRecordValue): Uint8Array {
  return encodeRecordValue(value);
}

export function decodeStreamsGroupRecordValue(
  key: KafkaStreamsGroupRecordKey,
  bytes: Uint8Array,
): KafkaStreamsGroupRecordValue {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka ${key.type} value version ${version} is not supported`);
  }
  switch (key.type) {
    case 'streams-group-metadata': {
      const groupEpoch = decoder.readInt32();
      const metadataHash = decoder.readInt64();
      const tags = decoder.readTaggedFields();
      const validatedTopologyEpoch = readInt32Tag(tags, 0, -1, 'validated topology epoch');
      const assignmentConfigsTag = tags.get(1);
      let lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[] | null = null;
      if (assignmentConfigsTag !== undefined) {
        const tagDecoder = new KafkaDecoder(assignmentConfigsTag);
        lastAssignmentConfigs = tagDecoder.readCompactArray(readKeyValue, true);
        tagDecoder.expectEnd('Kafka streams group assignment config tag');
      }
      const storedDescriptionTopologyEpoch = readInt32Tag(tags, 2, -1, 'stored topology description epoch');
      const failedDescriptionTopologyEpoch = readInt32Tag(tags, 3, -1, 'failed topology description epoch');
      decoder.expectEnd('Kafka streams group metadata value');
      return {
        type: key.type,
        groupEpoch,
        metadataHash,
        validatedTopologyEpoch,
        lastAssignmentConfigs,
        storedDescriptionTopologyEpoch,
        failedDescriptionTopologyEpoch,
      };
    }
    case 'streams-group-member-metadata': {
      const instanceId = decoder.readCompactNullableString();
      const rackId = decoder.readCompactNullableString();
      const clientId = decoder.readCompactString();
      const clientHost = decoder.readCompactString();
      const rebalanceTimeoutMs = decoder.readInt32();
      const topologyEpoch = decoder.readInt32();
      const processId = decoder.readCompactString();
      const userEndpoint = readNullableEndpoint(decoder);
      const clientTags = decoder.readCompactArray(readKeyValue);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka streams group member metadata value');
      return {
        ...key,
        instanceId,
        rackId,
        clientId,
        clientHost,
        rebalanceTimeoutMs,
        topologyEpoch,
        processId,
        userEndpoint,
        clientTags,
      };
    }
    case 'streams-group-target-assignment-metadata': {
      const assignmentEpoch = decoder.readInt32();
      const tags = decoder.readTaggedFields();
      const assignmentTimestamp = readInt64Tag(tags, 0, 0n, 'assignment timestamp');
      decoder.expectEnd('Kafka streams group target assignment metadata value');
      return { type: key.type, assignmentEpoch, assignmentTimestamp };
    }
    case 'streams-group-target-assignment': {
      const activeTasks = readTaskIdsArray(decoder, false);
      const standbyTasks = readTaskIdsArray(decoder, false);
      const warmupTasks = readTaskIdsArray(decoder, false);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka streams group target assignment value');
      return { type: key.type, activeTasks, standbyTasks, warmupTasks };
    }
    case 'streams-group-current-assignment': {
      const memberEpoch = decoder.readInt32();
      const previousMemberEpoch = decoder.readInt32();
      const state = decoder.readInt8();
      const activeTasks = readTaskIdsArray(decoder, true);
      const standbyTasks = readTaskIdsArray(decoder, true);
      const warmupTasks = readTaskIdsArray(decoder, true);
      const activeTasksPendingRevocation = readTaskIdsArray(decoder, true);
      const standbyTasksPendingRevocation = readTaskIdsArray(decoder, true);
      const warmupTasksPendingRevocation = readTaskIdsArray(decoder, true);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka streams group current assignment value');
      return {
        type: key.type,
        memberEpoch,
        previousMemberEpoch,
        state,
        activeTasks,
        standbyTasks,
        warmupTasks,
        activeTasksPendingRevocation,
        standbyTasksPendingRevocation,
        warmupTasksPendingRevocation,
      };
    }
    case 'streams-group-topology': {
      const topology = readTopology(decoder);
      decoder.expectEnd('Kafka streams group topology value');
      return { type: key.type, topology };
    }
  }
}

function writeNullableEndpoint(
  value: { readonly host: string; readonly port: number } | null,
  output: KafkaEncoder,
): void {
  if (value === null) {
    output.writeInt8(-1);
  } else {
    output.writeInt8(1)
      .writeCompactString(value.host)
      .writeUInt16(value.port)
      .writeTaggedFields();
  }
}

function readNullableEndpoint(
  input: KafkaDecoder,
): { readonly host: string; readonly port: number } | null {
  const present = input.readInt8();
  if (present === -1) {
    return null;
  }
  if (present !== 1) {
    throw new KafkaProtocolError('Kafka streams group endpoint has an invalid presence value');
  }
  const endpoint = { host: input.readCompactString(), port: input.readUInt16() };
  input.readTaggedFields();
  return endpoint;
}

function readInt32Tag(tags: Map<number, Uint8Array>, id: number, fallback: number, label: string): number {
  const bytes = tags.get(id);
  if (bytes === undefined) {
    return fallback;
  }
  const decoder = new KafkaDecoder(bytes);
  const value = decoder.readInt32();
  decoder.expectEnd(`Kafka streams group ${label} tag`);
  return value;
}

function readInt64Tag(tags: Map<number, Uint8Array>, id: number, fallback: bigint, label: string): bigint {
  const bytes = tags.get(id);
  if (bytes === undefined) {
    return fallback;
  }
  const decoder = new KafkaDecoder(bytes);
  const value = decoder.readInt64();
  decoder.expectEnd(`Kafka streams group ${label} tag`);
  return value;
}
