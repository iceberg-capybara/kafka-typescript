import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const shareGroupHeartbeatApiKey = 76;
export const shareGroupDescribeApiKey = 77;
export const shareFetchApiKey = 78;
export const shareAcknowledgeApiKey = 79;

export type KafkaShareAcknowledgeType = 0 | 1 | 2 | 3 | 4;

export interface KafkaShareTopicPartitions {
  readonly topicId: string;
  readonly partitions: readonly number[];
}

export interface KafkaShareGroupHeartbeatRequest {
  readonly groupId: string;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly rackId: string | null;
  readonly subscribedTopicNames: readonly string[] | null;
}

export interface KafkaShareGroupHeartbeatResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly memberId: string | null;
  readonly memberEpoch: number;
  readonly heartbeatIntervalMs: number;
  readonly assignment: readonly KafkaShareTopicPartitions[] | null;
}

export interface KafkaShareGroupDescribeRequest {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}

export interface KafkaShareGroupAssignment {
  readonly topicPartitions: readonly (KafkaShareTopicPartitions & { readonly topicName: string })[];
}

export interface KafkaDescribedShareGroupMember {
  readonly memberId: string;
  readonly rackId: string | null;
  readonly memberEpoch: number;
  readonly clientId: string;
  readonly clientHost: string;
  readonly subscribedTopicNames: readonly string[];
  readonly assignment: KafkaShareGroupAssignment;
}

export interface KafkaDescribedShareGroup {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly groupId: string;
  readonly groupState: string;
  readonly groupEpoch: number;
  readonly assignmentEpoch: number;
  readonly assignorName: string;
  readonly members: readonly KafkaDescribedShareGroupMember[];
  readonly authorizedOperations: number;
}

export interface KafkaShareGroupDescribeResponse {
  readonly throttleTimeMs: number;
  readonly groups: readonly KafkaDescribedShareGroup[];
}

export interface KafkaShareAcknowledgementBatch {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly acknowledgeTypes: readonly KafkaShareAcknowledgeType[];
}

export interface KafkaShareFetchPartition {
  readonly partitionIndex: number;
  readonly partitionMaxBytes?: number;
  readonly acknowledgementBatches: readonly KafkaShareAcknowledgementBatch[];
}

export interface KafkaShareFetchTopic {
  readonly topicId: string;
  readonly partitions: readonly KafkaShareFetchPartition[];
}

export interface KafkaShareForgottenTopic {
  readonly topicId: string;
  readonly partitions: readonly number[];
}

export interface KafkaShareFetchRequest {
  readonly groupId: string | null;
  readonly memberId: string | null;
  readonly shareSessionEpoch: number;
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly maxRecords: number;
  readonly batchSize: number;
  readonly shareAcquireMode?: number;
  readonly isRenewAck?: boolean;
  readonly topics: readonly KafkaShareFetchTopic[];
  readonly forgottenTopicsData: readonly KafkaShareForgottenTopic[];
}

export interface KafkaShareAcquiredRecords {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly deliveryCount: number;
}

export interface KafkaShareLeader {
  readonly leaderId: number;
  readonly leaderEpoch: number;
}

export interface KafkaShareNodeEndpoint {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
  readonly rack: string | null;
}

export interface KafkaShareFetchPartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly acknowledgeErrorCode: number;
  readonly acknowledgeErrorMessage: string | null;
  readonly currentLeader: KafkaShareLeader;
  readonly records: Uint8Array;
  readonly acquiredRecords: readonly KafkaShareAcquiredRecords[];
}

export interface KafkaShareFetchTopicResponse {
  readonly topicId: string;
  readonly partitions: readonly KafkaShareFetchPartitionResponse[];
}

export interface KafkaShareFetchResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly acquisitionLockTimeoutMs: number;
  readonly responses: readonly KafkaShareFetchTopicResponse[];
  readonly nodeEndpoints: readonly KafkaShareNodeEndpoint[];
}

export interface KafkaShareAcknowledgePartition {
  readonly partitionIndex: number;
  readonly acknowledgementBatches: readonly KafkaShareAcknowledgementBatch[];
}

export interface KafkaShareAcknowledgeTopic {
  readonly topicId: string;
  readonly partitions: readonly KafkaShareAcknowledgePartition[];
}

export interface KafkaShareAcknowledgeRequest {
  readonly groupId: string | null;
  readonly memberId: string | null;
  readonly shareSessionEpoch: number;
  readonly isRenewAck?: boolean;
  readonly topics: readonly KafkaShareAcknowledgeTopic[];
}

export interface KafkaShareAcknowledgePartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly currentLeader: KafkaShareLeader;
}

export interface KafkaShareAcknowledgeTopicResponse {
  readonly topicId: string;
  readonly partitions: readonly KafkaShareAcknowledgePartitionResponse[];
}

export interface KafkaShareAcknowledgeResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly acquisitionLockTimeoutMs: number;
  readonly responses: readonly KafkaShareAcknowledgeTopicResponse[];
  readonly nodeEndpoints: readonly KafkaShareNodeEndpoint[];
}

export function encodeShareGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaShareGroupHeartbeatRequest,
): Uint8Array {
  assertShareGroupVersion('ShareGroupHeartbeat', apiVersion);
  return new KafkaEncoder()
    .writeCompactString(request.groupId)
    .writeCompactString(request.memberId)
    .writeInt32(request.memberEpoch)
    .writeCompactNullableString(request.rackId)
    .writeCompactNullableArray(request.subscribedTopicNames, (topic, output) => {
      output.writeCompactString(topic);
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeShareGroupHeartbeatRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareGroupHeartbeatRequest {
  assertShareGroupVersion('ShareGroupHeartbeat', apiVersion);
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactString();
  const memberId = decoder.readCompactString();
  const memberEpoch = decoder.readInt32();
  const rackId = decoder.readCompactNullableString();
  const subscribedTopicNames = decoder.readCompactArray((input) => input.readCompactString(), true);
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareGroupHeartbeat v${apiVersion} request`);
  return { groupId, memberId, memberEpoch, rackId, subscribedTopicNames };
}

export function encodeShareGroupHeartbeatResponse(
  apiVersion: number,
  response: KafkaShareGroupHeartbeatResponse,
): Uint8Array {
  assertShareGroupVersion('ShareGroupHeartbeat', apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactNullableString(response.memberId)
    .writeInt32(response.memberEpoch)
    .writeInt32(response.heartbeatIntervalMs);
  if (response.assignment === null) {
    encoder.writeInt8(-1);
  } else {
    encoder.writeInt8(1)
      .writeCompactArray(response.assignment, writeShareTopicPartitions)
      .writeTaggedFields();
  }
  return encoder.writeTaggedFields().toUint8Array();
}

export function decodeShareGroupHeartbeatResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareGroupHeartbeatResponse {
  assertShareGroupVersion('ShareGroupHeartbeat', apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const memberId = decoder.readCompactNullableString();
  const memberEpoch = decoder.readInt32();
  const heartbeatIntervalMs = decoder.readInt32();
  const assignmentPresence = decoder.readInt8();
  let assignment: KafkaShareTopicPartitions[] | null;
  if (assignmentPresence === -1) {
    assignment = null;
  } else if (assignmentPresence === 1) {
    assignment = readRequiredArray(decoder.readCompactArray(readShareTopicPartitions), 'assignment');
    decoder.readTaggedFields();
  } else {
    throw new KafkaProtocolError('ShareGroupHeartbeat response has an invalid assignment presence value');
  }
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareGroupHeartbeat v${apiVersion} response`);
  if (throttleTimeMs < 0 || heartbeatIntervalMs < 0) {
    throw new KafkaProtocolError('ShareGroupHeartbeat response has a negative throttle or heartbeat interval');
  }
  return {
    throttleTimeMs,
    errorCode,
    errorMessage,
    memberId,
    memberEpoch,
    heartbeatIntervalMs,
    assignment,
  };
}

export function encodeShareGroupDescribeRequest(
  apiVersion: number,
  request: KafkaShareGroupDescribeRequest,
): Uint8Array {
  assertShareGroupVersion('ShareGroupDescribe', apiVersion);
  return new KafkaEncoder()
    .writeCompactArray(request.groupIds, (groupId, output) => output.writeCompactString(groupId))
    .writeBoolean(request.includeAuthorizedOperations ?? false)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeShareGroupDescribeRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareGroupDescribeRequest {
  assertShareGroupVersion('ShareGroupDescribe', apiVersion);
  const decoder = new KafkaDecoder(body);
  const groupIds = readRequiredArray(
    decoder.readCompactArray((input) => input.readCompactString()),
    'group list',
  );
  const includeAuthorizedOperations = decoder.readBoolean();
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareGroupDescribe v${apiVersion} request`);
  return { groupIds, includeAuthorizedOperations };
}

export function encodeShareGroupDescribeResponse(
  apiVersion: number,
  response: KafkaShareGroupDescribeResponse,
): Uint8Array {
  assertShareGroupVersion('ShareGroupDescribe', apiVersion);
  const writeAssignment = (assignment: KafkaShareGroupAssignment, output: KafkaEncoder): void => {
    output.writeCompactArray(assignment.topicPartitions, (topic, topicOutput) => {
      topicOutput.writeRawBytes(uuidBytes(topic.topicId))
        .writeCompactString(topic.topicName)
        .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition);
        })
        .writeTaggedFields();
    }).writeTaggedFields();
  };
  const writeMember = (member: KafkaDescribedShareGroupMember, output: KafkaEncoder): void => {
    output.writeCompactString(member.memberId)
      .writeCompactNullableString(member.rackId)
      .writeInt32(member.memberEpoch)
      .writeCompactString(member.clientId)
      .writeCompactString(member.clientHost)
      .writeCompactArray(member.subscribedTopicNames, (topic, topicOutput) => {
        topicOutput.writeCompactString(topic);
      });
    writeAssignment(member.assignment, output);
    output.writeTaggedFields();
  };
  const writeGroup = (group: KafkaDescribedShareGroup, output: KafkaEncoder): void => {
    output.writeInt16(group.errorCode)
      .writeCompactNullableString(group.errorMessage)
      .writeCompactString(group.groupId)
      .writeCompactString(group.groupState)
      .writeInt32(group.groupEpoch)
      .writeInt32(group.assignmentEpoch)
      .writeCompactString(group.assignorName)
      .writeCompactArray(group.members, writeMember)
      .writeInt32(group.authorizedOperations)
      .writeTaggedFields();
  };
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeCompactArray(response.groups, writeGroup)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeShareGroupDescribeResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareGroupDescribeResponse {
  assertShareGroupVersion('ShareGroupDescribe', apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const groups = readRequiredArray(decoder.readCompactArray((input) => {
    const errorCode = input.readInt16();
    const errorMessage = input.readCompactNullableString();
    const groupId = input.readCompactString();
    const groupState = input.readCompactString();
    const groupEpoch = input.readInt32();
    const assignmentEpoch = input.readInt32();
    const assignorName = input.readCompactString();
    const members = readRequiredArray(input.readCompactArray((member) => {
      const memberId = member.readCompactString();
      const rackId = member.readCompactNullableString();
      const memberEpoch = member.readInt32();
      const clientId = member.readCompactString();
      const clientHost = member.readCompactString();
      const subscribedTopicNames = readRequiredArray(
        member.readCompactArray((topic) => topic.readCompactString()),
        'subscription list',
      );
      const assignment = readShareGroupAssignment(member);
      member.readTaggedFields();
      return { memberId, rackId, memberEpoch, clientId, clientHost, subscribedTopicNames, assignment };
    }), 'member list');
    const authorizedOperations = input.readInt32();
    input.readTaggedFields();
    return {
      errorCode,
      errorMessage,
      groupId,
      groupState,
      groupEpoch,
      assignmentEpoch,
      assignorName,
      members,
      authorizedOperations,
    };
  }), 'group list');
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareGroupDescribe v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('ShareGroupDescribe response has a negative throttle time');
  }
  return { throttleTimeMs, groups };
}

export function encodeShareFetchRequest(apiVersion: number, request: KafkaShareFetchRequest): Uint8Array {
  assertShareFetchVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeCompactNullableString(request.groupId)
    .writeCompactNullableString(request.memberId)
    .writeInt32(request.shareSessionEpoch)
    .writeInt32(request.maxWaitMs)
    .writeInt32(request.minBytes)
    .writeInt32(request.maxBytes);
  if (apiVersion >= 1) {
    encoder.writeInt32(request.maxRecords).writeInt32(request.batchSize);
  }
  if (apiVersion >= 2) {
    encoder.writeInt8(request.shareAcquireMode ?? 0).writeBoolean(request.isRenewAck ?? false);
  }
  encoder.writeCompactArray(request.topics, (topic, topicOutput) => {
    topicOutput.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partitionIndex);
        if (apiVersion === 0) {
          partitionOutput.writeInt32(partition.partitionMaxBytes ?? 0);
        }
        writeAcknowledgementBatches(partition.acknowledgementBatches, partitionOutput);
        partitionOutput.writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeCompactArray(request.forgottenTopicsData, (topic, output) => {
    output.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition);
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeShareFetchRequest(apiVersion: number, body: Uint8Array): KafkaShareFetchRequest {
  assertShareFetchVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactNullableString();
  const memberId = decoder.readCompactNullableString();
  const shareSessionEpoch = decoder.readInt32();
  const maxWaitMs = decoder.readInt32();
  const minBytes = decoder.readInt32();
  const maxBytes = decoder.readInt32();
  const maxRecords = apiVersion >= 1 ? decoder.readInt32() : 0x7fff_ffff;
  const batchSize = apiVersion >= 1 ? decoder.readInt32() : 0;
  const shareAcquireMode = apiVersion >= 2 ? decoder.readInt8() : undefined;
  const isRenewAck = apiVersion >= 2 ? decoder.readBoolean() : undefined;
  const topics = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = uuidString(input.readRawBytesView(16));
    const partitions = readRequiredArray(input.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const partitionMaxBytes = apiVersion === 0 ? partitionInput.readInt32() : undefined;
      const acknowledgementBatches = readAcknowledgementBatches(partitionInput);
      partitionInput.readTaggedFields();
      return {
        partitionIndex,
        ...(partitionMaxBytes === undefined ? {} : { partitionMaxBytes }),
        acknowledgementBatches,
      };
    }), 'partition list');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'topic list');
  const forgottenTopicsData = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = uuidString(input.readRawBytesView(16));
    const partitions = readRequiredArray(input.readCompactArray((partition) => partition.readInt32()), 'forgotten partition list');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'forgotten topic list');
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareFetch v${apiVersion} request`);
  return {
    groupId,
    memberId,
    shareSessionEpoch,
    maxWaitMs,
    minBytes,
    maxBytes,
    maxRecords,
    batchSize,
    ...(shareAcquireMode === undefined ? {} : { shareAcquireMode }),
    ...(isRenewAck === undefined ? {} : { isRenewAck }),
    topics,
    forgottenTopicsData,
  };
}

export function encodeShareFetchResponse(apiVersion: number, response: KafkaShareFetchResponse): Uint8Array {
  assertShareFetchVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage);
  if (apiVersion >= 1) {
    encoder.writeInt32(response.acquisitionLockTimeoutMs);
  }
  encoder.writeCompactArray(response.responses, (topic, topicOutput) => {
    topicOutput.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeCompactNullableString(partition.errorMessage)
          .writeInt16(partition.acknowledgeErrorCode)
          .writeCompactNullableString(partition.acknowledgeErrorMessage);
        writeShareLeader(partition.currentLeader, partitionOutput);
        partitionOutput.writeCompactBytes(partition.records)
          .writeCompactArray(partition.acquiredRecords, (record, recordOutput) => {
            recordOutput.writeInt64(record.firstOffset)
              .writeInt64(record.lastOffset)
              .writeInt16(record.deliveryCount)
              .writeTaggedFields();
          })
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeCompactArray(response.nodeEndpoints, writeShareNodeEndpoint)
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeShareFetchResponse(apiVersion: number, body: Uint8Array): KafkaShareFetchResponse {
  assertShareFetchVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const acquisitionLockTimeoutMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const responses = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = uuidString(input.readRawBytesView(16));
    const partitions = readRequiredArray(input.readCompactArray((partition) => {
      const partitionIndex = partition.readInt32();
      const partitionErrorCode = partition.readInt16();
      const partitionErrorMessage = partition.readCompactNullableString();
      const acknowledgeErrorCode = partition.readInt16();
      const acknowledgeErrorMessage = partition.readCompactNullableString();
      const currentLeader = readShareLeader(partition);
      const records = partition.readCompactBytes();
      const acquiredRecords = readRequiredArray(partition.readCompactArray((record) => {
        const result = {
          firstOffset: record.readInt64(),
          lastOffset: record.readInt64(),
          deliveryCount: record.readInt16(),
        };
        record.readTaggedFields();
        return result;
      }), 'acquired record list');
      partition.readTaggedFields();
      return {
        partitionIndex,
        errorCode: partitionErrorCode,
        errorMessage: partitionErrorMessage,
        acknowledgeErrorCode,
        acknowledgeErrorMessage,
        currentLeader,
        records,
        acquiredRecords,
      };
    }), 'partition response list');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'topic response list');
  const nodeEndpoints = readRequiredArray(decoder.readCompactArray(readShareNodeEndpoint), 'node endpoint list');
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareFetch v${apiVersion} response`);
  if (throttleTimeMs < 0 || acquisitionLockTimeoutMs < 0) {
    throw new KafkaProtocolError('ShareFetch response has a negative throttle or acquisition lock timeout');
  }
  return { throttleTimeMs, errorCode, errorMessage, acquisitionLockTimeoutMs, responses, nodeEndpoints };
}

export function encodeShareAcknowledgeRequest(
  apiVersion: number,
  request: KafkaShareAcknowledgeRequest,
): Uint8Array {
  assertShareFetchVersion(apiVersion, 'ShareAcknowledge');
  const encoder = new KafkaEncoder()
    .writeCompactNullableString(request.groupId)
    .writeCompactNullableString(request.memberId)
    .writeInt32(request.shareSessionEpoch);
  if (apiVersion >= 2) {
    encoder.writeBoolean(request.isRenewAck ?? false);
  }
  encoder.writeCompactArray(request.topics, writeShareAcknowledgeTopic).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeShareAcknowledgeRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareAcknowledgeRequest {
  assertShareFetchVersion(apiVersion, 'ShareAcknowledge');
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactNullableString();
  const memberId = decoder.readCompactNullableString();
  const shareSessionEpoch = decoder.readInt32();
  const isRenewAck = apiVersion >= 2 ? decoder.readBoolean() : undefined;
  const topics = readRequiredArray(decoder.readCompactArray(readShareAcknowledgeTopic), 'topic list');
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareAcknowledge v${apiVersion} request`);
  return {
    groupId,
    memberId,
    shareSessionEpoch,
    ...(isRenewAck === undefined ? {} : { isRenewAck }),
    topics,
  };
}

export function encodeShareAcknowledgeResponse(
  apiVersion: number,
  response: KafkaShareAcknowledgeResponse,
): Uint8Array {
  assertShareFetchVersion(apiVersion, 'ShareAcknowledge');
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage);
  if (apiVersion >= 2) {
    encoder.writeInt32(response.acquisitionLockTimeoutMs);
  }
  encoder.writeCompactArray(response.responses, (topic, topicOutput) => {
    topicOutput.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeCompactNullableString(partition.errorMessage);
        writeShareLeader(partition.currentLeader, partitionOutput);
        partitionOutput.writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeCompactArray(response.nodeEndpoints, writeShareNodeEndpoint)
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeShareAcknowledgeResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareAcknowledgeResponse {
  assertShareFetchVersion(apiVersion, 'ShareAcknowledge');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const acquisitionLockTimeoutMs = apiVersion >= 2 ? decoder.readInt32() : 0;
  const responses = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = uuidString(input.readRawBytesView(16));
    const partitions = readRequiredArray(input.readCompactArray((partition) => {
      const partitionIndex = partition.readInt32();
      const errorCode = partition.readInt16();
      const errorMessage = partition.readCompactNullableString();
      const currentLeader = readShareLeader(partition);
      partition.readTaggedFields();
      return { partitionIndex, errorCode, errorMessage, currentLeader };
    }), 'partition response list');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'topic response list');
  const nodeEndpoints = readRequiredArray(decoder.readCompactArray(readShareNodeEndpoint), 'node endpoint list');
  decoder.readTaggedFields();
  decoder.expectEnd(`ShareAcknowledge v${apiVersion} response`);
  if (throttleTimeMs < 0 || acquisitionLockTimeoutMs < 0) {
    throw new KafkaProtocolError('ShareAcknowledge response has a negative throttle or acquisition lock timeout');
  }
  return { throttleTimeMs, errorCode, errorMessage, acquisitionLockTimeoutMs, responses, nodeEndpoints };
}

function writeShareAcknowledgeTopic(topic: KafkaShareAcknowledgeTopic, output: KafkaEncoder): void {
  output.writeRawBytes(uuidBytes(topic.topicId))
    .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex);
      writeAcknowledgementBatches(partition.acknowledgementBatches, partitionOutput);
      partitionOutput.writeTaggedFields();
    })
    .writeTaggedFields();
}

function readShareAcknowledgeTopic(input: KafkaDecoder): KafkaShareAcknowledgeTopic {
  const topicId = uuidString(input.readRawBytesView(16));
  const partitions = readRequiredArray(input.readCompactArray((partition) => {
    const partitionIndex = partition.readInt32();
    const acknowledgementBatches = readAcknowledgementBatches(partition);
    partition.readTaggedFields();
    return { partitionIndex, acknowledgementBatches };
  }), 'partition list');
  input.readTaggedFields();
  return { topicId, partitions };
}

function writeAcknowledgementBatches(
  batches: readonly KafkaShareAcknowledgementBatch[],
  output: KafkaEncoder,
): void {
  output.writeCompactArray(batches, (batch, batchOutput) => {
    batchOutput.writeInt64(batch.firstOffset)
      .writeInt64(batch.lastOffset)
      .writeCompactArray(batch.acknowledgeTypes, (type, typeOutput) => {
        assertAcknowledgeType(type);
        typeOutput.writeInt8(type);
      })
      .writeTaggedFields();
  });
}

function readAcknowledgementBatches(input: KafkaDecoder): KafkaShareAcknowledgementBatch[] {
  return readRequiredArray(input.readCompactArray((batch) => {
    const firstOffset = batch.readInt64();
    const lastOffset = batch.readInt64();
    const acknowledgeTypes = readRequiredArray(
      batch.readCompactArray((type) => type.readInt8()),
      'acknowledge type list',
    );
    acknowledgeTypes.forEach(assertAcknowledgeType);
    batch.readTaggedFields();
    return { firstOffset, lastOffset, acknowledgeTypes: acknowledgeTypes as KafkaShareAcknowledgeType[] };
  }), 'acknowledgement batch list');
}

function writeShareTopicPartitions(topic: KafkaShareTopicPartitions, output: KafkaEncoder): void {
  output.writeRawBytes(uuidBytes(topic.topicId))
    .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition);
    })
    .writeTaggedFields();
}

function readShareTopicPartitions(input: KafkaDecoder): KafkaShareTopicPartitions {
  const topicId = uuidString(input.readRawBytesView(16));
  const partitions = readRequiredArray(input.readCompactArray((partition) => partition.readInt32()), 'partition list');
  input.readTaggedFields();
  return { topicId, partitions };
}

function readShareGroupAssignment(input: KafkaDecoder): KafkaShareGroupAssignment {
  const topicPartitions = readRequiredArray(input.readCompactArray((topic) => {
    const topicId = uuidString(topic.readRawBytesView(16));
    const topicName = topic.readCompactString();
    const partitions = readRequiredArray(topic.readCompactArray((partition) => partition.readInt32()), 'partition list');
    topic.readTaggedFields();
    return { topicId, topicName, partitions };
  }), 'assignment topic list');
  input.readTaggedFields();
  return { topicPartitions };
}

function writeShareLeader(leader: KafkaShareLeader, output: KafkaEncoder): void {
  output.writeInt32(leader.leaderId).writeInt32(leader.leaderEpoch).writeTaggedFields();
}

function readShareLeader(input: KafkaDecoder): KafkaShareLeader {
  const leader = { leaderId: input.readInt32(), leaderEpoch: input.readInt32() };
  input.readTaggedFields();
  return leader;
}

function writeShareNodeEndpoint(endpoint: KafkaShareNodeEndpoint, output: KafkaEncoder): void {
  output.writeInt32(endpoint.nodeId)
    .writeCompactString(endpoint.host)
    .writeInt32(endpoint.port)
    .writeCompactNullableString(endpoint.rack)
    .writeTaggedFields();
}

function readShareNodeEndpoint(input: KafkaDecoder): KafkaShareNodeEndpoint {
  const endpoint = {
    nodeId: input.readInt32(),
    host: input.readCompactString(),
    port: input.readInt32(),
    rack: input.readCompactNullableString(),
  };
  input.readTaggedFields();
  return endpoint;
}

function uuidBytes(value: string): Uint8Array {
  return encodeKafkaUuid(value, 'Kafka share topic ID');
}

function uuidString(value: Uint8Array): string {
  return decodeKafkaUuid(value, 'Kafka share topic ID');
}

function readRequiredArray<Value>(values: Value[] | null, label: string): Value[] {
  if (values === null) {
    throw new KafkaProtocolError(`Kafka share ${label} is null`);
  }
  return values;
}

function assertShareGroupVersion(api: string, apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion !== 1) {
    throw new KafkaProtocolError(`${api} API version ${apiVersion} is not supported`);
  }
}

function assertAcknowledgeType(value: number): asserts value is KafkaShareAcknowledgeType {
  if (!Number.isInteger(value) || value < 0 || value > 4) {
    throw new KafkaProtocolError(`Kafka share acknowledge type ${value} is not supported`);
  }
}

function assertShareFetchVersion(apiVersion: number, api = 'ShareFetch'): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 1 || apiVersion > 2) {
    throw new KafkaProtocolError(`${api} API version ${apiVersion} is not supported`);
  }
}
