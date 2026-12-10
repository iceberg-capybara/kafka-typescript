import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const consumerGroupDescribeApiKey = 69;

export interface KafkaConsumerGroupDescribeRequest {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}

export interface KafkaDescribedConsumerGroupTopicPartitions {
  readonly topicId: string;
  readonly topicName: string;
  readonly partitions: readonly number[];
}

export interface KafkaDescribedConsumerGroupAssignment {
  readonly topicPartitions: readonly KafkaDescribedConsumerGroupTopicPartitions[];
}

export interface KafkaDescribedConsumerGroupMember {
  readonly memberId: string;
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly memberEpoch: number;
  readonly clientId: string;
  readonly clientHost: string;
  readonly subscribedTopicNames: readonly string[];
  readonly subscribedTopicRegex: string | null;
  readonly assignment: KafkaDescribedConsumerGroupAssignment;
  readonly targetAssignment: KafkaDescribedConsumerGroupAssignment;
  readonly memberType?: number;
}

export interface KafkaDescribedConsumerGroup {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly groupId: string;
  readonly groupState: string;
  readonly groupEpoch: number;
  readonly assignmentEpoch: number;
  readonly assignorName: string;
  readonly members: readonly KafkaDescribedConsumerGroupMember[];
  readonly authorizedOperations: number;
}

export interface KafkaConsumerGroupDescribeResponse {
  readonly throttleTimeMs: number;
  readonly groups: readonly KafkaDescribedConsumerGroup[];
}

export function decodeConsumerGroupDescribeRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaConsumerGroupDescribeRequest {
  assertConsumerGroupDescribeVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const groupIds = decoder.readCompactArray((input) => input.readCompactString(), true);
  const includeAuthorizedOperations = decoder.readBoolean();
  decoder.readTaggedFields();
  decoder.expectEnd(`ConsumerGroupDescribe v${apiVersion} request`);
  if (groupIds === null) {
    throw new KafkaProtocolError('ConsumerGroupDescribe request has a null group list');
  }
  return { groupIds, includeAuthorizedOperations };
}

export function encodeConsumerGroupDescribeRequest(
  apiVersion: number,
  request: KafkaConsumerGroupDescribeRequest,
): Uint8Array {
  assertConsumerGroupDescribeVersion(apiVersion);
  return new KafkaEncoder()
    .writeCompactArray(request.groupIds, (groupId, output) => output.writeCompactString(groupId))
    .writeBoolean(request.includeAuthorizedOperations ?? false)
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeConsumerGroupDescribeResponse(
  apiVersion: number,
  response: KafkaConsumerGroupDescribeResponse,
): Uint8Array {
  assertConsumerGroupDescribeVersion(apiVersion);
  const writeTopicPartitions = (
    topic: KafkaDescribedConsumerGroupTopicPartitions,
    output: KafkaEncoder,
  ): void => {
    output.writeRawBytes(encodeKafkaUuid(topic.topicId, 'ConsumerGroupDescribe topic ID'))
      .writeCompactString(topic.topicName)
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition);
      })
      .writeTaggedFields();
  };
  const writeAssignment = (assignment: KafkaDescribedConsumerGroupAssignment, output: KafkaEncoder): void => {
    output.writeCompactArray(assignment.topicPartitions, writeTopicPartitions)
      .writeTaggedFields();
  };
  const writeMember = (member: KafkaDescribedConsumerGroupMember, output: KafkaEncoder): void => {
    output.writeCompactString(member.memberId)
      .writeCompactNullableString(member.instanceId)
      .writeCompactNullableString(member.rackId)
      .writeInt32(member.memberEpoch)
      .writeCompactString(member.clientId)
      .writeCompactString(member.clientHost)
      .writeCompactArray(member.subscribedTopicNames, (topicName, topicOutput) => {
        topicOutput.writeCompactString(topicName);
      })
      .writeCompactNullableString(member.subscribedTopicRegex);
    writeAssignment(member.assignment, output);
    writeAssignment(member.targetAssignment, output);
    if (apiVersion >= 1) {
      output.writeInt8(member.memberType ?? -1);
    }
    output.writeTaggedFields();
  };
  const writeGroup = (group: KafkaDescribedConsumerGroup, output: KafkaEncoder): void => {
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

export function decodeConsumerGroupDescribeResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaConsumerGroupDescribeResponse {
  assertConsumerGroupDescribeVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const groups = decoder.readCompactArray((input) => {
    const errorCode = input.readInt16();
    const errorMessage = input.readCompactNullableString();
    const groupId = input.readCompactString();
    const groupState = input.readCompactString();
    const groupEpoch = input.readInt32();
    const assignmentEpoch = input.readInt32();
    const assignorName = input.readCompactString();
    const members = input.readCompactArray((member) => {
      const memberId = member.readCompactString();
      const instanceId = member.readCompactNullableString();
      const rackId = member.readCompactNullableString();
      const memberEpoch = member.readInt32();
      const clientId = member.readCompactString();
      const clientHost = member.readCompactString();
      const subscribedTopicNames = member.readCompactArray(
        (topicName) => topicName.readCompactString(), true,
      );
      const subscribedTopicRegex = member.readCompactNullableString();
      const assignment = readAssignment(member);
      const targetAssignment = readAssignment(member);
      const memberType = apiVersion >= 1 ? member.readInt8() : undefined;
      member.readTaggedFields();
      if (subscribedTopicNames === null) {
        throw new KafkaProtocolError('ConsumerGroupDescribe member has a null subscription list');
      }
      return {
        memberId,
        instanceId,
        rackId,
        memberEpoch,
        clientId,
        clientHost,
        subscribedTopicNames,
        subscribedTopicRegex,
        assignment,
        targetAssignment,
        ...(memberType === undefined ? {} : { memberType }),
      };
    }, true);
    const authorizedOperations = input.readInt32();
    input.readTaggedFields();
    if (members === null) {
      throw new KafkaProtocolError('ConsumerGroupDescribe group has a null member list');
    }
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
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd(`ConsumerGroupDescribe v${apiVersion} response`);
  if (throttleTimeMs < 0 || groups === null) {
    throw new KafkaProtocolError('ConsumerGroupDescribe response contains an invalid throttle or group list');
  }
  return { throttleTimeMs, groups };
}

function readAssignment(decoder: KafkaDecoder): KafkaDescribedConsumerGroupAssignment {
  const topicPartitions = decoder.readCompactArray((topic) => {
    const topicId = decodeKafkaUuid(topic.readRawBytesView(16), 'ConsumerGroupDescribe topic ID');
    const topicName = topic.readCompactString();
    const partitions = topic.readCompactArray((partition) => partition.readInt32(), true);
    topic.readTaggedFields();
    if (partitions === null) {
      throw new KafkaProtocolError('ConsumerGroupDescribe topic has a null partition list');
    }
    return { topicId, topicName, partitions };
  }, true);
  decoder.readTaggedFields();
  if (topicPartitions === null) {
    throw new KafkaProtocolError('ConsumerGroupDescribe assignment has a null topic list');
  }
  return { topicPartitions };
}

function assertConsumerGroupDescribeVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1) {
    throw new KafkaProtocolError(`ConsumerGroupDescribe API version ${apiVersion} is not supported`);
  }
}
