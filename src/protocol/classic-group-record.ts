import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

const groupMetadataRecordType = 2;
const currentGroupMetadataVersion = 3;
const flexibleGroupMetadataVersion = 4;

export interface KafkaClassicGroupMemberMetadata {
  readonly memberId: string;
  readonly groupInstanceId: string | null;
  readonly clientId: string;
  readonly clientHost: string;
  readonly rebalanceTimeoutMs: number;
  readonly sessionTimeoutMs: number;
  readonly subscription: Uint8Array;
  readonly assignment: Uint8Array;
}

export interface KafkaClassicGroupMetadata {
  readonly protocolType: string;
  readonly generationId: number;
  readonly protocolName: string | null;
  readonly leaderId: string | null;
  readonly currentStateTimestamp: bigint;
  readonly members: readonly KafkaClassicGroupMemberMetadata[];
}

export function encodeKafkaClassicGroupMetadataKey(groupId: string): Uint8Array {
  if (groupId.length === 0) {
    throw new KafkaProtocolError('Kafka classic group metadata key must have a group ID');
  }
  return new KafkaEncoder().writeInt16(groupMetadataRecordType).writeString(groupId).toUint8Array();
}

export function decodeKafkaClassicGroupMetadataKey(
  keyType: number,
  body: Uint8Array,
): { readonly groupId: string } | null {
  if (keyType !== groupMetadataRecordType) {
    return null;
  }
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  decoder.expectEnd('Kafka classic group metadata key');
  if (groupId.length === 0) {
    throw new KafkaProtocolError('Kafka classic group metadata key must have a group ID');
  }
  return { groupId };
}

export function encodeKafkaClassicGroupMetadataValue(
  value: KafkaClassicGroupMetadata,
  version = currentGroupMetadataVersion,
): Uint8Array {
  validateGroupMetadata(value, version);
  const flexible = version >= flexibleGroupMetadataVersion;
  const encoder = new KafkaEncoder().writeInt16(version);
  if (flexible) {
    encoder.writeCompactString(value.protocolType)
      .writeInt32(value.generationId)
      .writeCompactNullableString(value.protocolName)
      .writeCompactNullableString(value.leaderId)
      .writeInt64(value.currentStateTimestamp)
      .writeCompactArray(value.members, (member, output) => {
        writeGroupMember(output, member, version, true);
      })
      .writeTaggedFields();
  } else {
    encoder.writeString(value.protocolType)
      .writeInt32(value.generationId)
      .writeNullableString(value.protocolName)
      .writeNullableString(value.leaderId);
    if (version >= 2) {
      encoder.writeInt64(value.currentStateTimestamp);
    }
    encoder.writeArray(value.members, (member, output) => {
      writeGroupMember(output, member, version, false);
    });
  }
  return encoder.toUint8Array();
}

export function decodeKafkaClassicGroupMetadataValue(bytes: Uint8Array): KafkaClassicGroupMetadata {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version < 0 || version > flexibleGroupMetadataVersion) {
    throw new KafkaProtocolError(`Kafka classic group metadata uses unsupported value version ${version}`);
  }
  const flexible = version >= flexibleGroupMetadataVersion;
  const protocolType = flexible ? decoder.readCompactString() : decoder.readString();
  const generationId = decoder.readInt32();
  const protocolName = flexible ? decoder.readCompactNullableString() : decoder.readNullableString();
  const leaderId = flexible ? decoder.readCompactNullableString() : decoder.readNullableString();
  const currentStateTimestamp = version >= 2 ? decoder.readInt64() : -1n;
  const members = flexible
    ? decoder.readCompactArray((input) => readGroupMember(input, version, true))
    : decoder.readArray((input) => readGroupMember(input, version, false));
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd('Kafka classic group metadata value');
  const value = { protocolType, generationId, protocolName, leaderId, currentStateTimestamp, members };
  validateGroupMetadata(value, version);
  return value;
}

function writeGroupMember(
  encoder: KafkaEncoder,
  member: KafkaClassicGroupMemberMetadata,
  version: number,
  flexible: boolean,
): void {
  if (flexible) {
    encoder.writeCompactString(member.memberId);
    if (version >= 3) {
      encoder.writeCompactNullableString(member.groupInstanceId);
    }
    encoder.writeCompactString(member.clientId)
      .writeCompactString(member.clientHost);
    if (version >= 1) {
      encoder.writeInt32(member.rebalanceTimeoutMs);
    }
    encoder.writeInt32(member.sessionTimeoutMs)
      .writeCompactBytes(member.subscription)
      .writeCompactBytes(member.assignment)
      .writeTaggedFields();
    return;
  }
  encoder.writeString(member.memberId);
  if (version >= 3) {
    encoder.writeNullableString(member.groupInstanceId);
  }
  encoder.writeString(member.clientId)
    .writeString(member.clientHost);
  if (version >= 1) {
    encoder.writeInt32(member.rebalanceTimeoutMs);
  }
  encoder.writeInt32(member.sessionTimeoutMs)
    .writeBytes(member.subscription)
    .writeBytes(member.assignment);
}

function readGroupMember(
  decoder: KafkaDecoder,
  version: number,
  flexible: boolean,
): KafkaClassicGroupMemberMetadata {
  const memberId = flexible ? decoder.readCompactString() : decoder.readString();
  let groupInstanceId: string | null = null;
  if (version >= 3) {
    groupInstanceId = flexible ? decoder.readCompactNullableString() : decoder.readNullableString();
  }
  const clientId = flexible ? decoder.readCompactString() : decoder.readString();
  const clientHost = flexible ? decoder.readCompactString() : decoder.readString();
  const rebalanceTimeoutMs = version >= 1 ? decoder.readInt32() : undefined;
  const sessionTimeoutMs = decoder.readInt32();
  const subscription = flexible ? decoder.readCompactBytes() : decoder.readBytes();
  const assignment = flexible ? decoder.readCompactBytes() : decoder.readBytes();
  if (flexible) {
    decoder.readTaggedFields();
  }
  return {
    memberId,
    groupInstanceId,
    clientId,
    clientHost,
    rebalanceTimeoutMs: rebalanceTimeoutMs ?? sessionTimeoutMs,
    sessionTimeoutMs,
    subscription,
    assignment,
  };
}

function validateGroupMetadata(value: KafkaClassicGroupMetadata, version: number): void {
  if (version < 0 || version > flexibleGroupMetadataVersion ||
    (value.protocolType.length === 0 && value.members.length > 0) ||
    !Number.isInteger(value.generationId) || value.generationId < 0 || value.generationId > 0x7fff_ffff ||
    value.members.some((member) => member.memberId.length === 0 || member.sessionTimeoutMs < 1 ||
      member.rebalanceTimeoutMs < 1) || new Set(value.members.map(({ memberId }) => memberId)).size !== value.members.length) {
    throw new KafkaProtocolError('Kafka classic group metadata contains invalid member or generation state');
  }
  if (value.members.length > 0 && (!value.protocolName || !value.leaderId ||
    !value.members.some(({ memberId }) => memberId === value.leaderId))) {
    throw new KafkaProtocolError('Kafka classic group metadata is missing its protocol or leader');
  }
  if (version < 3 && value.members.some(({ groupInstanceId }) => groupInstanceId !== null)) {
    throw new KafkaProtocolError('Kafka classic group metadata version cannot encode static members');
  }
  if (version < 2 && value.currentStateTimestamp !== -1n) {
    throw new KafkaProtocolError('Kafka classic group metadata version cannot encode its state timestamp');
  }
}
