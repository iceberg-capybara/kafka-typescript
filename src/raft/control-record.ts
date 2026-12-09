import { KafkaProtocolError } from '../errors.js';
import { KafkaEncoder } from '../protocol/codec.js';

const controlKeyVersion = 0;
const leaderChangeControlRecordType = 2;
const leaderChangeMessageVersion = 0;

export interface KafkaLeaderChangeRecordOptions {
  readonly leaderId: number;
  readonly voters: readonly { readonly nodeId: number }[];
  readonly grantingVoters: readonly number[];
}

export function encodeKafkaLeaderChangeControlRecord(
  options: KafkaLeaderChangeRecordOptions,
): { readonly key: Uint8Array; readonly value: Uint8Array } {
  const voterIds = options.voters.map(({ nodeId }) => nodeId);
  const uniqueVoterIds = new Set(voterIds);
  if (!uniqueVoterIds.has(options.leaderId) || uniqueVoterIds.size !== voterIds.length ||
    options.grantingVoters.length === 0 ||
    options.grantingVoters.some((nodeId) => !uniqueVoterIds.has(nodeId)) ||
    new Set(options.grantingVoters).size !== options.grantingVoters.length) {
    throw new KafkaProtocolError('Kafka LeaderChange control record has an invalid voter set');
  }

  const voter = (nodeId: number, encoder: KafkaEncoder): void => {
    encoder.writeInt32(nodeId).writeTaggedFields();
  };
  const value = new KafkaEncoder()
    .writeInt16(leaderChangeMessageVersion)
    .writeInt32(options.leaderId)
    .writeCompactArray(voterIds, voter)
    .writeCompactArray([...options.grantingVoters].sort((left, right) => left - right), voter)
    .writeTaggedFields()
    .toUint8Array();
  const key = new KafkaEncoder()
    .writeInt16(controlKeyVersion)
    .writeInt16(leaderChangeControlRecordType)
    .toUint8Array();
  return { key, value };
}
