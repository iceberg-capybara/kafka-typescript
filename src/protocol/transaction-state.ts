import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export type KafkaTransactionStatus =
  | 'empty'
  | 'ongoing'
  | 'preparing_commit'
  | 'preparing_abort'
  | 'complete_commit'
  | 'complete_abort';

export interface KafkaTransactionPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface KafkaTransactionLogState {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly previousProducerId?: bigint;
  readonly nextProducerId?: bigint;
  readonly nextProducerEpoch?: number;
  readonly clientTransactionVersion?: number;
  readonly transactionTimeoutMs: number;
  readonly status: KafkaTransactionStatus;
  readonly partitions: readonly KafkaTransactionPartition[];
  readonly transactionStartTimeMs: number | null;
  readonly lastUpdateTimeMs: number;
}

export interface KafkaDecodedTransactionLogRecord {
  readonly transactionalId: string;
  readonly state: KafkaTransactionLogState | null;
}

const transactionLogKeyType = 0;
const transactionLogKeyVersion = 0;
const transactionLogValueVersion = 1;
const stateToId: Readonly<Record<KafkaTransactionStatus, number>> = {
  empty: 0,
  ongoing: 1,
  preparing_commit: 2,
  preparing_abort: 3,
  complete_commit: 4,
  complete_abort: 5,
};
const idToState: Readonly<Record<number, KafkaTransactionStatus>> = {
  0: 'empty',
  1: 'ongoing',
  2: 'preparing_commit',
  3: 'preparing_abort',
  4: 'complete_commit',
  5: 'complete_abort',
};

export function transactionStatePartition(transactionalId: string, partitionCount: number): number {
  if (!transactionalId || !Number.isSafeInteger(partitionCount) || partitionCount < 1) {
    throw new KafkaProtocolError('Kafka transaction state partition input is invalid');
  }
  let hash = 0;
  for (let index = 0; index < transactionalId.length; index += 1) {
    hash = (Math.imul(hash, 31) + transactionalId.charCodeAt(index)) | 0;
  }
  const positiveHash = hash === -0x8000_0000 ? 0 : Math.abs(hash);
  return positiveHash % partitionCount;
}

export function encodeTransactionLogKey(transactionalId: string): Uint8Array {
  if (!transactionalId) {
    throw new KafkaProtocolError('Kafka transactional ID must not be empty');
  }
  return new KafkaEncoder()
    .writeInt16(transactionLogKeyType)
    .writeInt16(transactionLogKeyVersion)
    .writeString(transactionalId)
    .toUint8Array();
}

export function encodeTransactionLogValue(state: KafkaTransactionLogState): Uint8Array {
  validateState(state);
  const groupedPartitions = state.status === 'empty'
    ? null
    : [...groupPartitionsByTopic(state.partitions)].map(([topic, partitions]) => ({ topic, partitions }));
  const tags = new Map<number, Uint8Array>();
  const previousProducerId = state.previousProducerId ?? -1n;
  const nextProducerId = state.nextProducerId ?? -1n;
  const nextProducerEpoch = state.nextProducerEpoch ?? -1;
  const clientTransactionVersion = state.clientTransactionVersion ?? 0;
  if (previousProducerId !== -1n) {
    tags.set(0, new KafkaEncoder().writeInt64(previousProducerId).toUint8Array());
  }
  if (nextProducerId !== -1n) {
    tags.set(1, new KafkaEncoder().writeInt64(nextProducerId).toUint8Array());
  }
  if (clientTransactionVersion !== 0) {
    tags.set(2, new KafkaEncoder().writeInt16(clientTransactionVersion).toUint8Array());
  }
  if (nextProducerEpoch !== -1) {
    tags.set(3, new KafkaEncoder().writeInt16(nextProducerEpoch).toUint8Array());
  }
  return new KafkaEncoder()
    .writeInt16(transactionLogValueVersion)
    .writeInt64(state.producerId)
    .writeInt16(state.producerEpoch)
    .writeInt32(state.transactionTimeoutMs)
    .writeInt8(stateToId[state.status])
    .writeCompactNullableArray(groupedPartitions, (entry, output) => {
      output.writeCompactString(entry.topic)
        .writeCompactArray(entry.partitions, (partition, partitionOutput) => partitionOutput.writeInt32(partition));
    })
    .writeInt64(BigInt(state.lastUpdateTimeMs))
    .writeInt64(BigInt(state.transactionStartTimeMs ?? -1))
    .writeTaggedFields(tags)
    .toUint8Array();
}

export function decodeTransactionLogRecord(
  keyBytes: Uint8Array,
  valueBytes: Uint8Array | null,
): KafkaDecodedTransactionLogRecord {
  const key = new KafkaDecoder(keyBytes);
  const keyType = key.readInt16();
  const keyVersion = key.readInt16();
  if (keyType !== transactionLogKeyType || keyVersion !== transactionLogKeyVersion) {
    throw new KafkaProtocolError('Kafka transaction state log key has an unsupported type or version');
  }
  const transactionalId = key.readString();
  key.expectEnd('Kafka transaction state log key');
  if (!transactionalId) {
    throw new KafkaProtocolError('Kafka transaction state log key has an empty transactional ID');
  }
  if (valueBytes === null) {
    return { transactionalId, state: null };
  }

  const value = new KafkaDecoder(valueBytes);
  const valueVersion = value.readInt16();
  if (valueVersion !== 0 && valueVersion !== 1) {
    throw new KafkaProtocolError(`Kafka transaction state log value version ${valueVersion} is unsupported`);
  }
  const producerId = value.readInt64();
  const producerEpoch = value.readInt16();
  const transactionTimeoutMs = value.readInt32();
  const stateId = value.readInt8();
  const status = idToState[stateId];
  if (!status) {
    if (stateId !== 6 && stateId !== 7) {
      throw new KafkaProtocolError(`Kafka transaction state log contains unknown state ${stateId}`);
    }
  }
  const encodedPartitions = valueVersion === 0
    ? value.readArray((input) => ({
      topic: input.readString(),
      partitions: input.readArray((partition) => partition.readInt32()),
    }), true)
    : value.readCompactArray((input) => ({
      topic: input.readCompactString(),
      partitions: input.readCompactArray((partition) => partition.readInt32()),
    }), true);
  const lastUpdateTimeMs = safeEpochMillis(value.readInt64());
  const startTimeMs = value.readInt64();
  const tags = valueVersion === 1 ? value.readTaggedFields() : new Map<number, Uint8Array>();
  value.expectEnd('Kafka transaction state log value');
  if (stateId === 6) {
    return { transactionalId, state: null };
  }

  const stateValue: KafkaTransactionLogState = {
    transactionalId,
    producerId,
    producerEpoch,
    previousProducerId: readTaggedInt64(tags, 0, -1n, 'PreviousProducerId'),
    nextProducerId: readTaggedInt64(tags, 1, -1n, 'NextProducerId'),
    clientTransactionVersion: readTaggedInt16(tags, 2, 0, 'ClientTransactionVersion'),
    nextProducerEpoch: readTaggedInt16(tags, 3, -1, 'NextProducerEpoch'),
    transactionTimeoutMs,
    status: stateId === 7 ? 'preparing_abort' : status!,
    partitions: (encodedPartitions ?? []).flatMap(({ topic, partitions }) =>
      partitions.map((partition) => ({ topic, partition }))),
    transactionStartTimeMs: startTimeMs < 0n ? null : safeEpochMillis(startTimeMs),
    lastUpdateTimeMs,
  };
  validateState(stateValue);
  return { transactionalId, state: stateValue };
}

function readTaggedInt16(tags: ReadonlyMap<number, Uint8Array>, tag: number, fallback: number, name: string): number {
  const bytes = tags.get(tag);
  if (!bytes) {
    return fallback;
  }
  const decoder = new KafkaDecoder(bytes);
  const value = decoder.readInt16();
  decoder.expectEnd(`Kafka transaction state ${name} tag`);
  return value;
}

function readTaggedInt64(tags: ReadonlyMap<number, Uint8Array>, tag: number, fallback: bigint, name: string): bigint {
  const bytes = tags.get(tag);
  if (!bytes) {
    return fallback;
  }
  const decoder = new KafkaDecoder(bytes);
  const value = decoder.readInt64();
  decoder.expectEnd(`Kafka transaction state ${name} tag`);
  return value;
}

function groupPartitionsByTopic(
  partitions: readonly KafkaTransactionPartition[],
): Map<string, number[]> {
  const grouped = new Map<string, number[]>();
  for (const { topic, partition } of partitions) {
    const topicPartitions = grouped.get(topic) ?? [];
    topicPartitions.push(partition);
    grouped.set(topic, topicPartitions);
  }
  for (const topicPartitions of grouped.values()) {
    topicPartitions.sort((left, right) => left - right);
  }
  return new Map([...grouped].sort(([left], [right]) => left.localeCompare(right)));
}

function safeEpochMillis(value: bigint): number {
  const converted = Number(value);
  if (!Number.isSafeInteger(converted) || converted < 0) {
    throw new KafkaProtocolError('Kafka transaction state log timestamp is outside the supported range');
  }
  return converted;
}

function validateState(state: KafkaTransactionLogState): void {
  if (!hasValidTransactionIdentity(state) || !hasValidTransactionTiming(state) ||
    !hasValidTransactionPartitions(state)) {
    throw new KafkaProtocolError('Kafka transaction state log record contains invalid fields');
  }
}

function hasValidTransactionIdentity(state: KafkaTransactionLogState): boolean {
  return state.transactionalId.length > 0 && hasValidProducerIdentity(state) && hasValidNextProducerIdentity(state);
}

function hasValidProducerIdentity(state: KafkaTransactionLogState): boolean {
  return state.producerId >= 0n && state.producerId <= 0x7fff_ffff_ffff_ffffn &&
    Number.isSafeInteger(state.producerEpoch) && state.producerEpoch >= 0 && state.producerEpoch <= 0x7fff;
}

function hasValidNextProducerIdentity(state: KafkaTransactionLogState): boolean {
  const nextProducerId = state.nextProducerId ?? -1n;
  const nextProducerEpoch = state.nextProducerEpoch ?? -1;
  const version = state.clientTransactionVersion ?? 0;
  return validProducerIdOrUnset(state.previousProducerId ?? -1n) &&
    validProducerIdOrUnset(nextProducerId) && Number.isSafeInteger(nextProducerEpoch) &&
    nextProducerEpoch >= -1 && nextProducerEpoch <= 0x7fff &&
    Number.isSafeInteger(version) && version >= 0 && version <= 2 &&
    (nextProducerId !== -1n || nextProducerEpoch === -1);
}

function hasValidTransactionTiming(state: KafkaTransactionLogState): boolean {
  const validTimeout = Number.isSafeInteger(state.transactionTimeoutMs) &&
    state.transactionTimeoutMs >= 1 && state.transactionTimeoutMs <= 0x7fff_ffff;
  const validUpdateTime = Number.isSafeInteger(state.lastUpdateTimeMs) && state.lastUpdateTimeMs >= 0;
  const validStartTime = state.transactionStartTimeMs === null ||
    (Number.isSafeInteger(state.transactionStartTimeMs) && state.transactionStartTimeMs >= 0);
  return validTimeout && validUpdateTime && validStartTime;
}

function hasValidTransactionPartitions(state: KafkaTransactionLogState): boolean {
  return state.partitions.every(({ topic, partition }) =>
    topic.length > 0 && Number.isSafeInteger(partition) && partition >= 0);
}

function validProducerIdOrUnset(producerId: bigint): boolean {
  return producerId === -1n || (producerId >= 0n && producerId <= 0x7fff_ffff_ffff_ffffn);
}
