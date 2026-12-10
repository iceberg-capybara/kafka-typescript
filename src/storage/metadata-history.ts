import type { KafkaPartitionRecord } from '../protocol/metadata-record.js';

interface KafkaTopicMetadataHistoryEntry {
  readonly topicId: string | null;
  readonly configs: ReadonlyMap<string, string>;
  readonly endOffset: bigint;
}

interface KafkaPartitionMetadataHistoryEntry {
  readonly record: KafkaPartitionRecord;
  readonly endOffset: bigint;
}

export interface KafkaCommittedTopicMetadata {
  readonly topicId: string;
  readonly configs: ReadonlyMap<string, string>;
  readonly endOffset: bigint;
}

export function compactCommittedHistory<T extends { readonly endOffset: bigint }>(
  history: T[],
  committedOffset: bigint,
): T[] {
  let low = 0;
  let high = history.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    const entry = history[middle];
    if (entry && entry.endOffset <= committedOffset) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  const latestCommittedIndex = low - 1;
  return latestCommittedIndex > 0 ? history.slice(latestCommittedIndex) : history;
}

export class KafkaTopicPartitionMetadataHistory {
  private readonly topics = new Map<string, KafkaTopicMetadataHistoryEntry[]>();
  private readonly partitions = new Map<string, Map<number, KafkaPartitionMetadataHistoryEntry[]>>();

  clear(): void {
    this.topics.clear();
    this.partitions.clear();
  }

  topicNames(): IterableIterator<string> {
    return this.topics.keys();
  }

  getCommittedTopic(name: string, committedOffset: bigint): KafkaCommittedTopicMetadata | undefined {
    const history = this.topics.get(name);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (!entry || entry.endOffset > committedOffset) {
        continue;
      }
      if (entry.topicId === null) {
        return undefined;
      }
      return { topicId: entry.topicId, configs: entry.configs, endOffset: entry.endOffset };
    }
    return undefined;
  }

  getCommittedPartition(
    name: string,
    partitionId: number,
    topicId: string,
    committedOffset: bigint,
  ): KafkaPartitionRecord | undefined {
    const history = this.partitions.get(name)?.get(partitionId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= committedOffset && entry.record.topicId === topicId) {
        return entry.record;
      }
    }
    return undefined;
  }

  getCommittedPartitions(name: string, topicId: string, committedOffset: bigint): KafkaPartitionRecord[] {
    const partitions = this.partitions.get(name);
    if (!partitions) {
      return [];
    }
    return [...partitions.keys()]
      .sort((left, right) => left - right)
      .flatMap((partitionId) => {
        const record = this.getCommittedPartition(name, partitionId, topicId, committedOffset);
        return record === undefined ? [] : [record];
      });
  }

  recordTopic(
    name: string,
    topicId: string | null,
    configs: ReadonlyMap<string, string> | undefined,
    endOffset: bigint,
    committedOffset: bigint,
  ): void {
    let history = this.topics.get(name);
    if (!history) {
      history = [];
      this.topics.set(name, history);
    }
    history.push({ topicId, configs: new Map(configs), endOffset });
    this.topics.set(name, compactCommittedHistory(history, committedOffset));
  }

  recordPartition(
    name: string,
    record: KafkaPartitionRecord,
    endOffset: bigint,
    committedOffset: bigint,
  ): void {
    let topicPartitions = this.partitions.get(name);
    if (!topicPartitions) {
      topicPartitions = new Map();
      this.partitions.set(name, topicPartitions);
    }
    let history = topicPartitions.get(record.partitionId);
    if (!history) {
      history = [];
      topicPartitions.set(record.partitionId, history);
    }
    history.push({ record, endOffset });
    topicPartitions.set(record.partitionId, compactCommittedHistory(history, committedOffset));
  }

  compact(committedOffset: bigint): void {
    for (const [name, history] of this.topics) {
      this.topics.set(name, compactCommittedHistory(history, committedOffset));
    }
    for (const partitions of this.partitions.values()) {
      for (const [partitionId, history] of partitions) {
        partitions.set(partitionId, compactCommittedHistory(history, committedOffset));
      }
    }
  }
}
