import { coordinatorNotAvailable } from '../protocol/error-codes.js';
import type {
  KafkaShareGroupStateInitialization,
  KafkaShareGroupStateInitializationResult,
} from './share-group-coordinator.js';
import type {
  KafkaShareGroupStateTopic,
  KafkaShareGroupStateTopicPartitions,
} from '../protocol/share-group-record.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { compareKafkaStrings } from './consumer-group-assignor.js';
import { cloneShareGroupState } from './share-group-state.js';
import type { ShareGroupRecordWrite, ShareGroupState } from './share-group-state.js';

interface ShareGroupStateInitializerContext {
  readonly groups: Map<string, ShareGroupState>;
  readonly logManager: Pick<KafkaLogManager, 'getTopicId' | 'getTopicPartitionMetadata'>;
  readonly initialize: ((
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>) | undefined;
  readonly appendRecords: (partition: number, writes: readonly ShareGroupRecordWrite[]) => Promise<boolean>;
}

type RequestedPartitionsByTopic = Map<string, {
  readonly topicName: string;
  readonly partitions: Map<number, KafkaShareGroupStateInitialization>;
}>;

export async function initializeShareGroupStatePartitions(
  context: ShareGroupStateInitializerContext,
  groupId: string,
  offsetPartition: number,
): Promise<number> {
  const group = context.groups.get(groupId);
  if (!group) {
    return 0;
  }
  const requestedByTopic = collectShareGroupStateInitializationRequests(context, group);
  const pending = [...requestedByTopic.values()].flatMap((topic) => [...topic.partitions.values()]);
  if (pending.length === 0) {
    return 0;
  }

  const initializing = cloneShareGroupState(group, groupId);
  addInitializingShareGroupPartitions(initializing, requestedByTopic);
  if (!await persistShareGroupStateMetadata(context.appendRecords, offsetPartition, groupId, initializing)) {
    return coordinatorNotAvailable;
  }

  const initializationError = await initializeShareGroupPartitions(context.initialize, groupId, pending);
  if (initializationError !== 0) {
    const cleared = await clearInitializingShareGroupPartitions(context, offsetPartition, groupId, requestedByTopic);
    return cleared ? initializationError : coordinatorNotAvailable;
  }

  const current = context.groups.get(groupId);
  if (!current) {
    return coordinatorNotAvailable;
  }
  const initialized = cloneShareGroupState(current, groupId);
  addInitializedShareGroupPartitions(initialized, requestedByTopic);
  return await persistFinalShareGroupState(context, offsetPartition, groupId, initialized)
    ? 0
    : coordinatorNotAvailable;
}

export async function persistShareGroupStateMetadata(
  appendRecords: ShareGroupStateInitializerContext['appendRecords'],
  partition: number,
  groupId: string,
  group: ShareGroupState,
): Promise<boolean> {
  return appendRecords(partition, [{
    key: { type: 'share-group-state-partition-metadata', groupId },
    value: {
      type: 'share-group-state-partition-metadata',
      initializingTopics: encodeShareGroupTopicPartitions(group.initializingTopicPartitions),
      initializedTopics: encodeShareGroupTopicPartitions(group.initializedTopicPartitions),
      deletingTopics: encodeDeletingShareGroupTopics(group.deletingTopics),
    },
  }]);
}

function collectShareGroupStateInitializationRequests(
  context: ShareGroupStateInitializerContext,
  group: ShareGroupState,
): RequestedPartitionsByTopic {
  const requestedByTopic: RequestedPartitionsByTopic = new Map();
  for (const member of group.members.values()) {
    for (const topicName of member.subscribedTopicNames) {
      const topicId = context.logManager.getTopicId(topicName);
      if (!topicId) {
        continue;
      }
      const metadata = context.logManager.getTopicPartitionMetadata(topicName);
      if (metadata.length === 0) {
        continue;
      }
      const knownTopic = group.initializedTopicPartitions.has(topicId) ||
        group.initializingTopicPartitions.has(topicId);
      let topic = requestedByTopic.get(topicId);
      if (!topic) {
        topic = { topicName, partitions: new Map() };
        requestedByTopic.set(topicId, topic);
      }
      for (const partition of metadata) {
        if (group.initializedTopicPartitions.get(topicId)?.partitions.has(partition.partition)) {
          continue;
        }
        topic.partitions.set(partition.partition, {
          topicId,
          partition: partition.partition,
          leaderEpoch: partition.leaderEpoch,
          stateEpoch: group.groupEpoch,
          startOffset: knownTopic ? 0n : -1n,
        });
      }
    }
  }
  return requestedByTopic;
}

function addInitializingShareGroupPartitions(
  group: ShareGroupState,
  requestedByTopic: RequestedPartitionsByTopic,
): void {
  for (const [topicId, topic] of requestedByTopic) {
    if (topic.partitions.size === 0) {
      continue;
    }
    const entry = group.initializingTopicPartitions.get(topicId) ?? {
      topicName: topic.topicName,
      partitions: new Set<number>(),
    };
    for (const partition of topic.partitions.keys()) {
      entry.partitions.add(partition);
    }
    group.initializingTopicPartitions.set(topicId, entry);
    group.deletingTopics.delete(topicId);
  }
}

async function initializeShareGroupPartitions(
  initialize: ShareGroupStateInitializerContext['initialize'],
  groupId: string,
  pending: readonly KafkaShareGroupStateInitialization[],
): Promise<number> {
  if (!initialize) {
    return 0;
  }
  try {
    const results = await initialize(groupId, pending);
    return validateShareGroupInitializationResults(pending, results);
  } catch {
    return coordinatorNotAvailable;
  }
}

function validateShareGroupInitializationResults(
  pending: readonly KafkaShareGroupStateInitialization[],
  results: readonly KafkaShareGroupStateInitializationResult[],
): number {
  const requestedPartitions = new Set(pending.map(({ topicId, partition }) => `${topicId}:${partition}`));
  const returnedPartitions = new Set<string>();
  let initializationError = 0;
  for (const result of results) {
    const key = `${result.topicId}:${result.partition}`;
    if (!requestedPartitions.has(key) || returnedPartitions.has(key)) {
      return coordinatorNotAvailable;
    }
    returnedPartitions.add(key);
    if (result.errorCode !== 0 && initializationError === 0) {
      initializationError = result.errorCode;
    }
  }
  if (returnedPartitions.size !== pending.length && initializationError === 0) {
    initializationError = coordinatorNotAvailable;
  }
  return initializationError;
}

async function clearInitializingShareGroupPartitions(
  context: ShareGroupStateInitializerContext,
  offsetPartition: number,
  groupId: string,
  requestedByTopic: RequestedPartitionsByTopic,
): Promise<boolean> {
  const current = context.groups.get(groupId);
  if (!current) {
    return false;
  }
  const cleared = cloneShareGroupState(current, groupId);
  for (const [topicId, topic] of requestedByTopic) {
    const initializingTopic = cleared.initializingTopicPartitions.get(topicId);
    if (!initializingTopic) {
      continue;
    }
    for (const partition of topic.partitions.keys()) {
      initializingTopic.partitions.delete(partition);
    }
    if (initializingTopic.partitions.size === 0) {
      cleared.initializingTopicPartitions.delete(topicId);
    }
  }
  return persistShareGroupStateMetadata(context.appendRecords, offsetPartition, groupId, cleared);
}

function addInitializedShareGroupPartitions(
  group: ShareGroupState,
  requestedByTopic: RequestedPartitionsByTopic,
): void {
  for (const [topicId, topic] of requestedByTopic) {
    const entry = group.initializedTopicPartitions.get(topicId) ?? {
      topicName: topic.topicName,
      partitions: new Set<number>(),
    };
    for (const partition of topic.partitions.keys()) {
      entry.partitions.add(partition);
      const initializing = group.initializingTopicPartitions.get(topicId);
      initializing?.partitions.delete(partition);
      if (initializing?.partitions.size === 0) {
        group.initializingTopicPartitions.delete(topicId);
      }
    }
    group.initializedTopicPartitions.set(topicId, entry);
  }
}

async function persistFinalShareGroupState(
  context: ShareGroupStateInitializerContext,
  partition: number,
  groupId: string,
  group: ShareGroupState,
): Promise<boolean> {
  const write: ShareGroupRecordWrite = {
    key: { type: 'share-group-state-partition-metadata', groupId },
    value: {
      type: 'share-group-state-partition-metadata',
      initializingTopics: encodeShareGroupTopicPartitions(group.initializingTopicPartitions),
      initializedTopics: encodeShareGroupTopicPartitions(group.initializedTopicPartitions),
      deletingTopics: encodeDeletingShareGroupTopics(group.deletingTopics),
    },
  };
  return context.appendRecords(partition, [write]);
}

function encodeShareGroupTopicPartitions(
  topics: ReadonlyMap<string, { readonly topicName: string; readonly partitions: ReadonlySet<number> }>,
): KafkaShareGroupStateTopicPartitions[] {
  return [...topics]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([topicId, topic]) => ({
      topicId,
      topicName: topic.topicName,
      partitions: [...topic.partitions].sort((left, right) => left - right),
    }));
}

function encodeDeletingShareGroupTopics(topics: ReadonlyMap<string, string>): KafkaShareGroupStateTopic[] {
  return [...topics]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([topicId, topicName]) => ({ topicId, topicName }));
}
