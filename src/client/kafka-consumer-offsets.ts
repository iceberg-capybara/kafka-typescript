import { unknownTopicId } from '../protocol/error-codes.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { brokerError, decodeListOffsetsResponse, decodeOffsetCommitResponse, decodeOffsetFetchResponse, encodeListOffsetsRequest, encodeOffsetCommitRequest, encodeOffsetFetchRequest, listOffsetsApiKey, offsetCommitApiKey, offsetFetchApiKey, type KafkaTopicPartitions } from '../protocol/consumer.js';
import { groupAssignment, partitionKey, validateConsumerPartitionKey, waitForAbort } from './kafka-consumer-shared.js';
import type { KafkaConsumerOffsetCommit, KafkaConsumerPartition } from './kafka-consumer-shared.js';
import { KafkaConsumerGroup } from './kafka-consumer-group.js';

export abstract class KafkaConsumerOffsets extends KafkaConsumerGroup {
  async commit(offsets?: readonly KafkaConsumerOffsetCommit[]): Promise<void> {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot commit offsets for partitions that have been lost');
    }
    if (this.rebalanceCallbackDepth === 0) {
      await this.pollQueue;
    }
    return this.commitOffsets(offsets);
  }

  protected async commitOffsets(
    offsets?: readonly KafkaConsumerOffsetCommit[],
    signal?: AbortSignal,
  ): Promise<void> {
    this.validateConsumerCommitState();
    this.validateConsumerOffsetArray(offsets);
    if (offsets === undefined && this.positions.size === 0) {
      return;
    }
    const offsetsByTopic = this.groupConsumerOffsets(this.offsetsForConsumerCommit(offsets));
    if (offsetsByTopic.size === 0) {
      return;
    }
    await this.sendConsumerOffsetCommit(offsetsByTopic, signal);
    this.lastSuccessfulCommitMs = Date.now();
  }

  protected validateConsumerCommitState(): void {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot commit offsets for partitions that have been lost');
    }
    if ((this.groupProtocol === 'classic' && this.generationId < 0) || this.memberId.length === 0 ||
      (this.groupProtocol === 'consumer' && this.memberEpoch <= 0)) {
      throw new KafkaTransportError('Join a Kafka consumer group before committing offsets');
    }
  }

  protected validateConsumerOffsetArray(offsets: readonly KafkaConsumerOffsetCommit[] | undefined): void {
    if (offsets !== undefined && !Array.isArray(offsets)) {
      throw new KafkaProtocolError('Kafka consumer commit offsets must be an array');
    }
  }

  protected offsetsForConsumerCommit(
    offsets: readonly KafkaConsumerOffsetCommit[] | undefined,
  ): KafkaConsumerOffsetCommit[] {
    if (offsets !== undefined) {
      return [...offsets];
    }
    return this.currentAssignment.flatMap((assignment) => {
      const key = partitionKey(assignment.topic, assignment.partition);
      const offset = this.positions.get(key);
      return offset === undefined ? [] : [{
        ...assignment,
        offset,
        leaderEpoch: this.positionLeaderEpochs.get(key) ?? -1,
      }];
    });
  }

  protected groupConsumerOffsets(offsetsToCommit: readonly KafkaConsumerOffsetCommit[]) {
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    const seenKeys = new Set<string>();
    const offsetsByTopic = new Map<string, Array<{
      partitionIndex: number;
      offset: bigint;
      committedLeaderEpoch: number;
      metadata?: string | null;
    }>>();
    for (const entry of offsetsToCommit) {
      const key = validateConsumerPartitionKey(entry);
      this.validateConsumerCommitEntry(entry, key, assignedKeys, seenKeys);
      const partitions = offsetsByTopic.get(entry.topic) ?? [];
      partitions.push({
        partitionIndex: entry.partition,
        offset: entry.offset,
        committedLeaderEpoch: entry.leaderEpoch ?? -1,
        ...(entry.metadata === undefined ? {} : { metadata: entry.metadata }),
      });
      offsetsByTopic.set(entry.topic, partitions);
    }
    return offsetsByTopic;
  }

  protected validateConsumerCommitEntry(
    entry: KafkaConsumerOffsetCommit,
    key: string,
    assignedKeys: ReadonlySet<string>,
    seenKeys: Set<string>,
  ): void {
    if (!assignedKeys.has(key)) {
      throw new KafkaProtocolError(
        `Kafka consumer cannot commit unassigned partition ${entry.topic}-${entry.partition}`,
      );
    }
    if (typeof entry.offset !== 'bigint' || entry.offset < 0n || entry.offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka consumer committed offsets must be non-negative INT64 values');
    }
    const leaderEpoch = entry.leaderEpoch ?? -1;
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka consumer committed leader epoch must be -1 or a non-negative INT32');
    }
    if (entry.metadata !== undefined && entry.metadata !== null && typeof entry.metadata !== 'string') {
      throw new KafkaProtocolError('Kafka consumer committed metadata must be a string or null');
    }
    if (seenKeys.has(key)) {
      throw new KafkaProtocolError(`Kafka consumer commit contains duplicate partition ${entry.topic}-${entry.partition}`);
    }
    seenKeys.add(key);
  }

  protected async sendConsumerOffsetCommit(
    offsetsByTopic: Map<string, Array<{
      partitionIndex: number;
      offset: bigint;
      committedLeaderEpoch: number;
      metadata?: string | null;
    }>>,
    signal?: AbortSignal,
  ): Promise<void> {
    const topicNames = [...offsetsByTopic.keys()];
    const topicIds = await this.resolveTopicIds(topicNames, signal);
    const canUseTopicIds = topicNames.every((topic) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    let minimumVersion = 7;
    if (this.groupInstanceId === null) {
      minimumVersion = 2;
    }
    if (this.groupProtocol === 'consumer') {
      minimumVersion = 9;
    }
    const { response, apiVersion } = await this.requestCoordinatorWithVersion(
      offsetCommitApiKey,
      {
        minimum: minimumVersion,
        maximum: canUseTopicIds ? 10 : 9,
      },
      (version) => encodeOffsetCommitRequest(version, {
          groupId: this.groupId,
          generationId: this.groupProtocol === 'consumer' ? this.memberEpoch : this.generationId,
          memberId: this.memberId,
          groupInstanceId: this.groupInstanceId,
          topics: [...offsetsByTopic.entries()].map(([name, partitions]) => ({
            name,
            ...(version >= 10 ? { topicId: topicIds.get(name)! } : {}),
            partitions,
          })),
        }),
      signal,
    );
    const commitResult = decodeOffsetCommitResponse(apiVersion, response.body);
    for (const topic of commitResult.topics) {
      const topicName = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
      if (topicName === undefined) {
        throw new KafkaProtocolError(`OffsetCommit response contains an unknown topic ID ${topic.topicId}`);
      }
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          await this.handleCoordinatorError(partition.errorCode);
          throw brokerError(partition.errorCode, `offset commit for ${topicName} partition ${partition.partitionIndex}`);
        }
      }
    }
  }

  protected async maybeAutoCommit(signal?: AbortSignal): Promise<void> {
    if (this.autoCommitIntervalMs === undefined || this.positions.size === 0 ||
      Date.now() - this.lastSuccessfulCommitMs < this.autoCommitIntervalMs) {
      return;
    }
    await this.commitOffsets(undefined, signal);
  }

  protected async loadPositions(retryUnknownTopicId = true, signal?: AbortSignal): Promise<void> {
    if (!this.currentCoordinator || this.currentAssignment.length === 0) {
      return;
    }
    const assignmentRevision = this.assignmentRevision;
    const assignedByTopic = groupAssignment(this.currentAssignment);
    const topicIds = await this.resolveTopicIds(assignedByTopic.map(({ topic }) => topic), signal);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    const canUseTopicIds = assignedByTopic.every(({ topic }) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      this.currentCoordinator,
      offsetFetchApiKey,
      {
        minimum: this.groupProtocol === 'consumer' ? 9 : 1,
        maximum: canUseTopicIds ? 10 : 9,
      },
      (version) => this.groupProtocol === 'consumer'
        ? encodeOffsetFetchRequest(version, {
          groups: [{
            groupId: this.groupId,
            memberId: this.memberId,
            memberEpoch: this.memberEpoch,
            topics: assignedByTopic.map((topic) => ({
              ...topic,
              ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
            })),
          }],
        })
        : encodeOffsetFetchRequest(version, {
          groupId: this.groupId,
          topics: assignedByTopic.map((topic) => ({
            ...topic,
            ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
          })),
      }),
      undefined,
      signal,
    );
    const offsets = decodeOffsetFetchResponse(apiVersion, response.body);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    const offsetGroup = this.offsetFetchGroup(offsets, apiVersion);
    if (offsetGroup.errorCode !== 0) {
      await this.handleCoordinatorError(offsetGroup.errorCode);
      throw brokerError(offsetGroup.errorCode, 'OffsetFetch');
    }
    const committedOffsets = await this.collectCommittedOffsets(
      offsetGroup.topics,
      topicNamesById,
      apiVersion,
      assignedByTopic,
      retryUnknownTopicId,
      assignmentRevision,
      signal,
    );
    if (committedOffsets === undefined) {
      return;
    }
    const topicsWithoutCommit = this.applyCommittedPositions(committedOffsets);
    if (topicsWithoutCommit.length > 0) {
      const resetPositions = await this.fetchResetPositions(topicsWithoutCommit, signal);
      if (assignmentRevision !== this.assignmentRevision) {
        return;
      }
      for (const [key, offset] of resetPositions) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
    }
  }

  protected offsetFetchGroup(
    offsets: ReturnType<typeof decodeOffsetFetchResponse>,
    apiVersion: number,
  ): {
    readonly topics: ReturnType<typeof decodeOffsetFetchResponse>['topics'];
    readonly errorCode: number;
  } {
    if (apiVersion < 8) {
      return { topics: offsets.topics, errorCode: offsets.errorCode };
    }
    const offsetGroup = offsets.groups?.find(({ groupId }) => groupId === this.groupId);
    if (!offsetGroup) {
      throw new KafkaProtocolError(`OffsetFetch response omitted group ${this.groupId}`);
    }
    return { topics: offsetGroup.topics, errorCode: offsetGroup.errorCode };
  }

  protected async collectCommittedOffsets(
    topics: ReturnType<typeof decodeOffsetFetchResponse>['topics'],
    topicNamesById: ReadonlyMap<string, string>,
    apiVersion: number,
    assignedByTopic: readonly KafkaTopicPartitions[],
    retryUnknownTopicId: boolean,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<Map<string, { readonly offset: bigint; readonly leaderEpoch: number }> | undefined> {
    const committedOffsets = new Map<string, { readonly offset: bigint; readonly leaderEpoch: number }>();
    for (const topic of topics) {
      const topicName = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
      if (topicName === undefined) {
        throw new KafkaProtocolError(`OffsetFetch response contains an unknown topic ID ${topic.topicId}`);
      }
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          const didRetry = await this.handleOffsetFetchPartitionError(
            partition.errorCode,
            topicName,
            partition.partitionIndex,
            apiVersion,
            assignedByTopic,
            retryUnknownTopicId,
            assignmentRevision,
            signal,
          );
          if (didRetry) {
            return undefined;
          }
        }
        if (partition.committedOffset >= 0n) {
          committedOffsets.set(partitionKey(topicName, partition.partitionIndex), {
            offset: partition.committedOffset,
            leaderEpoch: partition.committedLeaderEpoch ?? -1,
          });
        }
      }
    }
    return committedOffsets;
  }

  protected async handleOffsetFetchPartitionError(
    errorCode: number,
    topicName: string,
    partitionIndex: number,
    apiVersion: number,
    assignedByTopic: readonly KafkaTopicPartitions[],
    retryUnknownTopicId: boolean,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (errorCode === unknownTopicId && apiVersion >= 10 && retryUnknownTopicId) {
      await waitForAbort(
        this.client.fetchMetadata(assignedByTopic.map(({ topic: name }) => name)),
        signal,
      );
      if (assignmentRevision !== this.assignmentRevision) {
        return true;
      }
      await this.loadPositions(false, signal);
      return true;
    }
    await this.handleCoordinatorError(errorCode);
    throw brokerError(errorCode, `OffsetFetch for ${topicName} partition ${partitionIndex}`);
  }

  protected applyCommittedPositions(
    committedOffsets: ReadonlyMap<string, { readonly offset: bigint; readonly leaderEpoch: number }>,
  ): KafkaConsumerPartition[] {
    const topicsWithoutCommit: KafkaConsumerPartition[] = [];
    for (const assignment of this.currentAssignment) {
      const key = partitionKey(assignment.topic, assignment.partition);
      if (this.positions.has(key)) {
        continue;
      }
      const committedPosition = committedOffsets.get(key);
      if (committedPosition === undefined) {
        topicsWithoutCommit.push(assignment);
        continue;
      }
      this.positions.set(key, committedPosition.offset);
      this.positionLeaderEpochs.set(key, committedPosition.leaderEpoch);
    }
    return topicsWithoutCommit;
  }

  protected async fetchResetPositions(
    partitions: readonly KafkaConsumerPartition[],
    signal?: AbortSignal,
  ): Promise<Map<string, bigint>> {
    const metadata = await waitForAbort(
      this.client.fetchMetadata([...new Set(partitions.map(({ topic }) => topic))]),
      signal,
    );
    const topics = new Map(metadata.topics.map((topic) => [topic.name, topic]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const resetOffsets = await Promise.all(partitions.map(async (partition) => {
      const topic = topics.get(partition.topic);
      const partitionMetadata = topic?.partitions.find(({ partitionIndex }) =>
        partitionIndex === partition.partition);
      if (!partitionMetadata || partitionMetadata.leaderId < 0) {
        throw new KafkaBrokerError(5, `Kafka topic ${partition.topic} partition ${partition.partition} has no leader`, {
          topic: partition.topic,
          partition: partition.partition,
        });
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const { response, apiVersion } = await this.requestBrokerWithVersion(
        broker,
        listOffsetsApiKey,
        { minimum: 1, maximum: 11 },
        (version) => encodeListOffsetsRequest(version, {
          replicaId: -1,
          isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
          timeoutMs: 30_000,
          topics: [{
            name: partition.topic,
            partitions: [{
              partitionIndex: partition.partition,
              currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
              timestamp: this.autoOffsetReset === 'earliest' ? -2n : -1n,
            }],
          }],
        }),
        undefined,
        signal,
      );
      const topicsResponse = decodeListOffsetsResponse(apiVersion, response.body).topics;
      const offsetResponse = topicsResponse.find(({ name }) => name === partition.topic)
        ?.partitions.find(({ partitionIndex }) => partitionIndex === partition.partition);
      if (!offsetResponse) {
        throw new KafkaProtocolError(
          `ListOffsets response omitted ${partition.topic} partition ${partition.partition}`,
        );
      }
      if (offsetResponse.errorCode !== 0) {
        throw brokerError(
          offsetResponse.errorCode,
          `ListOffsets for ${partition.topic} partition ${partition.partition}`,
        );
      }
      return [
        partitionKey(partition.topic, partition.partition),
        offsetResponse.offset < 0n ? 0n : offsetResponse.offset,
      ] as const;
    }));
    return new Map(resetOffsets);
  }
}
