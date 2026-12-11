
import {
  coordinatorNotAvailable,
  fencedMemberEpoch,
  groupIdNotFound,
  groupMaxSizeReached,
  invalidGroupId,
  kafkaErrorMessage,
  nonEmptyGroup,
  unknownMemberId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { KafkaProduceError } from '../errors.js';
import { compareKafkaStrings } from './consumer-group-assignor.js';
import {
  cloneShareGroupState,
  cloneShareTopicPartitions,
  computeShareGroupTargetAssignments,
  describeShareGroupAssignment,
  hashShareGroupSubscriptions,
  newShareGroupMemberState,
  newShareGroupState,
  replaceShareGroupTargetAssignments,
  shareGroupMemberMetadataEqual,
  shareGroupTargetAssignmentsEqual,
  shareHeartbeatError,
  shareTopicPartitionsEqual,
} from './share-group-state.js';
import { sameStrings } from './consumer-group-state.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';
import type {
  KafkaShareGroupDescribeResponse,
  KafkaDescribedShareGroup,
  KafkaDescribedShareGroupMember,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
} from '../protocol/share.js';
import type { KafkaShareGroupStateTopicPartitions } from '../protocol/share-group-record.js';
import type {
  KafkaAlterShareGroupOffsetsRequest,
  KafkaAlterShareGroupOffsetsResponse,
  KafkaDeleteShareGroupOffsetsRequest,
  KafkaDeleteShareGroupOffsetsResponse,
} from '../protocol/share-offsets.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { ShareGroupMemberState, ShareGroupRecordWrite, ShareGroupState } from './share-group-state.js';

const zeroKafkaTopicId = Buffer.alloc(16).toString('base64url');

function shareStateIdentityKey(topicId: string, partitionIndex: number): string {
  return `${topicId}:${partitionIndex}`;
}

export interface KafkaShareGroupStateInitialization {
  readonly topicId: string;
  readonly partition: number;
  readonly leaderEpoch: number;
  readonly stateEpoch: number;
  readonly startOffset: bigint;
}

export interface KafkaShareGroupStateInitializationResult {
  readonly topicId: string;
  readonly partition: number;
  readonly errorCode: number;
}

export interface KafkaShareGroupStateDeletion {
  readonly topicId: string;
  readonly partition: number;
}

export interface KafkaShareGroupStateDeletionResult extends KafkaShareGroupStateDeletion {
  readonly errorCode: number;
}

interface ShareGroupHeartbeatUpdatePlan {
  readonly writes: readonly ShareGroupRecordWrite[];
  readonly assignedPartitionsChanged: boolean;
}

export interface KafkaShareGroupCoordinatorOptions {
  readonly alterShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
  readonly deleteShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateDeletion[],
  ) => Promise<readonly KafkaShareGroupStateDeletionResult[]>;
}

export interface KafkaShareGroupCoordinatorContext {
  readonly shareGroups: Map<string, ShareGroupState>;
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly streamsGroups: ReadonlyMap<string, StreamsGroupState>;
  readonly logManager: KafkaLogManager;
  readonly options: KafkaShareGroupCoordinatorOptions;
  readonly shareGroupHeartbeatIntervalMs: number;
  readonly shareGroupSessionTimeoutMs: number;
  readonly shareGroupMaxSize: number;
  isClosed(): boolean;
  isCoordinatorAvailable(groupId: string): boolean;
  partitionFor(groupId: string): number;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  appendShareGroupRecords(partition: number, writes: readonly ShareGroupRecordWrite[]): Promise<boolean>;
  persistShareGroupStateMetadata(partition: number, groupId: string, group: ShareGroupState): Promise<boolean>;
  initializeShareGroupStatePartitions(groupId: string, partition: number): Promise<number>;
  expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void>;
  runMemberExpiration(
    member: ShareGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void;
}

export class KafkaShareGroupCoordinator {
  constructor(private readonly context: KafkaShareGroupCoordinatorContext) {}

  private get shareGroups(): Map<string, ShareGroupState> { return this.context.shareGroups; }
  private get groups(): ReadonlyMap<string, ConsumerGroup> { return this.context.groups; }
  private get consumerGroups(): ReadonlyMap<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get streamsGroups(): ReadonlyMap<string, StreamsGroupState> { return this.context.streamsGroups; }
  private get logManager(): KafkaLogManager { return this.context.logManager; }
  private get options(): KafkaShareGroupCoordinatorOptions { return this.context.options; }
  private get shareGroupHeartbeatIntervalMs(): number { return this.context.shareGroupHeartbeatIntervalMs; }
  private get shareGroupSessionTimeoutMs(): number { return this.context.shareGroupSessionTimeoutMs; }
  private get shareGroupMaxSize(): number { return this.context.shareGroupMaxSize; }
  private get closed(): boolean { return this.context.isClosed(); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private appendShareGroupRecords(partition: number, writes: readonly ShareGroupRecordWrite[]): Promise<boolean> {
    return this.context.appendShareGroupRecords(partition, writes);
  }
  private persistShareGroupStateMetadata(partition: number, groupId: string, group: ShareGroupState): Promise<boolean> {
    return this.context.persistShareGroupStateMetadata(partition, groupId, group);
  }
  private initializeShareGroupStatePartitions(groupId: string, partition: number): Promise<number> {
    return this.context.initializeShareGroupStatePartitions(groupId, partition);
  }
  private runMemberExpiration(
    member: ShareGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void {
    this.context.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs);
  }

describeShareGroups(
    groupIds: readonly string[],
    includeAuthorizedOperations = false,
  ): KafkaShareGroupDescribeResponse {
    return {
      throttleTimeMs: 0,
      groups: groupIds.map((groupId): KafkaDescribedShareGroup => {
        const group = this.shareGroups.get(groupId);
        if (!group) {
          const existsWithAnotherType = this.groups.has(groupId) || this.consumerGroups.has(groupId) ||
            this.streamsGroups.has(groupId);
          return {
            errorCode: groupIdNotFound,
            errorMessage: existsWithAnotherType
              ? `Group ${groupId} is not a share group.`
              : `Group ${groupId} not found.`,
            groupId,
            groupState: '',
            groupEpoch: 0,
            assignmentEpoch: 0,
            assignorName: '',
            members: [],
            authorizedOperations: -0x8000_0000,
          };
        }
        return {
          errorCode: 0,
          errorMessage: null,
          groupId,
          groupState: group.members.size === 0 ? 'Empty' : 'Stable',
          groupEpoch: group.groupEpoch,
          assignmentEpoch: group.assignmentEpoch,
          assignorName: 'simple',
          members: [...group.members.values()]
            .sort((left, right) => compareKafkaStrings(left.memberId, right.memberId))
            .map((member): KafkaDescribedShareGroupMember => ({
              memberId: member.memberId,
              rackId: member.rackId,
              memberEpoch: member.memberEpoch,
              clientId: member.clientId,
              clientHost: member.clientHost,
              subscribedTopicNames: [...member.subscribedTopicNames],
              assignment: describeShareGroupAssignment(member.assignedPartitions, this.logManager),
            })),
          authorizedOperations: includeAuthorizedOperations ? 0 : -0x8000_0000,
        };
      }),
    };
  }

shareGroupInitializedPartitions(groupId: string): readonly KafkaShareGroupStateTopicPartitions[] {
    const group = this.shareGroups.get(groupId);
    if (!group) {
      return [];
    }
    return [...group.initializedTopicPartitions]
      .sort(([left], [right]) => compareKafkaStrings(left, right))
      .map(([topicId, topic]) => ({
        topicId,
        topicName: topic.topicName,
        partitions: [...topic.partitions].sort((left, right) => left - right),
      }));
  }

async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    if (request.groupId.length === 0) {
      return { throttleTimeMs: 0, errorCode: invalidGroupId, errorMessage: kafkaErrorMessage(invalidGroupId), responses: [] };
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.alterShareGroupOffsetsWithPartitionLock(request, partition),
    );
  }

  private async alterShareGroupOffsetsWithPartitionLock(
    request: KafkaAlterShareGroupOffsetsRequest,
    partition: number,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    const validationResponse = await this.validateShareGroupOffsetAlteration(request, partition);
    if (validationResponse) {
      return validationResponse;
    }
    const previous = this.shareGroups.get(request.groupId);
    const group = previous ?? newShareGroupState(request.groupId);
    const plan = this.prepareShareGroupOffsetAlteration(request, group);
    if (plan.resetTargets.length === 0) {
      return { throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: plan.responseTopics };
    }

    const initializing = cloneShareGroupState(group, request.groupId);
    this.markShareGroupOffsetTargetsInitializing(initializing, plan);
    if (!await this.persistShareGroupStateMetadata(partition, request.groupId, initializing)) {
      return this.shareGroupOffsetMutationError(coordinatorNotAvailable);
    }

    const initialization = await this.initializeShareGroupOffsetTargets(
      request,
      plan.resetTargets,
      plan.responseTopics,
    );
    if ('response' in initialization) {
      return initialization.response;
    }
    const errors = this.shareGroupOffsetInitializationErrors(plan.resetTargets, initialization.results);
    const completed = this.completeShareGroupOffsetInitialization(request.groupId, plan, initializing, errors);
    if (!await this.persistShareGroupStateMetadata(partition, request.groupId, completed)) {
      return this.shareGroupOffsetMutationError(coordinatorNotAvailable);
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      responses: this.shareGroupOffsetInitializationResponses(plan.responseTopics, errors),
    };
  }

  private async validateShareGroupOffsetAlteration(
    request: KafkaAlterShareGroupOffsetsRequest,
    partition: number,
  ): Promise<KafkaAlterShareGroupOffsetsResponse | undefined> {
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.shareGroupOffsetMutationError(coordinatorNotAvailable);
    }
    try {
      await this.refreshOffsetLogPartition(partition);
    } catch {
      return this.shareGroupOffsetMutationError(coordinatorNotAvailable);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.shareGroupOffsetMutationError(coordinatorNotAvailable);
    }
    if (this.groups.has(request.groupId) || this.consumerGroups.has(request.groupId) ||
      this.streamsGroups.has(request.groupId)) {
      return this.shareGroupOffsetMutationError(groupIdNotFound);
    }
    const group = this.shareGroups.get(request.groupId);
    if (group && group.members.size > 0) {
      return this.shareGroupOffsetMutationError(nonEmptyGroup);
    }
    return undefined;
  }

  private shareGroupOffsetMutationError(errorCode: number): KafkaAlterShareGroupOffsetsResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      errorMessage: kafkaErrorMessage(errorCode),
      responses: [],
    };
  }

  private prepareShareGroupOffsetAlteration(
    request: KafkaAlterShareGroupOffsetsRequest,
    group: ShareGroupState,
  ): {
    readonly responseTopics: KafkaAlterShareGroupOffsetsResponse['responses'][number][];
    readonly resetTargets: KafkaShareGroupStateInitialization[];
    readonly topicNames: Map<string, string>;
  } {
    const responseTopics: KafkaAlterShareGroupOffsetsResponse['responses'][number][] = [];
    const resetTargets: KafkaShareGroupStateInitialization[] = [];
    const topicNames = new Map<string, string>();
    for (const topic of request.topics) {
      const topicId = this.logManager.getTopicId(topic.topicName) ?? zeroKafkaTopicId;
      const metadata = topicId === zeroKafkaTopicId
        ? []
        : this.logManager.getTopicPartitionMetadata(topic.topicName);
      const partitions = topic.partitions.map((requested) => {
        const partitionMetadata = metadata[requested.partitionIndex];
        if (topicId === zeroKafkaTopicId || requested.partitionIndex < 0 || !partitionMetadata) {
          return {
            partitionIndex: requested.partitionIndex,
            errorCode: unknownTopicOrPartition,
            errorMessage: kafkaErrorMessage(unknownTopicOrPartition),
          };
        }
        resetTargets.push({
          topicId,
          partition: requested.partitionIndex,
          leaderEpoch: partitionMetadata.leaderEpoch,
          stateEpoch: group.groupEpoch,
          startOffset: requested.startOffset,
        });
        topicNames.set(topicId, topic.topicName);
        return { partitionIndex: requested.partitionIndex, errorCode: 0, errorMessage: null };
      });
      responseTopics.push({ topicName: topic.topicName, topicId, partitions });
    }
    return { responseTopics, resetTargets, topicNames };
  }

  private markShareGroupOffsetTargetsInitializing(
    group: ShareGroupState,
    plan: {
      readonly resetTargets: readonly KafkaShareGroupStateInitialization[];
      readonly topicNames: ReadonlyMap<string, string>;
    },
  ): void {
    for (const target of plan.resetTargets) {
      const topicName = plan.topicNames.get(target.topicId) ?? this.logManager.getTopicName(target.topicId) ?? '';
      const entry = group.initializingTopicPartitions.get(target.topicId) ?? {
        topicName,
        partitions: new Set<number>(),
      };
      entry.partitions.add(target.partition);
      group.initializingTopicPartitions.set(target.topicId, entry);
      group.deletingTopics.delete(target.topicId);
    }
  }

  private async initializeShareGroupOffsetTargets(
    request: KafkaAlterShareGroupOffsetsRequest,
    resetTargets: readonly KafkaShareGroupStateInitialization[],
    responseTopics: readonly KafkaAlterShareGroupOffsetsResponse['responses'][number][],
  ): Promise<
    | { readonly results: readonly KafkaShareGroupStateInitializationResult[] }
    | { readonly response: KafkaAlterShareGroupOffsetsResponse }
  > {
    try {
      const results = this.options.alterShareGroupOffsetsState
        ? await this.options.alterShareGroupOffsetsState(request.groupId, resetTargets)
        : resetTargets.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
      return { results };
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      const targetKeys = new Set(resetTargets.map((target) =>
        shareStateIdentityKey(target.topicId, target.partition)));
      const errorMessage = cause instanceof Error ? cause.message : null;
      return {
        response: {
          throttleTimeMs: 0,
          errorCode,
          errorMessage,
          responses: this.mapShareGroupOffsetInitializationFailure(
            responseTopics,
            targetKeys,
            errorCode,
            errorMessage,
          ),
        },
      };
    }
  }

  private mapShareGroupOffsetInitializationFailure(
    responseTopics: readonly KafkaAlterShareGroupOffsetsResponse['responses'][number][],
    targetKeys: ReadonlySet<string>,
    errorCode: number,
    errorMessage: string | null,
  ): KafkaAlterShareGroupOffsetsResponse['responses'][number][] {
    return responseTopics.map((topic) => ({
      ...topic,
      partitions: topic.partitions.map((partition) =>
        targetKeys.has(shareStateIdentityKey(topic.topicId, partition.partitionIndex))
          ? { ...partition, errorCode, errorMessage }
          : partition),
    }));
  }

  private shareGroupOffsetInitializationErrors(
    resetTargets: readonly KafkaShareGroupStateInitialization[],
    results: readonly KafkaShareGroupStateInitializationResult[],
  ): Map<string, number> {
    const errors = new Map<string, number>();
    for (const result of results) {
      errors.set(shareStateIdentityKey(result.topicId, result.partition), result.errorCode);
    }
    for (const target of resetTargets) {
      const key = shareStateIdentityKey(target.topicId, target.partition);
      if (!errors.has(key)) {
        errors.set(key, coordinatorNotAvailable);
      }
    }
    return errors;
  }

  private completeShareGroupOffsetInitialization(
    groupId: string,
    plan: {
      readonly resetTargets: readonly KafkaShareGroupStateInitialization[];
      readonly topicNames: ReadonlyMap<string, string>;
    },
    initializing: ShareGroupState,
    errors: ReadonlyMap<string, number>,
  ): ShareGroupState {
    const completed = cloneShareGroupState(this.shareGroups.get(groupId) ?? initializing, groupId);
    for (const target of plan.resetTargets) {
      this.applyShareGroupOffsetInitializationResult(completed, plan.topicNames, target, errors);
    }
    return completed;
  }

  private applyShareGroupOffsetInitializationResult(
    group: ShareGroupState,
    topicNames: ReadonlyMap<string, string>,
    target: KafkaShareGroupStateInitialization,
    errors: ReadonlyMap<string, number>,
  ): void {
    const topicName = topicNames.get(target.topicId) ?? '';
    const errorCode = errors.get(shareStateIdentityKey(target.topicId, target.partition)) ?? coordinatorNotAvailable;
    if (errorCode === 0) {
      const initializingTopic = group.initializingTopicPartitions.get(target.topicId);
      initializingTopic?.partitions.delete(target.partition);
      if (initializingTopic?.partitions.size === 0) {
        group.initializingTopicPartitions.delete(target.topicId);
      }
      const initializedTopic = group.initializedTopicPartitions.get(target.topicId) ?? {
        topicName,
        partitions: new Set<number>(),
      };
      initializedTopic.partitions.add(target.partition);
      group.initializedTopicPartitions.set(target.topicId, initializedTopic);
      return;
    }
    const initializingTopic = group.initializingTopicPartitions.get(target.topicId) ?? {
      topicName,
      partitions: new Set<number>(),
    };
    initializingTopic.partitions.add(target.partition);
    group.initializingTopicPartitions.set(target.topicId, initializingTopic);
  }

  private shareGroupOffsetInitializationResponses(
    responseTopics: readonly KafkaAlterShareGroupOffsetsResponse['responses'][number][],
    errors: ReadonlyMap<string, number>,
  ): KafkaAlterShareGroupOffsetsResponse['responses'][number][] {
    return responseTopics.map((topic) => ({
      ...topic,
      partitions: topic.partitions.map((partition) => {
        const errorCode = errors.get(shareStateIdentityKey(topic.topicId, partition.partitionIndex)) ??
          partition.errorCode;
        return {
          ...partition,
          errorCode,
          errorMessage: errorCode === 0 ? null : kafkaErrorMessage(errorCode),
        };
      }),
    }));
  }

async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    if (request.groupId.length === 0) {
      return { throttleTimeMs: 0, errorCode: invalidGroupId, errorMessage: kafkaErrorMessage(invalidGroupId), responses: [] };
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.deleteShareGroupOffsetsWithPartitionLock(request, partition),
    );
  }

  private async deleteShareGroupOffsetsWithPartitionLock(
    request: KafkaDeleteShareGroupOffsetsRequest,
    partition: number,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    const preflight = await this.validateShareGroupOffsetDeletion(request, partition);
    if ('response' in preflight) {
      return preflight.response;
    }
    const plan = this.prepareShareGroupOffsetDeletion(request, preflight.group);
    if (plan.topicTargets.size === 0) {
      return this.shareGroupOffsetDeletionResponse(plan.responseTopics);
    }

    const deleting = cloneShareGroupState(preflight.group, request.groupId);
    this.markShareGroupOffsetTargetsDeleting(deleting, plan.topicTargets);
    if (!await this.persistShareGroupStateMetadata(partition, request.groupId, deleting)) {
      return this.shareGroupOffsetDeletionError(coordinatorNotAvailable);
    }

    const deletion = await this.deleteShareGroupOffsetTargets(request, plan);
    if ('response' in deletion) {
      return deletion.response;
    }
    const errors = this.shareGroupOffsetDeletionErrors(plan.deleteTargets, deletion.results);
    const finished = this.finishShareGroupOffsetDeletion(request.groupId, plan, deleting, errors);
    if (!await this.persistShareGroupStateMetadata(partition, request.groupId, finished)) {
      return this.shareGroupOffsetDeletionError(coordinatorNotAvailable);
    }
    return this.buildShareGroupOffsetDeletionResponse(plan, errors);
  }

  private async validateShareGroupOffsetDeletion(
    request: KafkaDeleteShareGroupOffsetsRequest,
    partition: number,
  ): Promise<
    | { readonly group: ShareGroupState }
    | { readonly response: KafkaDeleteShareGroupOffsetsResponse }
  > {
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { response: this.shareGroupOffsetDeletionError(coordinatorNotAvailable) };
    }
    try {
      await this.refreshOffsetLogPartition(partition);
    } catch {
      return { response: this.shareGroupOffsetDeletionError(coordinatorNotAvailable) };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { response: this.shareGroupOffsetDeletionError(coordinatorNotAvailable) };
    }
    const group = this.shareGroups.get(request.groupId);
    if (!group || this.groups.has(request.groupId) || this.consumerGroups.has(request.groupId) ||
      this.streamsGroups.has(request.groupId)) {
      return { response: this.shareGroupOffsetDeletionError(groupIdNotFound) };
    }
    if (group.members.size > 0) {
      return { response: this.shareGroupOffsetDeletionError(nonEmptyGroup) };
    }
    if (!group.statePartitionMetadataExists) {
      return { response: this.shareGroupOffsetDeletionResponse([]) };
    }
    return { group };
  }

  private shareGroupOffsetDeletionError(errorCode: number): KafkaDeleteShareGroupOffsetsResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      errorMessage: kafkaErrorMessage(errorCode),
      responses: [],
    };
  }

  private shareGroupOffsetDeletionResponse(
    responses: readonly KafkaDeleteShareGroupOffsetsResponse['responses'][number][],
  ): KafkaDeleteShareGroupOffsetsResponse {
    return { throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses };
  }

  private prepareShareGroupOffsetDeletion(
    request: KafkaDeleteShareGroupOffsetsRequest,
    group: ShareGroupState,
  ): {
    readonly responseTopics: KafkaDeleteShareGroupOffsetsResponse['responses'][number][];
    readonly deleteTargets: KafkaShareGroupStateDeletion[];
    readonly topicTargets: Map<string, { readonly topicName: string; readonly partitions: Set<number> }>;
  } {
    const responseTopics: KafkaDeleteShareGroupOffsetsResponse['responses'][number][] = [];
    const deleteTargets: KafkaShareGroupStateDeletion[] = [];
    const topicTargets = new Map<string, { readonly topicName: string; readonly partitions: Set<number> }>();
    for (const topic of request.topics) {
      const topicId = this.logManager.getTopicId(topic.topicName) ?? zeroKafkaTopicId;
      const metadata = topicId === zeroKafkaTopicId
        ? []
        : this.logManager.getTopicPartitionMetadata(topic.topicName);
      const initialized = group.initializedTopicPartitions.get(topicId);
      const isDeleting = group.deletingTopics.has(topicId);
      const errorTopic = this.shareGroupOffsetDeletionTopicError(topic.topicName, topicId, metadata.length, initialized, isDeleting);
      if (errorTopic) {
        responseTopics.push(errorTopic);
        continue;
      }
      const partitions = this.shareGroupOffsetDeletionPartitions(metadata.length, initialized, isDeleting);
      topicTargets.set(topicId, { topicName: topic.topicName, partitions });
      for (const partitionIndex of partitions) {
        deleteTargets.push({ topicId, partition: partitionIndex });
      }
      responseTopics.push({ topicName: topic.topicName, topicId, errorCode: 0, errorMessage: null });
    }
    return { responseTopics, deleteTargets, topicTargets };
  }

  private shareGroupOffsetDeletionTopicError(
    topicName: string,
    topicId: string,
    metadataCount: number,
    initialized: { readonly partitions: ReadonlySet<number> } | undefined,
    isDeleting: boolean,
  ): KafkaDeleteShareGroupOffsetsResponse['responses'][number] | undefined {
    if (topicId === zeroKafkaTopicId || metadataCount === 0) {
      return {
        topicName,
        topicId: zeroKafkaTopicId,
        errorCode: unknownTopicOrPartition,
        errorMessage: kafkaErrorMessage(unknownTopicOrPartition),
      };
    }
    if (!initialized && !isDeleting) {
      return {
        topicName,
        topicId: zeroKafkaTopicId,
        errorCode: unknownTopicOrPartition,
        errorMessage: 'There is no offset information to delete.',
      };
    }
    return undefined;
  }

  private shareGroupOffsetDeletionPartitions(
    metadataCount: number,
    initialized: { readonly partitions: ReadonlySet<number> } | undefined,
    isDeleting: boolean,
  ): Set<number> {
    if (isDeleting) {
      return new Set(Array.from({ length: metadataCount }, (_, index) => index));
    }
    return new Set(initialized?.partitions ?? []);
  }

  private markShareGroupOffsetTargetsDeleting(
    group: ShareGroupState,
    topicTargets: ReadonlyMap<string, { readonly topicName: string; readonly partitions: Set<number> }>,
  ): void {
    for (const [topicId, target] of topicTargets) {
      group.initializedTopicPartitions.delete(topicId);
      group.deletingTopics.set(topicId, target.topicName);
    }
  }

  private async deleteShareGroupOffsetTargets(
    request: KafkaDeleteShareGroupOffsetsRequest,
    plan: {
      readonly responseTopics: readonly KafkaDeleteShareGroupOffsetsResponse['responses'][number][];
      readonly deleteTargets: readonly KafkaShareGroupStateDeletion[];
      readonly topicTargets: ReadonlyMap<string, { readonly topicName: string; readonly partitions: Set<number> }>;
    },
  ): Promise<
    | { readonly results: readonly KafkaShareGroupStateDeletionResult[] }
    | { readonly response: KafkaDeleteShareGroupOffsetsResponse }
  > {
    try {
      const results = this.options.deleteShareGroupOffsetsState
        ? await this.options.deleteShareGroupOffsetsState(request.groupId, plan.deleteTargets)
        : plan.deleteTargets.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
      return { results };
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      const errorMessage = cause instanceof Error ? cause.message : null;
      return {
        response: {
          throttleTimeMs: 0,
          errorCode,
          errorMessage,
          responses: this.mapShareGroupOffsetDeletionFailure(plan.responseTopics, plan.topicTargets, errorCode, errorMessage),
        },
      };
    }
  }

  private mapShareGroupOffsetDeletionFailure(
    responseTopics: readonly KafkaDeleteShareGroupOffsetsResponse['responses'][number][],
    topicTargets: ReadonlyMap<string, unknown>,
    errorCode: number,
    errorMessage: string | null,
  ): KafkaDeleteShareGroupOffsetsResponse['responses'][number][] {
    return responseTopics.map((topic) => topicTargets.has(topic.topicId)
      ? { ...topic, errorCode, errorMessage }
      : topic);
  }

  private shareGroupOffsetDeletionErrors(
    deleteTargets: readonly KafkaShareGroupStateDeletion[],
    results: readonly KafkaShareGroupStateDeletionResult[],
  ): Map<string, number> {
    const errors = new Map<string, number>();
    for (const result of results) {
      errors.set(shareStateIdentityKey(result.topicId, result.partition), result.errorCode);
    }
    for (const target of deleteTargets) {
      const key = shareStateIdentityKey(target.topicId, target.partition);
      if (!errors.has(key)) {
        errors.set(key, coordinatorNotAvailable);
      }
    }
    return errors;
  }

  private finishShareGroupOffsetDeletion(
    groupId: string,
    plan: {
      readonly responseTopics: readonly KafkaDeleteShareGroupOffsetsResponse['responses'][number][];
      readonly topicTargets: ReadonlyMap<string, { readonly topicName: string; readonly partitions: Set<number> }>;
    },
    deleting: ShareGroupState,
    errors: ReadonlyMap<string, number>,
  ): ShareGroupState {
    const finished = cloneShareGroupState(this.shareGroups.get(groupId) ?? deleting, groupId);
    for (const topic of plan.responseTopics) {
      const target = plan.topicTargets.get(topic.topicId);
      if (!target) {
        continue;
      }
      if (this.shareGroupOffsetDeletionTopicErrorCode(topic.topicId, target, errors) === 0) {
        finished.deletingTopics.delete(topic.topicId);
      }
    }
    return finished;
  }

  private shareGroupOffsetDeletionTopicErrorCode(
    topicId: string,
    target: { readonly partitions: ReadonlySet<number> },
    errors: ReadonlyMap<string, number>,
  ): number {
    for (const partitionIndex of target.partitions) {
      const errorCode = errors.get(shareStateIdentityKey(topicId, partitionIndex)) ?? coordinatorNotAvailable;
      if (errorCode !== 0) {
        return errorCode;
      }
    }
    return 0;
  }

  private buildShareGroupOffsetDeletionResponse(
    plan: {
      readonly responseTopics: readonly KafkaDeleteShareGroupOffsetsResponse['responses'][number][];
      readonly topicTargets: ReadonlyMap<string, { readonly topicName: string; readonly partitions: Set<number> }>;
    },
    errors: ReadonlyMap<string, number>,
  ): KafkaDeleteShareGroupOffsetsResponse {
    const responses = plan.responseTopics.map((topic) => {
      const target = plan.topicTargets.get(topic.topicId);
      if (!target) {
        return topic;
      }
      const errorCode = this.shareGroupOffsetDeletionTopicErrorCode(topic.topicId, target, errors);
      return { ...topic, errorCode, errorMessage: errorCode === 0 ? null : kafkaErrorMessage(errorCode) };
    });
    const successfulTopicIds = new Set<string>();
    const uniqueSuccessfulResponses = responses.filter((topic) => {
      if (topic.errorCode !== 0 || successfulTopicIds.has(topic.topicId)) {
        return false;
      }
      successfulTopicIds.add(topic.topicId);
      return true;
    });
    const orderedResponses = plan.topicTargets.size === 0
      ? responses
      : [...uniqueSuccessfulResponses, ...responses.filter((topic) => topic.errorCode !== 0)];
    return this.shareGroupOffsetDeletionResponse(orderedResponses);
  }

async updateShareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    const validationError = this.validateShareGroupHeartbeat(request);
    if (validationError !== 0) {
      return shareHeartbeatError(validationError);
    }
    const plan = this.prepareShareGroupHeartbeatUpdate(request, clientId, clientHost);
    if (!await this.appendShareGroupRecords(partition, plan.writes)) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    return this.finishShareGroupHeartbeatUpdate(request, partition, plan);
  }

  private validateShareGroupHeartbeat(request: KafkaShareGroupHeartbeatRequest): number {
    const previous = this.shareGroups.get(request.groupId);
    const previousMember = previous?.members.get(request.memberId);
    if (request.memberEpoch !== 0 && !previous) {
      return groupIdNotFound;
    }
    if (request.memberEpoch !== 0 && !previousMember) {
      return unknownMemberId;
    }
    if (previousMember && request.memberEpoch !== 0 &&
      (request.memberEpoch > previousMember.memberEpoch ||
        (request.memberEpoch < previousMember.memberEpoch &&
          request.memberEpoch !== previousMember.previousMemberEpoch))) {
      return fencedMemberEpoch;
    }
    if (!previousMember && (previous?.members.size ?? 0) >= this.shareGroupMaxSize) {
      return groupMaxSizeReached;
    }
    return 0;
  }

  private prepareShareGroupHeartbeatUpdate(
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): ShareGroupHeartbeatUpdatePlan {
    const previous = this.shareGroups.get(request.groupId);
    const next = cloneShareGroupState(previous, request.groupId);
    const oldMember = next.members.get(request.memberId);
    const member = oldMember ?? newShareGroupMemberState(request.memberId);
    const previousSubscription = oldMember?.subscribedTopicNames ?? [];
    if (request.rackId !== null) {
      member.rackId = request.rackId;
    }
    if (request.subscribedTopicNames !== null) {
      member.subscribedTopicNames = [...new Set(request.subscribedTopicNames)].sort(compareKafkaStrings);
    }
    member.clientId = clientId;
    member.clientHost = clientHost;
    next.members.set(request.memberId, member);

    const subscriptionChanged = !oldMember || !sameStrings(previousSubscription, member.subscribedTopicNames);
    const memberMetadataChanged = !oldMember || !shareGroupMemberMetadataEqual(oldMember, member);
    const candidateAssignments = computeShareGroupTargetAssignments(next, this.logManager);
    const groupChanged = subscriptionChanged || !shareGroupTargetAssignmentsEqual(
      next.targetAssignments,
      candidateAssignments,
    );
    if (groupChanged) {
      next.groupEpoch += 1;
      next.metadataHash = hashShareGroupSubscriptions(next, this.logManager);
      next.assignmentEpoch = next.groupEpoch;
      next.assignmentTimestamp = BigInt(Date.now());
      replaceShareGroupTargetAssignments(next, candidateAssignments);
    }

    const previousAssignment = oldMember?.assignedPartitions ?? [];
    const targetAssignment = next.targetAssignments.get(request.memberId) ?? [];
    const assignedPartitionsChanged = !shareTopicPartitionsEqual(previousAssignment, targetAssignment);
    const currentAssignmentChanged = groupChanged || member.memberEpoch !== next.assignmentEpoch ||
      assignedPartitionsChanged;
    if (currentAssignmentChanged) {
      member.previousMemberEpoch = member.memberEpoch;
      member.memberEpoch = next.assignmentEpoch;
      member.assignedPartitions = cloneShareTopicPartitions(targetAssignment);
      member.state = 0;
    }

    const writes = this.buildShareGroupHeartbeatWrites(
      request,
      next,
      member,
      memberMetadataChanged,
      groupChanged,
      currentAssignmentChanged,
    );
    return { writes, assignedPartitionsChanged };
  }

  private buildShareGroupHeartbeatWrites(
    request: KafkaShareGroupHeartbeatRequest,
    group: ShareGroupState,
    member: ShareGroupMemberState,
    memberMetadataChanged: boolean,
    groupChanged: boolean,
    currentAssignmentChanged: boolean,
  ): ShareGroupRecordWrite[] {
    const writes: ShareGroupRecordWrite[] = [];
    if (memberMetadataChanged) {
      writes.push({
        key: { type: 'share-group-member-metadata', groupId: request.groupId, memberId: request.memberId },
        value: {
          type: 'share-group-member-metadata',
          rackId: member.rackId,
          clientId: member.clientId,
          clientHost: member.clientHost,
          subscribedTopicNames: [...member.subscribedTopicNames],
        },
      });
    }
    if (groupChanged) {
      writes.push({
        key: { type: 'share-group-metadata', groupId: request.groupId },
        value: {
          type: 'share-group-metadata',
          groupEpoch: group.groupEpoch,
          metadataHash: group.metadataHash,
        },
      });
      writes.push({
        key: { type: 'share-group-target-assignment-metadata', groupId: request.groupId },
        value: {
          type: 'share-group-target-assignment-metadata',
          assignmentEpoch: group.assignmentEpoch,
          assignmentTimestamp: group.assignmentTimestamp,
        },
      });
      for (const [memberId, partitions] of group.targetAssignments) {
        writes.push({
          key: { type: 'share-group-target-assignment', groupId: request.groupId, memberId },
          value: { type: 'share-group-target-assignment', partitions },
        });
      }
    }
    if (currentAssignmentChanged) {
      writes.push({
        key: { type: 'share-group-current-assignment', groupId: request.groupId, memberId: request.memberId },
        value: {
          type: 'share-group-current-assignment',
          memberEpoch: member.memberEpoch,
          previousMemberEpoch: member.previousMemberEpoch,
          state: member.state,
          assignedPartitions: member.assignedPartitions,
        },
      });
    }
    return writes;
  }

  private async finishShareGroupHeartbeatUpdate(
    request: KafkaShareGroupHeartbeatRequest,
    partition: number,
    plan: ShareGroupHeartbeatUpdatePlan,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    const committedMember = this.shareGroups.get(request.groupId)?.members.get(request.memberId);
    if (!committedMember) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    const stateInitializationError = await this.initializeShareGroupStatePartitions(request.groupId, partition);
    if (stateInitializationError !== 0) {
      return shareHeartbeatError(stateInitializationError);
    }
    const assignmentError = await this.assignInitializedShareGroupPartitions(
      request.groupId,
      request.memberId,
      partition,
    );
    if (assignmentError !== 0) {
      return shareHeartbeatError(assignmentError);
    }
    const initializedMember = this.shareGroups.get(request.groupId)?.members.get(request.memberId);
    if (!initializedMember) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    this.touchShareGroupMember(request.groupId, request.memberId, initializedMember);
    const sendAssignment = request.memberEpoch === 0 || request.subscribedTopicNames !== null ||
      plan.assignedPartitionsChanged;
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      memberId: initializedMember.memberId,
      memberEpoch: initializedMember.memberEpoch,
      heartbeatIntervalMs: this.shareGroupHeartbeatIntervalMs,
      assignment: sendAssignment
        ? cloneShareTopicPartitions(initializedMember.assignedPartitions)
        : null,
    };
  }

  private async assignInitializedShareGroupPartitions(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<number> {
    const previous = this.shareGroups.get(groupId);
    if (!previous) {
      return coordinatorNotAvailable;
    }
    const next = cloneShareGroupState(previous, groupId);
    const assignments = computeShareGroupTargetAssignments(next, this.logManager);
    if (shareGroupTargetAssignmentsEqual(next.targetAssignments, assignments)) {
      return 0;
    }
    next.groupEpoch += 1;
    next.metadataHash = hashShareGroupSubscriptions(next, this.logManager);
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = BigInt(Date.now());
    replaceShareGroupTargetAssignments(next, assignments);

    const writes: ShareGroupRecordWrite[] = [
      {
        key: { type: 'share-group-metadata', groupId },
        value: { type: 'share-group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
      },
      {
        key: { type: 'share-group-target-assignment-metadata', groupId },
        value: {
          type: 'share-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      },
      ...[...next.targetAssignments].map(([assignmentMemberId, partitions]): ShareGroupRecordWrite => ({
        key: { type: 'share-group-target-assignment', groupId, memberId: assignmentMemberId },
        value: { type: 'share-group-target-assignment', partitions },
      })),
    ];
    const member = next.members.get(memberId);
    const previousMember = previous.members.get(memberId);
    const targetAssignment = next.targetAssignments.get(memberId) ?? [];
    if (member && previousMember && !shareTopicPartitionsEqual(previousMember.assignedPartitions, targetAssignment)) {
      member.previousMemberEpoch = member.memberEpoch;
      member.memberEpoch = next.assignmentEpoch;
      member.state = 0;
      member.assignedPartitions = cloneShareTopicPartitions(targetAssignment);
      writes.push({
        key: { type: 'share-group-current-assignment', groupId, memberId },
        value: {
          type: 'share-group-current-assignment',
          memberEpoch: member.memberEpoch,
          previousMemberEpoch: member.previousMemberEpoch,
          state: member.state,
          assignedPartitions: member.assignedPartitions,
        },
      });
    }
    return await this.appendShareGroupRecords(partition, writes) ? 0 : coordinatorNotAvailable;
  }

async leaveShareGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    const previous = this.shareGroups.get(groupId);
    const member = previous?.members.get(memberId);
    if (!previous || !member) {
      return shareHeartbeatError(previous ? unknownMemberId : groupIdNotFound);
    }
    const next = cloneShareGroupState(previous, groupId);
    next.members.delete(memberId);
    next.targetAssignments.delete(memberId);
    next.groupEpoch += 1;
    next.metadataHash = hashShareGroupSubscriptions(next, this.logManager);
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = BigInt(Date.now());
    replaceShareGroupTargetAssignments(next, computeShareGroupTargetAssignments(next, this.logManager));
    const writes: ShareGroupRecordWrite[] = [
      { key: { type: 'share-group-member-metadata', groupId, memberId }, value: null },
      { key: { type: 'share-group-current-assignment', groupId, memberId }, value: null },
      { key: { type: 'share-group-target-assignment', groupId, memberId }, value: null },
      {
        key: { type: 'share-group-metadata', groupId },
        value: { type: 'share-group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
      },
      {
        key: { type: 'share-group-target-assignment-metadata', groupId },
        value: {
          type: 'share-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      },
      ...[...next.targetAssignments].map(([assignmentMemberId, partitions]): ShareGroupRecordWrite => ({
        key: { type: 'share-group-target-assignment', groupId, memberId: assignmentMemberId },
        value: { type: 'share-group-target-assignment', partitions },
      })),
    ];
    if (!await this.appendShareGroupRecords(partition, writes)) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      memberId,
      memberEpoch: -1,
      heartbeatIntervalMs: 0,
      assignment: null,
    };
  }

touchShareGroupMember(
    groupId: string,
    memberId: string,
    member: ShareGroupMemberState,
  ): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.lastHeartbeatAt = Date.now();
    const heartbeatAt = member.lastHeartbeatAt;
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      this.runMemberExpiration(
        member,
        heartbeatAt,
        () => this.shareGroups.get(groupId)?.members.get(memberId) === member,
        () => this.context.expireShareGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.shareGroupSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
  }

activateRecoveredShareGroupMembers(): void {
    for (const [groupId, group] of this.shareGroups) {
      for (const [memberId, member] of group.members) {
        this.touchShareGroupMember(groupId, memberId, member);
      }
    }
  }

async expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    if (this.closed) {
      return;
    }
    const partition = this.partitionFor(groupId);
    await this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      const member = this.shareGroups.get(groupId)?.members.get(memberId);
      if (!member || member.lastHeartbeatAt !== heartbeatAt ||
        Date.now() - heartbeatAt < this.shareGroupSessionTimeoutMs) {
        return;
      }
      await this.leaveShareGroupHeartbeat(groupId, memberId, partition);
    });
  }

}
