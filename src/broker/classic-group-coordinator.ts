
import {
  coordinatorNotAvailable,
  fencedInstanceId,
  inconsistentGroupProtocol,
  illegalGeneration,
  invalidGroupId,
  invalidRequest,
  invalidSessionTimeout,
  memberIdRequired,
  rebalanceInProgress,
  unknownMemberId,
} from '../protocol/error-codes.js';
import type {
  KafkaJoinGroupRequest,
  KafkaLeaveGroupMember,
  KafkaLeaveGroupResponse,
  KafkaSyncGroupRequest,
} from '../protocol/consumer.js';
import type { ConsumerGroupState } from './consumer-group-state.js';

export interface GroupMember {
  readonly memberId: string;
  groupInstanceId: string | null;
  clientId: string;
  clientHost: string;
  protocolType: string;
  protocols: Map<string, Uint8Array>;
  sessionTimeoutMs: number;
  rebalanceTimeoutMs: number;
  joined: boolean;
  assignment: Uint8Array;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
}

export interface JoinGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly generationId: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly leader: string;
  readonly memberId: string;
  readonly skipAssignment: boolean;
  readonly members: readonly {
    readonly memberId: string;
    readonly groupInstanceId: string | null;
    readonly metadata: Uint8Array;
  }[];
}

export interface SyncGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly assignment: Uint8Array;
}

export interface JoinWaiter {
  readonly memberId: string;
  readonly resolve: (response: JoinGroupResponse) => void;
  readonly signal: AbortSignal | undefined;
  readonly onAbort: (() => void) | undefined;
}

export interface SyncWaiter {
  readonly memberId: string;
  readonly resolve: (response: SyncGroupResponse) => void;
  readonly timer: ReturnType<typeof setTimeout>;
  readonly signal: AbortSignal | undefined;
  readonly onAbort: (() => void) | undefined;
}

export interface ConsumerGroup {
  readonly groupId: string;
  readonly members: Map<string, GroupMember>;
  readonly joinWaiters: JoinWaiter[];
  readonly syncWaiters: SyncWaiter[];
  readonly assignments: Map<string, Uint8Array>;
  state: 'preparing' | 'completing' | 'stable';
  generationId: number;
  leaderId: string;
  protocolType: string;
  protocolName: string;
  currentStateTimestamp: bigint;
  persisted: boolean;
  rebalanceTimer: ReturnType<typeof setTimeout> | undefined;
  initialRebalanceDelay: boolean;
}

export interface KafkaClassicGroupCoordinatorContext {
  readonly brokerNodeId: number;
  readonly memberIdSequence: { value: number };
  readonly groups: Map<string, ConsumerGroup>;
  readonly pendingClassicMemberIds: Map<string, number>;
  readonly pendingClassicGroupTombstones: Map<string, Promise<boolean>>;
  readonly pendingGroupDeletions: ReadonlyMap<string, Promise<void>>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly offsetGroupEmptySince: Map<string, bigint>;
  isClosed(): boolean;
  isCoordinatorAvailable(groupId: string): boolean;
  partitionFor(groupId: string): number;
  offsetLogNeedsRecovery(partition: number): boolean;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  appendClassicGroupMetadata(group: ConsumerGroup, assignments: ReadonlyMap<string, Uint8Array>): Promise<boolean>;
  queueClassicGroupMetadataTombstone(groupId: string): void;
}

export class KafkaClassicGroupCoordinator {
  constructor(
    private readonly context: KafkaClassicGroupCoordinatorContext,
    private readonly initialRebalanceDelayMs = 3000,
  ) {}

  private get broker(): { readonly nodeId: number } { return { nodeId: this.context.brokerNodeId }; }
  private get groups(): Map<string, ConsumerGroup> { return this.context.groups; }
  private get pendingClassicMemberIds(): Map<string, number> { return this.context.pendingClassicMemberIds; }
  private get pendingClassicGroupTombstones(): Map<string, Promise<boolean>> {
    return this.context.pendingClassicGroupTombstones;
  }
  private get pendingGroupDeletions(): ReadonlyMap<string, Promise<void>> { return this.context.pendingGroupDeletions; }
  private get consumerGroups(): ReadonlyMap<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get offsetGroupEmptySince(): Map<string, bigint> { return this.context.offsetGroupEmptySince; }
  private get closed(): boolean { return this.context.isClosed(); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private offsetLogNeedsRecovery(partition: number): boolean { return this.context.offsetLogNeedsRecovery(partition); }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private appendClassicGroupMetadata(group: ConsumerGroup, assignments: ReadonlyMap<string, Uint8Array>): Promise<boolean> {
    return this.context.appendClassicGroupMetadata(group, assignments);
  }
  private queueClassicGroupMetadataTombstone(groupId: string): void {
    this.context.queueClassicGroupMetadataTombstone(groupId);
  }

async joinGroup(
    request: KafkaJoinGroupRequest & {
      readonly apiVersion?: number;
      readonly clientId?: string;
      readonly clientHost?: string;
    },
    signal?: AbortSignal,
  ): Promise<JoinGroupResponse> {
    const pendingClassicGroupTombstone = this.pendingClassicGroupTombstones.get(request.groupId);
    if (pendingClassicGroupTombstone) {
      return pendingClassicGroupTombstone.then(() => this.joinGroup(request, signal));
    }
    const pendingDeletion = this.pendingGroupDeletions.get(request.groupId);
    if (pendingDeletion) {
      return pendingDeletion.then(() => this.joinGroup(request, signal));
    }
    if (this.closed) {
      return Promise.resolve(this.joinError(coordinatorNotAvailable, request.memberId));
    }
    if (request.groupId.length === 0) {
      return Promise.resolve(this.joinError(invalidGroupId, request.memberId));
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return Promise.resolve(this.joinError(coordinatorNotAvailable, request.memberId));
    }
    const offsetsPartition = this.partitionFor(request.groupId);
    if (this.offsetLogNeedsRecovery(offsetsPartition)) {
      try {
        await this.refreshOffsetLogPartition(offsetsPartition);
      } catch {
        return this.joinError(coordinatorNotAvailable, request.memberId);
      }
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.joinError(coordinatorNotAvailable, request.memberId);
    }
    if (signal?.aborted) {
      return Promise.resolve(this.joinError(coordinatorNotAvailable, request.memberId));
    }
    const rebalanceTimeoutMs = request.rebalanceTimeoutMs ?? request.sessionTimeoutMs;
    if (request.sessionTimeoutMs <= 0 || rebalanceTimeoutMs <= 0) {
      return Promise.resolve(this.joinError(invalidSessionTimeout, request.memberId));
    }
    if (request.protocolType.length === 0 || request.protocols.length === 0 ||
      request.protocols.some(({ name }) => name.length === 0)) {
      return Promise.resolve(this.joinError(invalidRequest, request.memberId));
    }
    if (this.consumerGroups.has(request.groupId)) {
      return Promise.resolve(this.joinError(inconsistentGroupProtocol, request.memberId));
    }

    const apiVersion = request.apiVersion ?? 1;
    this.prunePendingClassicMemberIds();
    if (apiVersion >= 4 && request.memberId.length === 0) {
      const memberId = this.createMemberId();
      this.pendingClassicMemberIds.set(this.classicMemberReservationKey(request.groupId, memberId),
        Date.now() + request.sessionTimeoutMs);
      return Promise.resolve(this.joinError(memberIdRequired, memberId));
    }

    let group = this.groups.get(request.groupId);
    const reservationKey = this.classicMemberReservationKey(request.groupId, request.memberId);
    const hasReservation = this.pendingClassicMemberIds.has(reservationKey);
    const staticMember = group && request.groupInstanceId != null
      ? [...group.members.values()].find((member) => member.groupInstanceId === request.groupInstanceId)
      : undefined;
    if (!group && request.memberId.length > 0 && !hasReservation) {
      return Promise.resolve(this.joinError(unknownMemberId, request.memberId));
    }
    if (group && group.protocolType !== request.protocolType) {
      return Promise.resolve(this.joinError(inconsistentGroupProtocol, request.memberId));
    }

    const memberId = request.memberId.length === 0 ? this.createMemberId() : request.memberId;
    const requestedMember = group?.members.get(memberId);
    const existingMember = requestedMember ?? (staticMember?.memberId === memberId ? staticMember : undefined);
    if (requestedMember && request.groupInstanceId != null &&
      requestedMember.groupInstanceId !== request.groupInstanceId) {
      return Promise.resolve(this.joinError(fencedInstanceId, memberId));
    }
    if (group && request.memberId.length > 0 && !requestedMember && !hasReservation && !staticMember) {
      return Promise.resolve(this.joinError(unknownMemberId, memberId));
    }

    const protocols = new Map(request.protocols.map(({ name, metadata }) => [name, metadata]));
    if (group && !this.selectProtocol(group, protocols, requestedMember?.memberId ?? staticMember?.memberId)) {
      return Promise.resolve(this.joinError(inconsistentGroupProtocol, memberId));
    }

    if (hasReservation) {
      this.pendingClassicMemberIds.delete(reservationKey);
    }
    this.offsetGroupEmptySince.delete(request.groupId);
    if (group && staticMember && staticMember.memberId !== memberId) {
      this.removeMember(group, staticMember.memberId);
    }

    if (!group) {
      const member: GroupMember = {
        memberId,
        groupInstanceId: request.groupInstanceId ?? null,
        clientId: request.clientId ?? '',
        clientHost: request.clientHost ?? '',
        protocolType: request.protocolType,
        protocols,
        sessionTimeoutMs: request.sessionTimeoutMs,
        rebalanceTimeoutMs,
        joined: true,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      group = {
        groupId: request.groupId,
        members: new Map([[memberId, member]]),
        joinWaiters: [],
        syncWaiters: [],
        assignments: new Map(),
        state: 'preparing',
        generationId: 0,
        leaderId: memberId,
        protocolType: request.protocolType,
        protocolName: '',
        currentStateTimestamp: -1n,
        persisted: false,
        rebalanceTimer: undefined,
        initialRebalanceDelay: true,
      };
      this.groups.set(request.groupId, group);
      this.scheduleRebalance(group, rebalanceTimeoutMs);
    } else {
      const member = existingMember ?? {
        memberId,
        groupInstanceId: request.groupInstanceId ?? null,
        clientId: request.clientId ?? '',
        clientHost: request.clientHost ?? '',
        protocolType: request.protocolType,
        protocols,
        sessionTimeoutMs: request.sessionTimeoutMs,
        rebalanceTimeoutMs,
        joined: false,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      if (group.state !== 'preparing') {
        this.beginRebalance(group);
      }
      member.protocolType = request.protocolType;
      member.clientId = request.clientId ?? '';
      member.clientHost = request.clientHost ?? '';
      member.groupInstanceId = request.groupInstanceId ?? member.groupInstanceId;
      member.protocols = protocols;
      member.sessionTimeoutMs = request.sessionTimeoutMs;
      member.rebalanceTimeoutMs = rebalanceTimeoutMs;
      member.joined = true;
      group.members.set(memberId, member);
      if (!group.members.has(group.leaderId)) {
        group.leaderId = memberId;
      }
      this.scheduleRebalance(group, rebalanceTimeoutMs);
    }

    const currentGroup = group;
    return new Promise((resolve) => {
      const waiter: JoinWaiter = {
        memberId,
        resolve,
        signal,
        onAbort: signal
          ? (): void => {
            this.removeJoinWaiter(currentGroup, waiter);
            this.removeMemberAndRebalance(currentGroup, memberId);
            resolve(this.joinError(coordinatorNotAvailable, memberId));
          }
          : undefined,
      };
      if (signal?.aborted) {
        this.removeMemberAndRebalance(currentGroup, memberId);
        resolve(this.joinError(coordinatorNotAvailable, memberId));
        return;
      }
      signal?.addEventListener('abort', waiter.onAbort as () => void, { once: true });
      currentGroup.joinWaiters.push(waiter);
      this.refreshRebalanceTimerRef(currentGroup);
      this.maybeCompleteRebalance(currentGroup);
    });
  }

heartbeat(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
  }): number {
    if (request.groupId.length === 0) {
      return invalidGroupId;
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return coordinatorNotAvailable;
    }
    const group = this.groups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member) {
      return unknownMemberId;
    }
    if (request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId) {
      return fencedInstanceId;
    }
    if (group.generationId !== request.generationId) {
      return illegalGeneration;
    }
    if (group.state === 'preparing') {
      return rebalanceInProgress;
    }
    this.refreshMemberTimer(group, member);
    return 0;
  }

async leaveGroup(request: {
    readonly groupId: string;
    readonly members: readonly KafkaLeaveGroupMember[];
  }): Promise<KafkaLeaveGroupResponse> {
    if (request.groupId.length === 0) {
      return { errorCode: invalidGroupId, throttleTimeMs: 0, members: [] };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] };
    }
    const group = this.groups.get(request.groupId);
    if (!group) {
      return {
        errorCode: 0,
        throttleTimeMs: 0,
        members: request.members.map((member) => ({
          memberId: member.memberId,
          groupInstanceId: member.groupInstanceId ?? null,
          errorCode: unknownMemberId,
        })),
      };
    }
    const members = request.members.map((identity) => {
      const member = identity.groupInstanceId === undefined || identity.groupInstanceId === null
        ? group.members.get(identity.memberId)
        : [...group.members.values()].find((candidate) =>
          candidate.groupInstanceId === identity.groupInstanceId && candidate.memberId === identity.memberId);
      if (!member) {
        return {
          memberId: identity.memberId,
          groupInstanceId: identity.groupInstanceId ?? null,
          errorCode: unknownMemberId,
        };
      }
      this.removeMember(group, member.memberId);
      return {
        memberId: identity.memberId,
        groupInstanceId: identity.groupInstanceId ?? null,
        errorCode: 0,
      };
    });
    const removedMembers = members.some((member) => member.errorCode === 0);
    if (removedMembers && group.members.size === 0) {
      this.removeGroup(group);
    } else if (removedMembers) {
      if (!group.members.has(group.leaderId)) {
        group.leaderId = group.members.keys().next().value as string;
      }
      this.beginRebalance(group);
      this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
    }
    if (removedMembers) {
      const tombstone = this.pendingClassicGroupTombstones.get(request.groupId);
      if (tombstone && !await tombstone) {
        return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members };
      }
    }
    return { errorCode: 0, throttleTimeMs: 0, members };
  }

async syncGroup(
    request: KafkaSyncGroupRequest,
    signal?: AbortSignal,
  ): Promise<SyncGroupResponse> {
    if (request.groupId.length === 0) {
      return Promise.resolve(this.syncError(invalidGroupId));
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return Promise.resolve(this.syncError(coordinatorNotAvailable));
    }
    const offsetsPartition = this.partitionFor(request.groupId);
    if (this.offsetLogNeedsRecovery(offsetsPartition)) {
      try {
        await this.refreshOffsetLogPartition(offsetsPartition);
      } catch {
        return this.syncError(coordinatorNotAvailable);
      }
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.syncError(coordinatorNotAvailable);
    }
    const group = this.groups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member) {
      return Promise.resolve(this.syncError(unknownMemberId));
    }
    if (request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId) {
      return Promise.resolve(this.syncError(fencedInstanceId));
    }
    if (request.protocolType !== undefined && (request.protocolType === null || request.protocolName === null ||
      request.protocolType !== group.protocolType || request.protocolName !== group.protocolName)) {
      return Promise.resolve(this.syncError(inconsistentGroupProtocol));
    }
    if (group.generationId !== request.generationId) {
      return Promise.resolve(this.syncError(illegalGeneration));
    }
    if (group.state === 'preparing') {
      return Promise.resolve(this.syncError(rebalanceInProgress));
    }
    if (group.state === 'stable') {
      return this.syncSuccess(group, member.assignment);
    }
    if (request.memberId === group.leaderId) {
      const assignmentByMember = new Map(request.assignments.map(({ memberId, assignment }) => [memberId, assignment]));
      const assignments = new Map<string, Uint8Array>();
      for (const memberId of group.members.keys()) {
        const assignment = assignmentByMember.get(memberId) ?? new Uint8Array();
        assignments.set(memberId, assignment);
      }
      let persisted: boolean;
      try {
        persisted = await this.withOffsetPartitionMutation(
          this.partitionFor(group.groupId),
          () => this.appendClassicGroupMetadata(group, assignments),
        );
      } catch {
        persisted = false;
      }
      if (!persisted) {
        return this.syncError(coordinatorNotAvailable);
      }
      const stableGroup = this.groups.get(group.groupId);
      if (!stableGroup || stableGroup.generationId !== group.generationId || stableGroup.state !== 'stable') {
        return this.syncError(coordinatorNotAvailable);
      }
      for (const waiter of stableGroup.syncWaiters.splice(0)) {
        this.clearSyncWaiter(waiter);
        waiter.resolve(this.syncSuccess(
          stableGroup,
          stableGroup.assignments.get(waiter.memberId) ?? new Uint8Array(),
        ));
      }
      return this.syncSuccess(
        stableGroup,
        stableGroup.assignments.get(request.memberId) ?? new Uint8Array(),
      );
    }

    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.removeSyncWaiter(group, waiter);
        resolve(this.syncError(coordinatorNotAvailable));
      }, member.rebalanceTimeoutMs);
      const waiter: SyncWaiter = {
        memberId: request.memberId,
        resolve,
        timer,
        signal,
        onAbort: signal
          ? (): void => {
            this.removeSyncWaiter(group, waiter);
            resolve(this.syncError(coordinatorNotAvailable));
          }
          : undefined,
      };
      if (signal?.aborted) {
        clearTimeout(timer);
        resolve(this.syncError(coordinatorNotAvailable));
        return;
      }
      signal?.addEventListener('abort', waiter.onAbort as () => void, { once: true });
      group.syncWaiters.push(waiter);
      this.refreshRebalanceTimerRef(group);
    });
  }

scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void {
    if (group.rebalanceTimer) {
      return;
    }
    const delayMs = group.initialRebalanceDelay
      ? Math.min(timeoutMs, this.initialRebalanceDelayMs)
      : Math.max(1, this.maxRebalanceTimeout(group));
    group.rebalanceTimer = setTimeout(() => {
      group.rebalanceTimer = undefined;
      group.initialRebalanceDelay = false;
      for (const member of [...group.members.values()]) {
        if (!member.joined) {
          this.removeMember(group, member.memberId);
        }
      }
      if (group.members.size === 0) {
        this.removeGroup(group);
        return;
      }
      this.completeRebalance(group);
    }, delayMs);
    this.refreshRebalanceTimerRef(group);
  }

refreshRebalanceTimerRef(group: ConsumerGroup): void {
    if (!group.rebalanceTimer) {
      return;
    }
    if (group.joinWaiters.length > 0 || group.syncWaiters.length > 0) {
      group.rebalanceTimer.ref();
    } else {
      group.rebalanceTimer.unref();
    }
  }

maybeCompleteRebalance(group: ConsumerGroup): void {
    if (group.state !== 'preparing' || group.initialRebalanceDelay) {
      return;
    }
    if ([...group.members.values()].every((member) => member.joined)) {
      if (group.rebalanceTimer) {
        clearTimeout(group.rebalanceTimer);
        group.rebalanceTimer = undefined;
      }
      this.completeRebalance(group);
    }
  }

beginRebalance(group: ConsumerGroup): void {
    group.state = 'preparing';
    group.assignments.clear();
    for (const member of group.members.values()) {
      member.joined = false;
    }
  }

completeRebalance(group: ConsumerGroup): void {
    const protocolName = this.selectProtocol(group);
    if (!protocolName) {
      for (const waiter of group.joinWaiters.splice(0)) {
        this.removeJoinAbortListener(waiter);
        waiter.resolve(this.joinError(inconsistentGroupProtocol, waiter.memberId));
      }
      this.removeGroup(group);
      return;
    }
    group.protocolName = protocolName;
    if (!group.members.has(group.leaderId)) {
      group.leaderId = group.members.keys().next().value as string;
    }
    group.generationId += 1;
    group.state = 'completing';
    for (const waiter of group.joinWaiters.splice(0)) {
      this.removeJoinAbortListener(waiter);
      const isLeader = waiter.memberId === group.leaderId;
      waiter.resolve({
        throttleTimeMs: 0,
        errorCode: 0,
        generationId: group.generationId,
        protocolType: group.protocolType,
        protocolName,
        leader: group.leaderId,
        skipAssignment: false,
        memberId: waiter.memberId,
        members: isLeader
          ? [...group.members.values()].map((member) => ({
            memberId: member.memberId,
            groupInstanceId: member.groupInstanceId,
            metadata: member.protocols.get(protocolName) ?? new Uint8Array(),
          }))
          : [],
      });
    }
  }

selectProtocol(
    group: ConsumerGroup,
    candidate?: ReadonlyMap<string, Uint8Array>,
    replacingMemberId?: string,
  ): string | undefined {
    const members = [...group.members.values()].filter((member) => member.memberId !== replacingMemberId);
    if (candidate) {
      const candidateMember: GroupMember = {
        memberId: '',
        groupInstanceId: null,
        clientId: '',
        clientHost: '',
        protocolType: group.protocolType,
        protocols: new Map(candidate),
        sessionTimeoutMs: 1,
        rebalanceTimeoutMs: 1,
        joined: true,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      members.push(candidateMember);
    }
    const first = members[0];
    if (!first) {
      return undefined;
    }
    return [...first.protocols.keys()].find((name) => members.every((member) => member.protocols.has(name)));
  }

maxRebalanceTimeout(group: ConsumerGroup): number {
    let timeoutMs = 1;
    for (const member of group.members.values()) {
      timeoutMs = Math.max(timeoutMs, member.rebalanceTimeoutMs);
    }
    return timeoutMs;
  }

refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      if (this.groups.get(group.groupId) !== group || group.members.get(member.memberId) !== member) {
        return;
      }
      this.removeMember(group, member.memberId);
      if (group.members.size === 0) {
        this.removeGroup(group);
        return;
      }
      if (!group.members.has(group.leaderId)) {
        group.leaderId = group.members.keys().next().value as string;
      }
      this.beginRebalance(group);
      this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
    }, member.sessionTimeoutMs);
    member.heartbeatTimer.unref();
  }

removeMember(group: ConsumerGroup, memberId: string): void {
    const member = group.members.get(memberId);
    if (!member) {
      return;
    }
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
      member.heartbeatTimer = undefined;
    }
    group.members.delete(memberId);
    group.assignments.delete(memberId);
  }

removeMemberAndRebalance(group: ConsumerGroup, memberId: string): void {
    if (this.groups.get(group.groupId) !== group) {
      return;
    }
    this.removeMember(group, memberId);
    if (group.members.size === 0) {
      this.removeGroup(group);
      return;
    }
    if (!group.members.has(group.leaderId)) {
      group.leaderId = group.members.keys().next().value as string;
    }
    this.beginRebalance(group);
    this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
  }

removeGroup(group: ConsumerGroup, persistTombstone = true): void {
    if (group.rebalanceTimer) {
      clearTimeout(group.rebalanceTimer);
      group.rebalanceTimer = undefined;
    }
    for (const member of group.members.values()) {
      if (member.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
        member.heartbeatTimer = undefined;
      }
    }
    for (const waiter of group.joinWaiters.splice(0)) {
      this.removeJoinAbortListener(waiter);
      waiter.resolve(this.joinError(unknownMemberId, waiter.memberId));
    }
    for (const waiter of group.syncWaiters.splice(0)) {
      this.clearSyncWaiter(waiter);
      waiter.resolve(this.syncError(unknownMemberId));
    }
    if (group.members.size === 0) {
      this.offsetGroupEmptySince.set(group.groupId, BigInt(Date.now()));
    }
    this.groups.delete(group.groupId);
    if (persistTombstone && group.persisted) {
      this.queueClassicGroupMetadataTombstone(group.groupId);
    }
  }

removeJoinWaiter(group: ConsumerGroup, waiter: JoinWaiter): void {
    const index = group.joinWaiters.indexOf(waiter);
    if (index >= 0) {
      group.joinWaiters.splice(index, 1);
    }
    this.removeJoinAbortListener(waiter);
    this.refreshRebalanceTimerRef(group);
  }

removeJoinAbortListener(waiter: JoinWaiter): void {
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
  }

removeSyncWaiter(group: ConsumerGroup, waiter: SyncWaiter): void {
    const index = group.syncWaiters.indexOf(waiter);
    if (index >= 0) {
      group.syncWaiters.splice(index, 1);
    }
    this.clearSyncWaiter(waiter);
    this.refreshRebalanceTimerRef(group);
  }

clearSyncWaiter(waiter: SyncWaiter): void {
    clearTimeout(waiter.timer);
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
  }

joinError(errorCode: number, memberId: string): JoinGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      generationId: -1,
      protocolType: null,
      protocolName: null,
      leader: '',
      skipAssignment: false,
      memberId,
      members: [],
    };
  }

syncError(errorCode: number): SyncGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      protocolType: null,
      protocolName: null,
      assignment: new Uint8Array(),
    };
  }

syncSuccess(group: ConsumerGroup, assignment: Uint8Array): SyncGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      protocolType: group.protocolType,
      protocolName: group.protocolName,
      assignment,
    };
  }

classicMemberReservationKey(groupId: string, memberId: string): string {
    return JSON.stringify([groupId, memberId]);
  }

prunePendingClassicMemberIds(): void {
    const now = Date.now();
    for (const [key, expiresAt] of this.pendingClassicMemberIds) {
      if (expiresAt <= now) {
        this.pendingClassicMemberIds.delete(key);
      }
    }
  }

createMemberId(): string {
    this.context.memberIdSequence.value += 1;
    return `${this.broker.nodeId}-${this.context.memberIdSequence.value.toString(16).padStart(8, '0')}`;
  }
}
