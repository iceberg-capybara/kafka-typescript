import { invalidGroupId, invalidRequest, unsupportedVersion } from '../protocol/error-codes.js';
import {
  compareKafkaStrings,
  compileConsumerGroupRegex,
} from './consumer-group-assignor.js';
import type {
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupKeyValue,
  KafkaStreamsGroupTaskIds,
  KafkaStreamsGroupTopology,
} from '../protocol/streams-group.js';
import type {
  KafkaStreamsGroupMemberMetadataRecord,
  KafkaStreamsGroupRecordKey,
  KafkaStreamsGroupRecordTaskIds,
  KafkaStreamsGroupRecordValue,
} from '../protocol/streams-group-record.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

export type StreamsGroupMemberAssignment = Extract<
  KafkaStreamsGroupRecordValue,
  { readonly type: 'streams-group-current-assignment' }
>;
export type StreamsGroupTargetAssignment = Extract<
  KafkaStreamsGroupRecordValue,
  { readonly type: 'streams-group-target-assignment' }
>;

export interface StreamsGroupMemberState {
  metadata: KafkaStreamsGroupMemberMetadataRecord | null;
  currentAssignment: StreamsGroupMemberAssignment | null;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastHeartbeatAt: number;
}

export interface StreamsGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  validatedTopologyEpoch: number;
  lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[] | null;
  storedDescriptionTopologyEpoch: number;
  failedDescriptionTopologyEpoch: number;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  topology: KafkaStreamsGroupTopology | null;
  readonly members: Map<string, StreamsGroupMemberState>;
  readonly targetAssignments: Map<string, StreamsGroupTargetAssignment>;
}

export interface StreamsGroupRecordWrite {
  readonly key: KafkaStreamsGroupRecordKey;
  readonly value: KafkaStreamsGroupRecordValue | null;
}

export function newStreamsGroupState(groupId: string): StreamsGroupState {
  return {
    groupId,
    groupEpoch: 0,
    metadataHash: 0n,
    validatedTopologyEpoch: -1,
    lastAssignmentConfigs: null,
    storedDescriptionTopologyEpoch: -1,
    failedDescriptionTopologyEpoch: -1,
    assignmentEpoch: 0,
    assignmentTimestamp: 0n,
    topology: null,
    members: new Map(),
    targetAssignments: new Map(),
  };
}

export function newStreamsGroupMemberState(): StreamsGroupMemberState {
  return { metadata: null, currentAssignment: null, heartbeatTimer: undefined, lastHeartbeatAt: 0 };
}

export function cloneStreamsGroupState(group: StreamsGroupState): StreamsGroupState {
  return {
    ...group,
    members: new Map([...group.members].map(([memberId, member]) => [memberId, { ...member }])),
    targetAssignments: new Map([...group.targetAssignments].map(([memberId, assignment]) => [
      memberId,
      {
        ...assignment,
        activeTasks: assignment.activeTasks.map(cloneStreamsTaskIds),
        standbyTasks: assignment.standbyTasks.map(cloneStreamsTaskIds),
        warmupTasks: assignment.warmupTasks.map(cloneStreamsTaskIds),
      },
    ])),
    topology: group.topology ? cloneStreamsTopology(group.topology) : null,
  };
}

function cloneStreamsTopology(topology: KafkaStreamsGroupTopology): KafkaStreamsGroupTopology {
  return {
    epoch: topology.epoch,
    subtopologies: topology.subtopologies.map((subtopology) => ({
      ...subtopology,
      sourceTopics: [...subtopology.sourceTopics],
      sourceTopicRegex: [...subtopology.sourceTopicRegex],
      repartitionSinkTopics: [...subtopology.repartitionSinkTopics],
      stateChangelogTopics: subtopology.stateChangelogTopics.map((topic) => ({
        ...topic,
        topicConfigs: [...topic.topicConfigs],
      })),
      repartitionSourceTopics: subtopology.repartitionSourceTopics.map((topic) => ({
        ...topic,
        topicConfigs: [...topic.topicConfigs],
      })),
      copartitionGroups: subtopology.copartitionGroups.map((group) => ({
        sourceTopics: [...group.sourceTopics],
        sourceTopicRegex: [...group.sourceTopicRegex],
        repartitionSourceTopics: [...group.repartitionSourceTopics],
      })),
    })),
  };
}

function cloneStreamsTaskIds(tasks: KafkaStreamsGroupTaskIds): KafkaStreamsGroupTaskIds {
  return { subtopologyId: tasks.subtopologyId, partitions: [...tasks.partitions] };
}

export function streamsMemberMetadataEqual(
  left: KafkaStreamsGroupMemberMetadataRecord,
  right: KafkaStreamsGroupMemberMetadataRecord,
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

export function streamsTopologyEqual(
  left: KafkaStreamsGroupTopology | null | undefined,
  right: KafkaStreamsGroupTopology | null | undefined,
): boolean {
  return left === right || (left !== null && left !== undefined && right !== null && right !== undefined &&
    JSON.stringify(left) === JSON.stringify(right));
}

export function streamsTargetAssignmentsEqual(
  current: ReadonlyMap<string, StreamsGroupTargetAssignment>,
  next: ReadonlyMap<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>,
): boolean {
  if (current.size !== next.size) {
    return false;
  }
  for (const [memberId, assignment] of next) {
    const existing = current.get(memberId);
    if (!existing || JSON.stringify({
      activeTasks: existing.activeTasks,
      standbyTasks: existing.standbyTasks,
      warmupTasks: existing.warmupTasks,
    }) !== JSON.stringify(assignment)) {
      return false;
    }
  }
  return true;
}

export function streamsCurrentAssignmentsEqual(
  left: StreamsGroupMemberAssignment | null | undefined,
  right: StreamsGroupMemberAssignment | null | undefined,
): boolean {
  if (!left || !right) {
    return left === right;
  }
  return JSON.stringify(left) === JSON.stringify(right);
}

type StreamsTaskPosition = { readonly subtopologyId: string; readonly partition: number };
type StreamsTaskEpochPosition = StreamsTaskPosition & { readonly assignmentEpoch: number };
type StreamsGroupTargetAssignmentData = {
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
};

function streamsTaskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId.length}:${subtopologyId}:${partition}`;
}

function flattenStreamsTasks(
  tasks: readonly KafkaStreamsGroupRecordTaskIds[],
  fallbackEpoch: number,
): Map<string, StreamsTaskEpochPosition> {
  const result = new Map<string, StreamsTaskEpochPosition>();
  for (const task of tasks) {
    for (const [index, partition] of task.partitions.entries()) {
      const assignmentEpoch = task.assignmentEpochs?.[index] ?? fallbackEpoch;
      result.set(streamsTaskKey(task.subtopologyId, partition), {
        subtopologyId: task.subtopologyId,
        partition,
        assignmentEpoch,
      });
    }
  }
  return result;
}

function flattenStreamsTargetTasks(tasks: readonly KafkaStreamsGroupTaskIds[]): Map<string, StreamsTaskPosition> {
  const result = new Map<string, StreamsTaskPosition>();
  for (const task of tasks) {
    for (const partition of task.partitions) {
      result.set(streamsTaskKey(task.subtopologyId, partition), {
        subtopologyId: task.subtopologyId,
        partition,
      });
    }
  }
  return result;
}

function groupStreamsTaskEpochs(tasks: ReadonlyMap<string, StreamsTaskEpochPosition>): KafkaStreamsGroupRecordTaskIds[] {
  const grouped = new Map<string, { partitions: number[]; epochs: number[] }>();
  for (const task of tasks.values()) {
    const group = grouped.get(task.subtopologyId) ?? { partitions: [], epochs: [] };
    group.partitions.push(task.partition);
    group.epochs.push(task.assignmentEpoch);
    grouped.set(task.subtopologyId, group);
  }
  return [...grouped]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([subtopologyId, group]) => {
      const ordered = group.partitions.map((partition, index) => ({ partition, epoch: group.epochs[index] ?? 0 }))
        .sort((left, right) => left.partition - right.partition);
      return {
        subtopologyId,
        partitions: ordered.map(({ partition }) => partition),
        assignmentEpochs: ordered.map(({ epoch }) => epoch),
      };
    });
}

function groupStreamsTasks(tasks: ReadonlyMap<string, StreamsTaskPosition>): KafkaStreamsGroupTaskIds[] {
  const grouped = new Map<string, number[]>();
  for (const task of tasks.values()) {
    const partitions = grouped.get(task.subtopologyId) ?? [];
    partitions.push(task.partition);
    grouped.set(task.subtopologyId, partitions);
  }
  return [...grouped]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([subtopologyId, partitions]) => ({
      subtopologyId,
      partitions: partitions.sort((left, right) => left - right),
    }));
}

export function emptyStreamsGroupTargetAssignment(): StreamsGroupTargetAssignmentData {
  return { activeTasks: [], standbyTasks: [], warmupTasks: [] };
}

export function streamsOwnedTasksFromHeartbeat(
  request: KafkaStreamsGroupHeartbeatRequest,
): ReadonlySet<string> | null {
  if (request.activeTasks === null || request.standbyTasks === null || request.warmupTasks === null) {
    return null;
  }
  const result = new Set<string>();
  const add = (role: string, tasks: readonly KafkaStreamsGroupTaskIds[]) => {
    for (const task of tasks) {
      for (const partition of task.partitions) {
        result.add(`${role}:${streamsTaskKey(task.subtopologyId, partition)}`);
      }
    }
  };
  add('active', request.activeTasks);
  add('standby', request.standbyTasks);
  add('warmup', request.warmupTasks);
  return result;
}

export function collectStreamsCurrentActiveTaskOwners(group: StreamsGroupState): ReadonlySet<string> {
  const owners = new Set<string>();
  for (const member of group.members.values()) {
    const assignment = member.currentAssignment;
    if (!assignment) {
      continue;
    }
    for (const tasks of [assignment.activeTasks, assignment.activeTasksPendingRevocation]) {
      for (const task of tasks) {
        for (const partition of task.partitions) {
          owners.add(streamsTaskKey(task.subtopologyId, partition));
        }
      }
    }
  }
  return owners;
}

export function reconcileStreamsCurrentAssignment(
  current: StreamsGroupMemberAssignment | null,
  target: StreamsGroupTargetAssignmentData,
  targetEpoch: number,
  activeTaskOwners: ReadonlySet<string>,
  ownedTasks: ReadonlySet<string> | null,
): StreamsGroupMemberAssignment | null {
  const currentEpoch = current?.memberEpoch ?? 0;
  const state = current?.state ?? 1;
  if (state === 127) {
    return null;
  }
  let epochForReconcile = currentEpoch;
  if (state === 2) {
    if (!current || ownedTasks === null || streamsRevocationHasOwnedTasks(current, ownedTasks)) {
      return current;
    }
    epochForReconcile += 1;
  } else if (state !== 1 && state !== 3) {
    return null;
  } else if (state === 1 && currentEpoch === targetEpoch) {
    return current;
  }

  const currentActive = flattenStreamsTasks(current?.activeTasks ?? [], currentEpoch);
  const targetActive = flattenStreamsTargetTasks(target.activeTasks);
  const assignedActive = new Map<string, StreamsTaskEpochPosition>();
  const pendingActiveRevocation = new Map<string, StreamsTaskEpochPosition>();
  const pendingActiveAssignment = new Map<string, StreamsTaskEpochPosition>();
  let hasUnreleasedTasks = false;
  for (const [key, task] of currentActive) {
    if (targetActive.has(key)) {
      assignedActive.set(key, task);
    } else {
      pendingActiveRevocation.set(key, task);
    }
  }
  for (const [key, task] of targetActive) {
    if (assignedActive.has(key)) {
      continue;
    }
    if (activeTaskOwners.has(key)) {
      hasUnreleasedTasks = true;
      continue;
    }
    pendingActiveAssignment.set(key, { ...task, assignmentEpoch: targetEpoch });
  }

  const currentStandby = flattenStreamsTargetTasks(current?.standbyTasks ?? []);
  const targetStandby = flattenStreamsTargetTasks(target.standbyTasks);
  const assignedStandby = new Map<string, StreamsTaskPosition>();
  const pendingStandbyRevocation = new Map<string, StreamsTaskPosition>();
  for (const [key, task] of currentStandby) {
    if (targetStandby.has(key)) {
      assignedStandby.set(key, task);
    } else {
      pendingStandbyRevocation.set(key, task);
    }
  }
  for (const [key, task] of targetStandby) {
    if (!assignedStandby.has(key)) {
      assignedStandby.set(key, task);
    }
  }

  const currentWarmup = flattenStreamsTargetTasks(current?.warmupTasks ?? []);
  const targetWarmup = flattenStreamsTargetTasks(target.warmupTasks);
  const assignedWarmup = new Map<string, StreamsTaskPosition>();
  const pendingWarmupRevocation = new Map<string, StreamsTaskPosition>();
  for (const [key, task] of currentWarmup) {
    if (targetWarmup.has(key)) {
      assignedWarmup.set(key, task);
    } else {
      pendingWarmupRevocation.set(key, task);
    }
  }
  for (const [key, task] of targetWarmup) {
    if (!assignedWarmup.has(key)) {
      assignedWarmup.set(key, task);
    }
  }

  const revocationPending = pendingActiveRevocation.size > 0 || pendingStandbyRevocation.size > 0 ||
    pendingWarmupRevocation.size > 0;
  const revocationUnacknowledged = revocationPending && (ownedTasks === null ||
    [...pendingActiveRevocation.keys()].some((key) => ownedTasks.has(`active:${key}`)) ||
    [...pendingStandbyRevocation.keys()].some((key) => ownedTasks.has(`standby:${key}`)) ||
    [...pendingWarmupRevocation.keys()].some((key) => ownedTasks.has(`warmup:${key}`)));

  const nextState = revocationUnacknowledged ? 2 : hasUnreleasedTasks ? 3 : 1;
  const memberEpoch = revocationUnacknowledged ? epochForReconcile : targetEpoch;
  return {
    type: 'streams-group-current-assignment',
    memberEpoch,
    previousMemberEpoch: current?.memberEpoch ?? 0,
    state: nextState,
    activeTasks: groupStreamsTaskEpochs(new Map([...assignedActive, ...pendingActiveAssignment])),
    standbyTasks: groupStreamsTasks(assignedStandby),
    warmupTasks: groupStreamsTasks(assignedWarmup),
    activeTasksPendingRevocation: groupStreamsTaskEpochs(pendingActiveRevocation),
    standbyTasksPendingRevocation: groupStreamsTasks(pendingStandbyRevocation),
    warmupTasksPendingRevocation: groupStreamsTasks(pendingWarmupRevocation),
  };
}

function streamsRevocationHasOwnedTasks(
  current: StreamsGroupMemberAssignment,
  ownedTasks: ReadonlySet<string>,
): boolean {
  const check = (role: string, tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.some((task) =>
    task.partitions.some((partition) => ownedTasks.has(`${role}:${streamsTaskKey(task.subtopologyId, partition)}`)));
  return check('active', current.activeTasksPendingRevocation) ||
    check('standby', current.standbyTasksPendingRevocation) ||
    check('warmup', current.warmupTasksPendingRevocation);
}

export function streamsOwnedTasksFitAssignment(
  request: KafkaStreamsGroupHeartbeatRequest,
  current: StreamsGroupMemberAssignment,
): boolean {
  if (request.activeTasks === null || request.standbyTasks === null || request.warmupTasks === null) {
    return false;
  }
  const contains = (
    owned: readonly KafkaStreamsGroupTaskIds[],
    assigned: readonly KafkaStreamsGroupRecordTaskIds[],
  ) => {
    const assignedTasks = flattenStreamsTasks(assigned, current.memberEpoch);
    return owned.every((task) => task.partitions.every((partition) =>
      assignedTasks.has(streamsTaskKey(task.subtopologyId, partition))));
  };
  return contains(request.activeTasks, current.activeTasks) &&
    contains(request.standbyTasks, current.standbyTasks) &&
    contains(request.warmupTasks, current.warmupTasks);
}

function cloneStreamsCurrentAssignment(
  assignment: StreamsGroupMemberAssignment,
): StreamsGroupMemberAssignment {
  const clone = (tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.map((task) => ({
    subtopologyId: task.subtopologyId,
    partitions: [...task.partitions],
    ...(task.assignmentEpochs === undefined ? {} : {
      assignmentEpochs: task.assignmentEpochs === null ? null : [...task.assignmentEpochs],
    }),
  }));
  return {
    ...assignment,
    activeTasks: clone(assignment.activeTasks),
    standbyTasks: clone(assignment.standbyTasks),
    warmupTasks: clone(assignment.warmupTasks),
    activeTasksPendingRevocation: clone(assignment.activeTasksPendingRevocation),
    standbyTasksPendingRevocation: clone(assignment.standbyTasksPendingRevocation),
    warmupTasksPendingRevocation: clone(assignment.warmupTasksPendingRevocation),
  };
}

export function resetStreamsStaticMemberAssignment(
  assignment: StreamsGroupMemberAssignment,
): StreamsGroupMemberAssignment {
  return {
    ...cloneStreamsCurrentAssignment(assignment),
    memberEpoch: 0,
    previousMemberEpoch: 0,
    state: 1,
    activeTasks: resetStreamsAssignmentEpochs(assignment.activeTasks),
    activeTasksPendingRevocation: [],
    standbyTasksPendingRevocation: [],
    warmupTasksPendingRevocation: [],
  };
}

export function* targetAssignmentRecordWrites(
  groupId: string,
  assignments: ReadonlyMap<string, StreamsGroupTargetAssignmentData>,
): IterableIterator<StreamsGroupRecordWrite> {
  for (const [memberId, assignment] of assignments) {
    yield {
      key: { type: 'streams-group-target-assignment', groupId, memberId },
      value: { type: 'streams-group-target-assignment', ...assignment },
    };
  }
}

export function streamsGroupMetadataWrite(group: StreamsGroupState): StreamsGroupRecordWrite {
  return {
    key: { type: 'streams-group-metadata', groupId: group.groupId },
    value: {
      type: 'streams-group-metadata',
      groupEpoch: group.groupEpoch,
      metadataHash: group.metadataHash,
      validatedTopologyEpoch: group.validatedTopologyEpoch,
      lastAssignmentConfigs: group.lastAssignmentConfigs,
      storedDescriptionTopologyEpoch: group.storedDescriptionTopologyEpoch,
      failedDescriptionTopologyEpoch: group.failedDescriptionTopologyEpoch,
    },
  };
}

export function resetStreamsAssignmentEpochs(
  tasks: readonly KafkaStreamsGroupRecordTaskIds[],
): KafkaStreamsGroupRecordTaskIds[] {
  return tasks.map((task) => ({
    subtopologyId: task.subtopologyId,
    partitions: [...task.partitions],
    assignmentEpochs: task.partitions.map(() => 0),
  }));
}

export function streamsHeartbeatError(
  errorCode: number,
  memberId = '',
  memberEpoch = 0,
): KafkaStreamsGroupHeartbeatResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    errorMessage: null,
    memberId,
    memberEpoch,
    heartbeatIntervalMs: 0,
    acceptableRecoveryLagLegacy: 10,
    taskOffsetIntervalMs: 0,
    acceptableRecoveryLag: 10n,
    status: [],
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    topologyDescriptionRequired: false,
    endpointInformationEpoch: 0,
    partitionsByUserEndpoint: null,
  };
}

export function streamsHeartbeatSuccess(
  memberId: string,
  assignment: StreamsGroupMemberAssignment | null,
  heartbeatIntervalMs: number,
  apiVersion: number,
  includeAssignment: boolean,
  memberEpochOverride?: number,
): KafkaStreamsGroupHeartbeatResponse {
  const toTasks = (tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.map(({ subtopologyId, partitions }) => ({
    subtopologyId,
    partitions: [...partitions],
  }));
  return {
    throttleTimeMs: 0,
    errorCode: 0,
    errorMessage: null,
    memberId,
    memberEpoch: memberEpochOverride ?? assignment?.memberEpoch ?? -1,
    heartbeatIntervalMs,
    ...(apiVersion === 0 ? { acceptableRecoveryLagLegacy: 10 } : { acceptableRecoveryLag: 10n }),
    taskOffsetIntervalMs: heartbeatIntervalMs > 0 ? 1_000 : 0,
    status: [],
    activeTasks: includeAssignment && assignment ? toTasks(assignment.activeTasks) : null,
    standbyTasks: includeAssignment && assignment ? toTasks(assignment.standbyTasks) : null,
    warmupTasks: includeAssignment && assignment ? toTasks(assignment.warmupTasks) : null,
    ...(apiVersion >= 1 ? { topologyDescriptionRequired: false } : {}),
    endpointInformationEpoch: 0,
    partitionsByUserEndpoint: null,
  };
}

export function validateStreamsGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaStreamsGroupHeartbeatRequest,
): number {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1) {
    return unsupportedVersion;
  }
  if (!request.groupId || !request.memberId) {
    return invalidGroupId;
  }
  if (request.memberEpoch < -2 || request.endpointInformationEpoch < -1 ||
    request.instanceId === '' || request.rackId === '' || request.rebalanceTimeoutMs < -1) {
    return invalidRequest;
  }
  if (request.memberEpoch === -2 && request.instanceId === null) {
    return invalidRequest;
  }
  if (request.memberEpoch === 0 && (!request.topology || request.rebalanceTimeoutMs <= 0 ||
    (request.activeTasks?.length ?? 0) > 0 || (request.standbyTasks?.length ?? 0) > 0 ||
    (request.warmupTasks?.length ?? 0) > 0)) {
    return invalidRequest;
  }
  const ownedTasks = [request.activeTasks, request.standbyTasks, request.warmupTasks];
  if (ownedTasks.some((tasks) => tasks !== null) && ownedTasks.some((tasks) => tasks === null)) {
    return invalidRequest;
  }
  if (request.taskOffsets?.some(({ subtopologyId, partition }) => !subtopologyId || partition < 0) ||
    request.taskEndOffsets?.some(({ subtopologyId, partition }) => !subtopologyId || partition < 0)) {
    return invalidRequest;
  }
  return 0;
}

export function validateStreamsGroupTopology(topology: KafkaStreamsGroupTopology): number {
  if (!Number.isInteger(topology.epoch) || topology.epoch < 0 ||
    topology.subtopologies.length === 0 ||
    new Set(topology.subtopologies.map(({ subtopologyId }) => subtopologyId)).size !== topology.subtopologies.length ||
    topology.subtopologies.some((subtopology) => !subtopology.subtopologyId ||
      subtopology.sourceTopics.some((topic) => !topic) || subtopology.sourceTopicRegex.some((pattern) =>
        !pattern || !compileConsumerGroupRegex(pattern)) ||
      subtopology.repartitionSinkTopics.some((topic) => !topic) ||
      [...subtopology.stateChangelogTopics, ...subtopology.repartitionSourceTopics].some((topic) =>
        !topic.name || !Number.isInteger(topic.partitions) || topic.partitions < 0 ||
        topic.replicationFactor < 0 || topic.topicConfigs.some(({ key }) => !key)))) {
    return invalidRequest;
  }
  return 0;
}

export function computeStreamsGroupTargetAssignments(
  group: StreamsGroupState,
  logManager: KafkaLogManager,
): {
  readonly assignments: Map<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>;
  readonly validatedTopologyEpoch: number;
  readonly metadataHash: bigint;
} {
  const members = [...group.members.values()]
    .filter((member) => member.metadata !== null)
    .map((member) => member.metadata?.memberId ?? '')
    .filter(Boolean)
    .sort(compareKafkaStrings);
  const tasksByMember = new Map(members.map((memberId) => [memberId, new Map<string, number[]>()]));
  const topology = group.topology;
  let ready = topology !== null;
  let hash = 0xcbf29ce484222325n;
  const hashInput = JSON.stringify(topology);
  for (let index = 0; index < (hashInput?.length ?? 0); index += 1) {
    hash ^= BigInt(hashInput?.charCodeAt(index) ?? 0);
    hash = BigInt.asUintN(64, hash * 0x100000001b3n);
  }
  if (topology) {
    const topicNames = logManager.listTopics().map(({ name }) => name);
    const internalTopics = topology.subtopologies.flatMap((subtopology) => [
      ...subtopology.stateChangelogTopics,
      ...subtopology.repartitionSourceTopics,
    ]);
    for (const topic of internalTopics) {
      const count = logManager.getTopicPartitionMetadata(topic.name).length;
      if (count === 0) {
        ready = false;
      }
      hash ^= BigInt(count);
      hash = BigInt.asUintN(64, hash * 0x100000001b3n);
    }
    if (ready && members.length > 0) {
      for (const subtopology of topology.subtopologies) {
        const sourceNames = new Set(subtopology.sourceTopics);
        for (const pattern of subtopology.sourceTopicRegex) {
          const regex = compileConsumerGroupRegex(pattern);
          if (!regex) {
            ready = false;
            break;
          }
          for (const topicName of topicNames) {
            if (regex.matches(topicName)) {
              sourceNames.add(topicName);
            }
          }
        }
        for (const topic of subtopology.repartitionSourceTopics) {
          sourceNames.add(topic.name);
        }
        let taskCount = 0;
        for (const topicName of sourceNames) {
          const count = logManager.getTopicPartitionMetadata(topicName).length;
          if (count === 0) {
            ready = false;
          }
          taskCount = Math.max(taskCount, count);
          hash ^= BigInt(count);
          hash = BigInt.asUintN(64, hash * 0x100000001b3n);
        }
        if (!ready) {
          break;
        }
        for (let partition = 0; partition < taskCount; partition += 1) {
          const memberId = members[partition % members.length];
          if (!memberId) {
            continue;
          }
          const tasks = tasksByMember.get(memberId);
          if (!tasks) {
            continue;
          }
          const partitions = tasks.get(subtopology.subtopologyId) ?? [];
          partitions.push(partition);
          tasks.set(subtopology.subtopologyId, partitions);
        }
      }
    }
  }
  if (!ready) {
    for (const tasks of tasksByMember.values()) {
      tasks.clear();
    }
  }
  const assignments = new Map<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>();
  for (const [memberId, tasks] of tasksByMember) {
    assignments.set(memberId, {
      activeTasks: [...tasks].sort(([left], [right]) => compareKafkaStrings(left, right))
        .map(([subtopologyId, partitions]) => ({ subtopologyId, partitions })),
      standbyTasks: [],
      warmupTasks: [],
    });
  }
  return {
    assignments,
    validatedTopologyEpoch: ready && topology ? topology.epoch : -1,
    metadataHash: BigInt.asIntN(64, hash),
  };
}
