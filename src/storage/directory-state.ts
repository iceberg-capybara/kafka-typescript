import { randomBytes } from 'node:crypto';
import { dirname } from 'node:path';
import { open, readFile, rename, unlink } from 'node:fs/promises';
import { KafkaProtocolError } from '../errors.js';
import { syncDirectory } from './filesystem.js';

export interface KafkaLocalDirectoryAssignment {
  readonly topicId: string;
  readonly partition: number;
  readonly directoryId: string;
  readonly pathSuffix: string;
}

export interface KafkaPendingDirectoryMove {
  readonly topicId: string;
  readonly topic: string;
  readonly partition: number;
  readonly sourceDirectoryId: string;
  readonly destinationDirectoryId: string;
  readonly pathSuffix: string;
}

interface PersistedDirectoryState {
  readonly version: 1;
  readonly assignments: readonly KafkaLocalDirectoryAssignment[];
  readonly moves: readonly KafkaPendingDirectoryMove[];
}

interface ParsedDirectoryStateInput {
  readonly assignments: readonly unknown[];
  readonly moves: readonly unknown[];
}

export interface KafkaDirectoryState {
  readonly assignments: readonly KafkaLocalDirectoryAssignment[];
  readonly moves: readonly KafkaPendingDirectoryMove[];
}

export async function loadKafkaDirectoryState(
  statePath: string,
  configuredDirectoryIds: ReadonlySet<string>,
): Promise<KafkaDirectoryState> {
  let contents: string;
  try {
    contents = await readFile(statePath, 'utf8');
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return { assignments: [], moves: [] };
    }
    throw new KafkaProtocolError(`Kafka log directory state at ${statePath} could not be read`, { cause });
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(contents) as unknown;
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka log directory state at ${statePath} is invalid JSON`, { cause });
  }
  const state = parseDirectoryStateInput(parsed, statePath);
  return {
    assignments: parseDirectoryAssignments(state.assignments, statePath, configuredDirectoryIds),
    moves: parseDirectoryMoves(state.moves, statePath, configuredDirectoryIds),
  };
}

function parseDirectoryStateInput(value: unknown, statePath: string): ParsedDirectoryStateInput {
  if (!isObjectRecord(value) || value.version !== 1 || !Array.isArray(value.assignments) ||
    !Array.isArray(value.moves) || value.assignments.length > 1_000_000 || value.moves.length > 100_000) {
    throw new KafkaProtocolError(`Kafka log directory state at ${statePath} has an invalid format`);
  }
  return { assignments: value.assignments, moves: value.moves };
}

function parseDirectoryAssignments(
  values: readonly unknown[],
  statePath: string,
  configuredDirectoryIds: ReadonlySet<string>,
): KafkaLocalDirectoryAssignment[] {
  const assignments: KafkaLocalDirectoryAssignment[] = [];
  const assignmentKeys = new Set<string>();
  for (const value of values) {
    if (!isObjectRecord(value) || typeof value.topicId !== 'string' || value.topicId.length === 0 ||
      !isPartitionNumber(value.partition) || typeof value.directoryId !== 'string' ||
      !configuredDirectoryIds.has(value.directoryId) || (value.pathSuffix !== '' &&
        value.pathSuffix !== logDirectoryPathSuffix(value.directoryId))) {
      throw new KafkaProtocolError(`Kafka log directory assignment in ${statePath} is invalid`);
    }
    const assignment = value as unknown as KafkaLocalDirectoryAssignment;
    const key = partitionDirectoryStateKey(assignment.topicId, assignment.partition);
    if (assignmentKeys.has(key)) {
      throw new KafkaProtocolError(`Kafka log directory state repeats ${assignment.topicId}-${assignment.partition}`);
    }
    assignmentKeys.add(key);
    assignments.push(assignment);
  }
  return assignments;
}

function parseDirectoryMoves(
  values: readonly unknown[],
  statePath: string,
  configuredDirectoryIds: ReadonlySet<string>,
): KafkaPendingDirectoryMove[] {
  const moves: KafkaPendingDirectoryMove[] = [];
  const moveKeys = new Set<string>();
  for (const value of values) {
    if (!isObjectRecord(value) || typeof value.topicId !== 'string' || value.topicId.length === 0 ||
      typeof value.topic !== 'string' || value.topic.length === 0 || !isPartitionNumber(value.partition) ||
      typeof value.sourceDirectoryId !== 'string' || !configuredDirectoryIds.has(value.sourceDirectoryId) ||
      typeof value.destinationDirectoryId !== 'string' || !configuredDirectoryIds.has(value.destinationDirectoryId) ||
      value.sourceDirectoryId === value.destinationDirectoryId ||
      value.pathSuffix !== logDirectoryPathSuffix(value.destinationDirectoryId)) {
      throw new KafkaProtocolError(`Kafka log directory move in ${statePath} is invalid`);
    }
    const move = value as unknown as KafkaPendingDirectoryMove;
    const key = partitionDirectoryStateKey(move.topicId, move.partition);
    if (moveKeys.has(key)) {
      throw new KafkaProtocolError(`Kafka log directory state repeats move ${move.topicId}-${move.partition}`);
    }
    moveKeys.add(key);
    moves.push(move);
  }
  return moves;
}

export async function saveKafkaDirectoryState(
  statePath: string,
  assignments: readonly KafkaLocalDirectoryAssignment[],
  moves: readonly KafkaPendingDirectoryMove[],
): Promise<void> {
  const state: PersistedDirectoryState = {
    version: 1,
    assignments: [...assignments].sort((left, right) => partitionDirectoryStateKey(left.topicId, left.partition)
      .localeCompare(partitionDirectoryStateKey(right.topicId, right.partition))),
    moves: [...moves].sort((left, right) => partitionDirectoryStateKey(left.topicId, left.partition)
      .localeCompare(partitionDirectoryStateKey(right.topicId, right.partition))),
  };
  const temporaryPath = `${statePath}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
  const file = await open(temporaryPath, 'wx');
  try {
    await file.writeFile(JSON.stringify(state) + '\n', 'utf8');
    await file.sync();
  } catch (cause) {
    await file.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    throw new KafkaProtocolError('Kafka log directory state could not be written', { cause });
  }
  await file.close();
  try {
    await rename(temporaryPath, statePath);
    await syncDirectory(dirname(statePath));
  } catch (cause) {
    await unlink(temporaryPath).catch(() => undefined);
    throw new KafkaProtocolError('Kafka log directory state could not be committed', { cause });
  }
}

export function partitionDirectoryStateKey(topicId: string, partition: number): string {
  return `${topicId}\u0000${partition}`;
}

export function logDirectoryPathSuffix(directoryId: string): string {
  return `.dir-${directoryId}`;
}

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPartitionNumber(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0 && (value as number) <= 0x7fff_ffff;
}
