import { open, readFile, rename, unlink, type FileHandle } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import { kafka44FeatureCapabilities, kafka44FeatureCapabilityMap } from '../protocol/features.js';
import {
  decodeUpdateFeaturesRequest,
  encodeUpdateFeaturesResponse,
  type KafkaUpdateFeatureResult,
  updateFeaturesMaxVersion,
} from '../protocol/update-features.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import type { KafkaStorageIdentity } from '../storage/storage-format.js';
import type {
  KafkaLogManager,
  KafkaPartitionChangeRequest,
  KafkaPartitionChangeResult,
} from '../storage/log-manager.js';
import type {
  KafkaBrokerRegistrationChangeRecord,
  KafkaBrokerRegistrationRecord,
  KafkaControllerRegistrationRecord,
  KafkaFeatureLevelRecord,
  KafkaPartitionRecord,
} from '../protocol/metadata-record.js';
import {
  controllerRegistrationMaxVersion,
  decodeControllerRegistrationRequest,
  decodeUnregisterControllerRequest,
  encodeControllerLifecycleResponse,
  unregisterControllerMaxVersion,
} from '../protocol/controller-lifecycle.js';
import {
  brokerHeartbeatMaxVersion,
  brokerRegistrationMaxVersion,
  decodeBrokerHeartbeatRequest,
  decodeBrokerRegistrationRequest,
  decodeUnregisterBrokerRequest,
  encodeBrokerHeartbeatResponse,
  encodeBrokerRegistrationResponse,
  encodeUnregisterBrokerResponse,
  unregisterBrokerMaxVersion,
} from '../protocol/broker-lifecycle.js';
import {
  decodeAllocateProducerIdsRequest,
  encodeAllocateProducerIdsResponse,
} from '../protocol/producer-id.js';
import {
  encodeVoteResponse,
  type KafkaVoteRequest,
  type KafkaVoteResponse,
} from './protocol.js';
import { KafkaRaftPeerClient } from './peer-client.js';
import {
  assignReplicasToDirsMaxVersion,
  decodeAssignReplicasToDirsRequest,
  encodeAssignReplicasToDirsResponse,
  type KafkaAssignReplicasToDirsResponse,
} from '../protocol/assign-replicas-to-dirs.js';
import {
  encodeBeginQuorumEpochResponse,
  encodeEndQuorumEpochResponse,
  type KafkaBeginQuorumEpochRequest,
  type KafkaEndQuorumEpochRequest,
} from './epoch-protocol.js';
import {
  encodeRaftFetchResponseV12,
  type KafkaRaftFetchPartitionResponse,
  type KafkaRaftFetchRequest,
} from './fetch-protocol.js';
import {
  decodeFetchSnapshotRequest,
  encodeFetchSnapshotResponse,
  fetchSnapshotMaxVersion,
  fetchSnapshotMinVersion,
  positionOutOfRangeErrorCode,
  snapshotNotFoundErrorCode,
} from './fetch-snapshot-protocol.js';
import {
  encodeAlterPartitionResponseV2,
  type KafkaAlterPartitionRequest,
  type KafkaAlterPartitionResponse,
} from './alter-partition-protocol.js';
import {
  decodeElectLeadersRequest,
  encodeElectLeadersResponse,
  preferredLeaderElection,
  uncleanLeaderElection,
  type KafkaElectLeadersPartitionResult,
  type KafkaElectLeadersTopicPartitions,
} from '../protocol/elect-leaders.js';
import {
  decodeAlterPartitionReassignmentsRequest,
  decodeListPartitionReassignmentsRequest,
  encodeAlterPartitionReassignmentsResponse,
  encodeListPartitionReassignmentsResponse,
  type KafkaAlterPartitionReassignmentsResponse,
  type KafkaListPartitionReassignmentsResponse,
  type KafkaReassignablePartitionResult,
} from '../protocol/partition-reassignments.js';
import {
  decodeDescribeQuorumRequest,
  describeQuorumMaxVersion,
  describeQuorumMinVersion,
  encodeDescribeQuorumResponse,
  type KafkaDescribeQuorumPartition,
  type KafkaDescribeQuorumReplicaState,
} from '../protocol/describe-quorum.js';
import {
  decodeAddRaftVoterRequest,
  decodeRemoveRaftVoterRequest,
  decodeUpdateRaftVoterRequest,
  encodeAddRaftVoterResponse,
  encodeRemoveRaftVoterResponse,
  encodeUpdateRaftVoterResponse,
  type KafkaAddRaftVoterRequest,
  type KafkaAddRaftVoterResponse,
  type KafkaRemoveRaftVoterRequest,
  type KafkaRemoveRaftVoterResponse,
  type KafkaUpdateRaftVoterRequest,
  type KafkaUpdateRaftVoterResponse,
} from '../protocol/raft-voters.js';

const quorumStateFilename = 'quorum-state';
const noDirectoryId = 'AAAAAAAAAAAAAAAAAAAAAA';
const inconsistentClusterId = 104;
const fencedLeaderEpoch = 74;
const invalidRequest = 42;
const invalidVoterKey = 125;
const unknownLeaderEpoch = 75;
const notLeaderOrFollower = 6;
const messageTooLarge = 10;
const notController = 41;
const requestTimedOut = 7;
const invalidUpdateVersion = 95;
const featureUpdateFailed = 96;
const clusterAuthorizationFailed = 31;
const brokerNotAvailable = 8;
const staleBrokerEpoch = 77;
const brokerIdNotRegistered = 109;
const invalidRegistration = 117;
const duplicateBrokerRegistration = 121;
const unsupportedVersion = 35;
const unknownTopicId = 100;
const ineligibleReplica = 107;
const newLeaderElected = 108;
const unknownTopicOrPartition = 3;
const invalidReplicationFactor = 38;
const invalidReplicaAssignment = 39;
const noReassignmentInProgress = 85;
const duplicateVoter = 126;
const voterNotFound = 127;
const controllerIdNotRegistered = 136;
const assignReplicasBrokerIdNotRegistered = 102;
const directoryAssignmentMetadataVersion = 17;
const preferredLeaderNotAvailable = 80;
const eligibleLeadersNotAvailable = 83;
const electionNotNeeded = 84;
const electionTimeoutMs = 1_500;
const heartbeatIntervalMs = 400;
const partitionLeadershipCheckIntervalMs = 1_000;
const brokerContactTimeoutMs = electionTimeoutMs * 2;
const maxPartitionLeadershipBatchSize = 100;
const estimatedPartitionChangeRecordBytes = 8 * 1024;
const observerExpirationMs = 300_000;
const maxMetadataFetchBytes = 8 * 1024 * 1024;
const brokerSessionTimeoutMs = 9_000;
const supportedRegistrationFeatureLevels = kafka44FeatureCapabilityMap;

interface PersistedQuorumState {
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly votedId: number;
  readonly votedDirectoryId: string;
  readonly data_version: 1;
}

class RetryableMetadataSnapshotFetchError extends Error {}

export interface KafkaRaftControllerOptions {
  readonly logDirectory: string;
  readonly identity: KafkaStorageIdentity;
  readonly tls?: KafkaTLSOptions;
}

export class KafkaRaftController {
  private quorumState: PersistedQuorumState;
  private readonly quorumStatePath: string;
  private voterChangeTail: Promise<void> = Promise.resolve();
  private logManager: KafkaLogManager | undefined;
  private stateWriteTail: Promise<void> = Promise.resolve();
  private electionTimer: ReturnType<typeof setTimeout> | undefined;
  private heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  private followerFetchTimer: ReturnType<typeof setTimeout> | undefined;
  private partitionLeadershipTimer: ReturnType<typeof setTimeout> | undefined;
  private electionTask: Promise<void> | undefined;
  private heartbeatTask: Promise<void> | undefined;
  private followerFetchTask: Promise<void> | undefined;
  private partitionLeadershipTask: Promise<void> | undefined;
  private closeTask: Promise<void> | undefined;
  private electionInProgress = false;
  private started = false;
  private closing = false;
  private stopped = false;
  private lastLeaderContactAt = 0;
  private failedHeartbeats = 0;
  private leaderEpochStartOffset = 0n;
  private readonly replicaFetchOffsets = new Map<number, bigint>();
  private readonly voterLastContactAt = new Map<number, number>();
  private readonly replicaLastFetchAt = new Map<number, number>();
  private readonly replicaLastCaughtUpAt = new Map<number, number>();
  private readonly replicaLastLeaderEndOffset = new Map<number, bigint>();
  private readonly brokerLastContactAt = new Map<number, number>();
  private brokerLifecycleTail: Promise<void> = Promise.resolve();

  private constructor(
    private readonly identity: KafkaStorageIdentity,
    initialState: PersistedQuorumState,
    quorumStatePath: string,
    private readonly tls: KafkaTLSOptions | undefined,
  ) {
    this.quorumState = initialState;
    this.quorumStatePath = quorumStatePath;
  }

  static async open(options: KafkaRaftControllerOptions): Promise<KafkaRaftController> {
    const quorumStatePath = join(options.logDirectory, '__cluster_metadata-0', quorumStateFilename);
    const previous = await readQuorumState(quorumStatePath);
    const priorLeaderId = previous?.leaderId ?? -1;
    const quorumState: PersistedQuorumState = {
      leaderId: -1,
      leaderEpoch: previous?.leaderEpoch ?? 0,
      votedId: priorLeaderId >= 0 ? priorLeaderId : previous?.votedId ?? -1,
      votedDirectoryId: previous?.votedDirectoryId ?? noDirectoryId,
      data_version: 1,
    };
    await writeQuorumState(quorumStatePath, quorumState);
    return new KafkaRaftController(options.identity, quorumState, quorumStatePath, options.tls);
  }

  async start(logManager: KafkaLogManager): Promise<void> {
    if (this.started || this.stopped) {
      throw new KafkaProtocolError('Kafka controller is already started or stopped');
    }
    this.started = true;
    this.logManager = logManager;
    logManager.setLeaderEpoch(this.epoch);
    const voters = this.currentVoters;
    const localVoter = voters.find((voter) => voter.nodeId === this.identity.nodeId &&
      voter.directoryId === this.identity.directoryId);
    if (!localVoter) {
      await this.updateQuorumState((state) => {
        const knownVote = voters.find((voter) => voter.nodeId === state.votedId &&
          voter.directoryId === state.votedDirectoryId);
        return {
          ...state,
          leaderId: -1,
          votedId: knownVote?.nodeId ?? -1,
          votedDirectoryId: knownVote?.directoryId ?? noDirectoryId,
        };
      });
      this.scheduleElectionTimeout(0);
      return;
    }
    if (voters.length > 1) {
      logManager.resetMetadataLogHighWatermark(0n);
      await this.updateQuorumState((state) => {
        const knownVote = voters.find((voter) => voter.nodeId === state.votedId &&
          voter.directoryId === state.votedDirectoryId);
        return {
          ...state,
          leaderId: -1,
          votedId: knownVote?.nodeId ?? -1,
          votedDirectoryId: knownVote?.directoryId ?? noDirectoryId,
        };
      });
      this.scheduleElectionTimeout();
      return;
    }
    if (!this.isLeader) {
      await this.updateQuorumState((state) => {
        if (state.leaderEpoch === 0x7fff_ffff) {
          throw new KafkaProtocolError('Kafka controller leader epoch reached INT32_MAX');
        }
        return {
          ...state,
          leaderId: this.identity.nodeId,
          leaderEpoch: state.leaderEpoch + 1,
          votedId: -1,
          votedDirectoryId: noDirectoryId,
        };
      });
    }
    this.leaderEpochStartOffset = logManager.metadataLogEndOffset;
    await logManager.appendLeaderChangeRecord({
      leaderId: this.identity.nodeId,
      voters: this.currentVoters,
      grantingVoters: [this.identity.nodeId],
      epoch: this.epoch,
    });
    this.resetBrokerHeartbeatSessions(logManager);
    this.beginLeaderHeartbeats();
  }

  close(): Promise<void> {
    if (this.closeTask) {
      return this.closeTask;
    }
    const closeTask = this.closeController();
    this.closeTask = closeTask;
    return closeTask;
  }

  private async closeController(): Promise<void> {
    this.closing = true;
    if (this.electionTimer !== undefined) {
      clearTimeout(this.electionTimer);
      this.electionTimer = undefined;
    }
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    if (this.followerFetchTimer !== undefined) {
      clearTimeout(this.followerFetchTimer);
      this.followerFetchTimer = undefined;
    }
    if (this.partitionLeadershipTimer !== undefined) {
      clearTimeout(this.partitionLeadershipTimer);
      this.partitionLeadershipTimer = undefined;
    }
    await Promise.all([
      this.electionTask ?? Promise.resolve(),
      this.heartbeatTask ?? Promise.resolve(),
      this.followerFetchTask ?? Promise.resolve(),
      this.partitionLeadershipTask ?? Promise.resolve(),
    ]);
    if (this.isLeader && this.currentVoters.length > 1) {
      await this.sendEndQuorumEpochRequests();
    }
    this.stopped = true;
    await this.stateWriteTail;
  }

  get epoch(): number {
    return this.quorumState.leaderEpoch;
  }

  get leaderId(): number {
    return this.quorumState.leaderId;
  }

  get isLeader(): boolean {
    return this.quorumState.leaderId === this.identity.nodeId;
  }

  get leaderEndpoint(): KafkaControllerEndpoint | undefined {
    const leader = this.currentVoters.find((voter) => voter.nodeId === this.leaderId);
    return leader?.endpoints.find((endpoint) => endpoint.name === this.identity.controllerEndpoint.name);
  }

  async handleAllocateProducerIdsRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion !== 0) {
      throw new KafkaProtocolError(`AllocateProducerIds API version ${apiVersion} is not supported`);
    }
    const request = decodeAllocateProducerIdsRequest(body);
    const failure = (errorCode: number): Uint8Array => encodeAllocateProducerIdsResponse({
      throttleTimeMs: 0,
      errorCode,
      producerIdStart: -1n,
      producerIdLen: 0,
    });
    if (!authorized) {
      return failure(clusterAuthorizationFailed);
    }
    const logManager = this.logManager;
    if (!logManager) {
      return failure(brokerNotAvailable);
    }
    if (!logManager.getConfiguredBrokerIds().includes(request.brokerId)) {
      return failure(102);
    }
    if (!this.isLeader || !this.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    const registration = logManager.getBrokerRegistration(request.brokerId);
    if (!registration || registration.brokerEpoch !== request.brokerEpoch) {
      return failure(staleBrokerEpoch);
    }
    try {
      const allocation = await logManager.allocateProducerIdBlock(request.brokerId, request.brokerEpoch);
      return encodeAllocateProducerIdsResponse({
        throttleTimeMs: 0,
        errorCode: 0,
        ...allocation,
      });
    } catch (cause) {
      if (cause instanceof KafkaBrokerError) {
        return failure(cause.errorCode);
      }
      return failure(requestTimedOut);
    }
  }

  async handleControllerRegistrationRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion < 0 || apiVersion > controllerRegistrationMaxVersion) {
      throw new KafkaProtocolError(`ControllerRegistration API version ${apiVersion} is not supported`);
    }
    const response = (errorCode: number, errorMessage: string | null = null): Uint8Array =>
      encodeControllerLifecycleResponse({ throttleTimeMs: 0, errorCode, errorMessage });
    let request;
    try {
      request = decodeControllerRegistrationRequest(apiVersion, body);
    } catch {
      return response(invalidRequest, 'ControllerRegistration request is malformed.');
    }
    if (!authorized) {
      return response(clusterAuthorizationFailed,
        'The authenticated principal is not authorized to register controllers.');
    }
    const logManager = this.logManager;
    if (!logManager) {
      return response(brokerNotAvailable, 'The Kafka controller is not ready.');
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return response(notController, 'This node is not the active Kafka controller.');
      }
      if (logManager.getFeatureLevel('metadata.version') < 15) {
        return response(unsupportedVersion, 'The current metadata.version does not support controller registration.');
      }
      const record: KafkaControllerRegistrationRecord = {
        type: 'controller-registration',
        controllerId: request.controllerId,
        incarnationId: request.incarnationId,
        zkMigrationReady: false,
        endpoints: request.listeners,
        features: request.features,
      };
      try {
        await logManager.appendControllerRegistrationRecord(record, 30_000);
        return response(0);
      } catch {
        return response(requestTimedOut, 'Controller registration did not commit before the request timed out.');
      }
    });
  }

  async handleUnregisterControllerRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion < 0 || apiVersion > unregisterControllerMaxVersion) {
      throw new KafkaProtocolError(`UnregisterController API version ${apiVersion} is not supported`);
    }
    const response = (errorCode: number, errorMessage: string | null = null): Uint8Array =>
      encodeControllerLifecycleResponse({ throttleTimeMs: 0, errorCode, errorMessage });
    let request;
    try {
      request = decodeUnregisterControllerRequest(apiVersion, body);
    } catch {
      return response(invalidRequest, 'UnregisterController request is malformed.');
    }
    if (!authorized) {
      return response(clusterAuthorizationFailed,
        'The authenticated principal is not authorized to unregister controllers.');
    }
    const logManager = this.logManager;
    if (!logManager) {
      return response(brokerNotAvailable, 'The Kafka controller is not ready.');
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return response(notController, 'This node is not the active Kafka controller.');
      }
      if (logManager.getFeatureLevel('metadata.version') < 33) {
        return response(unsupportedVersion, 'The current metadata.version does not support controller unregistration.');
      }
      if (request.controllerId === this.identity.nodeId) {
        return response(invalidRequest, 'The active controller cannot unregister itself.');
      }
      try {
        const result = await logManager.unregisterController(request.controllerId, 30_000);
        if (result === 'not-registered') {
          return response(controllerIdNotRegistered, `Controller ID ${request.controllerId} is not registered.`);
        }
        if (result === 'timeout') {
          return response(requestTimedOut, `Controller ID ${request.controllerId} unregistration timed out.`);
        }
        return response(0);
      } catch {
        return response(requestTimedOut, `Controller ID ${request.controllerId} unregistration timed out.`);
      }
    });
  }

  async handleBrokerRegistrationRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion < 0 || apiVersion > brokerRegistrationMaxVersion) {
      throw new KafkaProtocolError(`BrokerRegistration API version ${apiVersion} is not supported`);
    }
    const request = decodeBrokerRegistrationRequest(apiVersion, body);
    const failure = (errorCode: number): Uint8Array => encodeBrokerRegistrationResponse({
      throttleTimeMs: 0,
      errorCode,
      brokerEpoch: -1n,
    });
    if (!authorized) {
      return failure(clusterAuthorizationFailed);
    }
    const logManager = this.logManager;
    if (!logManager) {
      return failure(brokerNotAvailable);
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return failure(notController);
      }
      if (request.clusterId !== this.identity.clusterId) {
        return failure(inconsistentClusterId);
      }
      if (!logManager.getConfiguredBrokerIds().includes(request.brokerId)) {
        return failure(brokerIdNotRegistered);
      }
      if (request.isMigratingZkBroker || request.logDirs.length === 0 ||
        request.listeners.some((listener) => listener.port === 0)) {
        return failure(invalidRegistration);
      }
      const requestedFeatures = new Map(request.features.map((feature) => [feature.name, feature]));
      for (const [name, finalizedVersion] of supportedRegistrationFeatureLevels) {
        const feature = requestedFeatures.get(name);
        if (!feature || feature.minSupportedVersion > finalizedVersion ||
          feature.maxSupportedVersion < finalizedVersion) {
          return failure(unsupportedVersion);
        }
      }

      const existing = logManager.getAppliedBrokerRegistration(request.brokerId);
      const sameIncarnation = existing?.incarnationId === request.incarnationId;
      const lastContactAt = this.brokerLastContactAt.get(request.brokerId);
      const sessionIsActive = lastContactAt !== undefined &&
        Math.max(0, Date.now() - lastContactAt) < brokerSessionTimeoutMs;
      if (existing && !sameIncarnation && sessionIsActive && !existing.inControlledShutdown) {
        return failure(duplicateBrokerRegistration);
      }
      const brokerEpoch = sameIncarnation && existing ? existing.brokerEpoch : 0n;
      const record: KafkaBrokerRegistrationRecord = {
        type: 'broker-registration',
        brokerId: request.brokerId,
        incarnationId: request.incarnationId,
        brokerEpoch,
        endpoints: request.listeners,
        features: request.features,
        rack: request.rack,
        fenced: sameIncarnation && existing ? existing.fenced : true,
        inControlledShutdown: false,
        isMigratingZkBroker: false,
        logDirs: request.logDirs,
        cordonedLogDirs: null,
      };
      try {
        const appended = await logManager.appendBrokerRegistrationRecord(record, 30_000, !sameIncarnation);
        this.brokerLastContactAt.set(request.brokerId, Date.now());
        return encodeBrokerRegistrationResponse({
          throttleTimeMs: 0,
          errorCode: 0,
          brokerEpoch: appended.brokerEpoch,
        });
      } catch {
        return failure(requestTimedOut);
      }
    });
  }

  async handleAssignReplicasToDirsRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    const failure = (errorCode: number): Uint8Array => encodeAssignReplicasToDirsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      directories: [],
    });
    if (apiVersion < 0 || apiVersion > assignReplicasToDirsMaxVersion) {
      throw new KafkaProtocolError(`AssignReplicasToDirs API version ${apiVersion} is not supported`);
    }
    const request = decodeAssignReplicasToDirsRequest(apiVersion, body);
    if (!authorized) {
      return failure(clusterAuthorizationFailed);
    }
    const logManager = this.logManager;
    if (!logManager) {
      return failure(brokerNotAvailable);
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return failure(notController);
      }
      if (logManager.getFeatureLevel('metadata.version') < directoryAssignmentMetadataVersion) {
        return failure(unsupportedVersion);
      }
      const registration = logManager.getBrokerRegistration(request.brokerId);
      if (!registration) {
        return failure(assignReplicasBrokerIdNotRegistered);
      }
      if (request.brokerEpoch !== -1n && request.brokerEpoch !== registration.brokerEpoch) {
        return failure(staleBrokerEpoch);
      }

      const responseDirectories = request.directories.map((directory) => ({
        id: directory.id,
        topics: directory.topics.map((topic) => ({
          topicId: topic.topicId,
          partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
        })),
      }));
      const occurrences = new Map<string, number>();
      for (const directory of request.directories) {
        for (const topic of directory.topics) {
          for (const { partitionIndex } of topic.partitions) {
            const key = `${topic.topicId}:${partitionIndex}`;
            occurrences.set(key, (occurrences.get(key) ?? 0) + 1);
          }
        }
      }
      const pending: Array<{
        readonly response: { partitionIndex: number; errorCode: number };
        readonly change: KafkaPartitionChangeRequest;
      }> = [];
      const activeBroker = (brokerId: number): boolean => {
        const broker = logManager.getBrokerRegistration(brokerId);
        return broker !== undefined && !broker.fenced && !broker.inControlledShutdown;
      };
      const hasOnlinePartitionDirectory = (
        partition: KafkaPartitionRecord,
        brokerId: number,
        directories: readonly string[],
      ): boolean => {
        const replicaIndex = partition.replicas.indexOf(brokerId);
        const broker = logManager.getBrokerRegistration(brokerId);
        if (replicaIndex < 0 || !broker || broker.logDirs.length === 0) {
          return false;
        }
        const assignedDirectoryId = directories[replicaIndex];
        const directoryId = assignedDirectoryId === undefined || assignedDirectoryId === noDirectoryId
          ? broker.logDirs[0]
          : assignedDirectoryId;
        return directoryId !== undefined && broker.logDirs.includes(directoryId);
      };

      for (let directoryIndex = 0; directoryIndex < request.directories.length; directoryIndex += 1) {
        const requestDirectory = request.directories[directoryIndex];
        const responseDirectory = responseDirectories[directoryIndex];
        if (!requestDirectory || !responseDirectory) {
          continue;
        }
        const directoryIsOffline = !registration.logDirs.includes(requestDirectory.id);
        for (let topicIndex = 0; topicIndex < requestDirectory.topics.length; topicIndex += 1) {
          const requestTopic = requestDirectory.topics[topicIndex];
          const responseTopic = responseDirectory.topics[topicIndex];
          if (!requestTopic || !responseTopic) {
            continue;
          }
          const topicName = logManager.getTopicName(requestTopic.topicId);
          for (let partitionIndex = 0; partitionIndex < requestTopic.partitions.length; partitionIndex += 1) {
            const requestPartition = requestTopic.partitions[partitionIndex];
            const responsePartition = responseTopic.partitions[partitionIndex];
            if (!requestPartition || !responsePartition) {
              continue;
            }
            const key = `${requestTopic.topicId}:${requestPartition.partitionIndex}`;
            if ((occurrences.get(key) ?? 0) > 1) {
              responsePartition.errorCode = invalidRequest;
              continue;
            }
            if (topicName === undefined) {
              responsePartition.errorCode = unknownTopicId;
              continue;
            }
            const current = logManager.getPartitionRecord(requestTopic.topicId, requestPartition.partitionIndex);
            if (!current) {
              responsePartition.errorCode = unknownTopicOrPartition;
              continue;
            }
            const replicaIndex = current.replicas.indexOf(request.brokerId);
            if (replicaIndex < 0) {
              responsePartition.errorCode = notLeaderOrFollower;
              continue;
            }

            const directories = current.directories.length === 0
              ? current.replicas.map(() => noDirectoryId)
              : [...current.directories];
            if (directories.length !== current.replicas.length) {
              responsePartition.errorCode = invalidRequest;
              continue;
            }
            directories[replicaIndex] = requestDirectory.id;
            let isr: readonly number[] | undefined;
            let leader: number | undefined;
            if (directoryIsOffline) {
              const nextIsr = current.isr.filter((replicaId) => replicaId !== request.brokerId);
              const eligibleLeader = nextIsr.find((replicaId) => activeBroker(replicaId) &&
                hasOnlinePartitionDirectory(current, replicaId, directories));
              const nextLeader = current.leader !== request.brokerId &&
                nextIsr.includes(current.leader) && activeBroker(current.leader) &&
                hasOnlinePartitionDirectory(current, current.leader, directories)
                ? current.leader
                : eligibleLeader ?? -1;
              isr = nextIsr.length !== current.isr.length ? nextIsr : undefined;
              leader = nextLeader !== current.leader ? nextLeader : undefined;
            }
            const change: KafkaPartitionChangeRequest = {
              topicId: current.topicId,
              partitionId: current.partitionId,
              expectedLeaderEpoch: current.leaderEpoch,
              expectedPartitionEpoch: current.partitionEpoch,
              directories,
              ...(isr === undefined ? {} : { isr }),
              ...(leader === undefined ? {} : { leader }),
            };
            pending.push({ response: responsePartition, change });
          }
        }
      }

      if (pending.length > 0) {
        try {
          const results = await logManager.commitPartitionChanges(pending.map(({ change }) => change));
          for (let index = 0; index < pending.length; index += 1) {
            const item = pending[index];
            const result = results[index];
            if (!item || !result) {
              throw new KafkaProtocolError(`AssignReplicasToDirs result ${index} is missing`);
            }
            item.response.errorCode = result.status === 'updated'
              ? 0
              : result.status === 'stale'
                ? newLeaderElected
                : result.status === 'timeout'
                  ? requestTimedOut
                  : unknownTopicOrPartition;
          }
        } catch (cause) {
          if (cause instanceof KafkaMetadataCommitTimeoutError) {
            for (const { response } of pending) {
              response.errorCode = requestTimedOut;
            }
          } else {
            throw cause;
          }
        }
      }
      const response: KafkaAssignReplicasToDirsResponse = {
        throttleTimeMs: 0,
        errorCode: 0,
        directories: responseDirectories,
      };
      return encodeAssignReplicasToDirsResponse(apiVersion, response);
    });
  }

  async handleBrokerHeartbeatRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion < 0 || apiVersion > brokerHeartbeatMaxVersion) {
      throw new KafkaProtocolError(`BrokerHeartbeat API version ${apiVersion} is not supported`);
    }
    const request = decodeBrokerHeartbeatRequest(apiVersion, body);
    const failure = (errorCode: number): Uint8Array => encodeBrokerHeartbeatResponse({
      throttleTimeMs: 0,
      errorCode,
      isCaughtUp: false,
      isFenced: true,
      shouldShutDown: false,
    });
    if (!authorized) {
      return failure(clusterAuthorizationFailed);
    }
    const logManager = this.logManager;
    if (!logManager) {
      return failure(brokerNotAvailable);
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return failure(notController);
      }
      const registration = logManager.getBrokerRegistration(request.brokerId);
      if (!registration || registration.brokerEpoch !== request.brokerEpoch) {
        return failure(staleBrokerEpoch);
      }
      const registrationOffset = logManager.getBrokerRegistrationRecordOffset(request.brokerId);
      if (registrationOffset === undefined) {
        return failure(staleBrokerEpoch);
      }
      this.brokerLastContactAt.set(request.brokerId, Date.now());
      const isCaughtUp = request.currentMetadataOffset >= registrationOffset;
      const change: KafkaBrokerRegistrationChangeRecord = {
        type: 'broker-registration-change',
        brokerId: request.brokerId,
        brokerEpoch: request.brokerEpoch,
        ...(request.wantShutDown
          ? {
            ...(registration.fenced ? {} : { fenced: 1 as const }),
            ...(registration.inControlledShutdown ? {} : { inControlledShutdown: 1 as const }),
          }
          : request.wantFence
            ? {
              ...(registration.fenced ? {} : { fenced: 1 as const }),
              ...(registration.inControlledShutdown ? { inControlledShutdown: -1 as const } : {}),
            }
            : {
              ...(registration.fenced && isCaughtUp ? { fenced: -1 as const } : {}),
              ...(registration.inControlledShutdown ? { inControlledShutdown: -1 as const } : {}),
            }),
      };
      const hasChange = change.fenced !== undefined || change.inControlledShutdown !== undefined;
      if (hasChange) {
        try {
          await logManager.appendBrokerRegistrationChangeRecord(change, 30_000);
        } catch {
          return failure(requestTimedOut);
        }
      }
      if (request.wantShutDown) {
        this.brokerLastContactAt.delete(request.brokerId);
      }
      const current = logManager.getBrokerRegistration(request.brokerId) ?? registration;
      return encodeBrokerHeartbeatResponse({
        throttleTimeMs: 0,
        errorCode: 0,
        isCaughtUp,
        isFenced: current.fenced,
        shouldShutDown: request.wantShutDown,
      });
    });
  }

  async handleUnregisterBrokerRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion < 0 || apiVersion > unregisterBrokerMaxVersion) {
      throw new KafkaProtocolError(`UnregisterBroker API version ${apiVersion} is not supported`);
    }
    let request;
    try {
      request = decodeUnregisterBrokerRequest(apiVersion, body);
    } catch {
      return encodeUnregisterBrokerResponse({
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'UnregisterBroker request is malformed.',
      });
    }
    const response = (errorCode: number, errorMessage: string | null = null): Uint8Array =>
      encodeUnregisterBrokerResponse({ throttleTimeMs: 0, errorCode, errorMessage });
    if (!authorized) {
      return response(clusterAuthorizationFailed, 'The authenticated principal is not authorized to unregister brokers.');
    }
    const logManager = this.logManager;
    if (!logManager) {
      return response(brokerNotAvailable, 'The Kafka controller is not ready.');
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return response(notController, 'This node is not the active Kafka controller.');
      }
      if (request.brokerId < 0) {
        return response(brokerIdNotRegistered, `Broker ID ${request.brokerId} is not registered.`);
      }
      try {
        const result = await logManager.unregisterBroker(request.brokerId, 30_000);
        if (result === 'not-registered') {
          return response(brokerIdNotRegistered, `Broker ID ${request.brokerId} is not registered.`);
        }
        if (result === 'timeout') {
          return response(requestTimedOut, `Broker ID ${request.brokerId} unregistration timed out.`);
        }
        this.brokerLastContactAt.delete(request.brokerId);
        return response(0);
      } catch {
        return response(requestTimedOut, `Broker ID ${request.brokerId} unregistration timed out.`);
      }
    });
  }

  async handleUpdateFeaturesRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    if (apiVersion < 0 || apiVersion > updateFeaturesMaxVersion) {
      throw new KafkaProtocolError(`UpdateFeatures API version ${apiVersion} is not supported`);
    }
    let request;
    try {
      request = decodeUpdateFeaturesRequest(apiVersion, body);
    } catch {
      return encodeUpdateFeaturesResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'UpdateFeatures request is malformed.',
        results: [],
      });
    }
    const response = (
      errorCode: number,
      errorMessage: string | null,
      results: readonly KafkaUpdateFeatureResult[] = [],
    ): Uint8Array => encodeUpdateFeaturesResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
      results,
    });
    if (!authorized) {
      return response(clusterAuthorizationFailed, 'Cluster authorization failed.');
    }
    const logManager = this.logManager;
    if (!logManager) {
      return response(brokerNotAvailable, 'The Kafka metadata log is unavailable.');
    }
    if (!this.isLeader || !this.hasCurrentMetadataLeader) {
      return response(notController, 'This node is not the active Kafka controller.');
    }

    return this.serializeBrokerLifecycle(async () => {
      const capabilities = new Map<string, (typeof kafka44FeatureCapabilities)[number]>(
        kafka44FeatureCapabilities.map((feature) => [feature.name, feature]),
      );
      const updates = new Map<string, { readonly feature: string; readonly version: number; readonly upgradeType: number }>();
      for (const update of request.featureUpdates) {
        const upgradeType = apiVersion === 0
          ? update.allowDowngrade ? 2 : 1
          : update.upgradeType ?? 1;
        updates.set(update.feature, { feature: update.feature, version: update.maxVersionLevel, upgradeType });
      }

      let updateError: string | undefined;
      const records: KafkaFeatureLevelRecord[] = [];
      const finalizedFeatures = logManager.getFinalizedFeatureLevels();
      for (const update of updates.values()) {
        const capability = capabilities.get(update.feature);
        if (!capability || update.version < capability.minSupportedVersion ||
          update.version > capability.maxSupportedVersion) {
          updateError = `Feature ${update.feature} does not support version level ${update.version}.`;
          break;
        }
        if (update.upgradeType < 1 || update.upgradeType > 3) {
          updateError = `Feature ${update.feature} uses an unsupported upgrade type.`;
          break;
        }
        const currentVersion = finalizedFeatures.get(update.feature) ?? 0;
        if (update.version < currentVersion && update.upgradeType === 1) {
          updateError = `Feature ${update.feature} cannot be downgraded without a downgrade upgrade type.`;
          break;
        }
        if (update.version > currentVersion && update.upgradeType !== 1) {
          updateError = `Feature ${update.feature} cannot be upgraded with a downgrade upgrade type.`;
          break;
        }
        if (update.feature === 'metadata.version' && update.version < currentVersion) {
          updateError = 'metadata.version cannot be downgraded by this controller.';
          break;
        }
        if (update.feature === 'kraft.version') {
          if (update.version !== currentVersion) {
            updateError = 'kraft.version cannot be downgraded or changed by this controller.';
            break;
          }
          continue;
        }
        for (const broker of logManager.getBrokerRegistrations()) {
          const supported = broker.features.find(({ name }) => name === update.feature);
          if (!supported || update.version < supported.minSupportedVersion ||
            update.version > supported.maxSupportedVersion) {
            updateError = `Broker ${broker.brokerId} does not support ${update.feature} version ${update.version}.`;
            break;
          }
        }
        if (updateError) {
          break;
        }
        records.push({ type: 'feature-level', name: update.feature, featureLevel: update.version });
      }
      if (updateError) {
        return response(invalidUpdateVersion, updateError);
      }
      if (!request.validateOnly) {
        try {
          await logManager.appendFeatureLevelRecords(records, request.timeoutMs);
        } catch (cause) {
          if (cause instanceof KafkaMetadataCommitTimeoutError) {
            return response(requestTimedOut, cause.message);
          }
          return response(featureUpdateFailed,
            cause instanceof Error ? cause.message : 'The feature update could not be committed.');
        }
      }
      const results = request.featureUpdates.map(({ feature }) => ({
        feature,
        errorCode: 0,
        errorMessage: null,
      }));
      return response(0, null, results);
    });
  }

  private serializeBrokerLifecycle<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.brokerLifecycleTail.then(operation);
    this.brokerLifecycleTail = result.then(() => undefined, () => undefined);
    return result;
  }

  private resetBrokerHeartbeatSessions(logManager: KafkaLogManager): void {
    this.brokerLastContactAt.clear();
    const now = Date.now();
    for (const registration of logManager.getBrokerRegistrations()) {
      this.brokerLastContactAt.set(registration.brokerId, now);
    }
  }

  private async fenceOneExpiredBroker(): Promise<void> {
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || this.closing || this.stopped) {
      return;
    }
    const now = Date.now();
    for (const registration of logManager.getBrokerRegistrations()) {
      const lastContactAt = this.brokerLastContactAt.get(registration.brokerId);
      if (lastContactAt === undefined || Math.max(0, now - lastContactAt) < brokerSessionTimeoutMs) {
        continue;
      }
      this.brokerLastContactAt.delete(registration.brokerId);
      if (!registration.fenced) {
        await logManager.appendBrokerRegistrationChangeRecord({
          type: 'broker-registration-change',
          brokerId: registration.brokerId,
          brokerEpoch: registration.brokerEpoch,
          fenced: 1,
        }, 1_000).catch(() => undefined);
      }
      return;
    }
  }

  private get currentVoters(): KafkaStorageIdentity['controllerVoters'] {
    return this.logManager?.controllerVoters ?? this.identity.controllerVoters;
  }

  private get localIsVoter(): boolean {
    return this.currentVoters.some((voter) => voter.nodeId === this.identity.nodeId &&
      voter.directoryId === this.identity.directoryId);
  }

  get hasCurrentMetadataLeader(): boolean {
    if (this.currentVoters.length === 1) {
      return this.isLeader;
    }
    const age = Date.now() - this.lastLeaderContactAt;
    return this.isLeader
      ? this.failedHeartbeats < 3 && age <= electionTimeoutMs * 2
      : this.leaderId >= 0 && age <= electionTimeoutMs;
  }

  handleDescribeQuorumRequest(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    if (apiVersion < describeQuorumMinVersion || apiVersion > describeQuorumMaxVersion) {
      throw new KafkaProtocolError(`DescribeQuorum API version ${apiVersion} is not supported`);
    }
    const request = decodeDescribeQuorumRequest(apiVersion, body);
    if (!authorized) {
      return encodeDescribeQuorumResponse(apiVersion, { errorCode: clusterAuthorizationFailed, topics: [] });
    }
    const logManager = this.logManager;
    if (!logManager) {
      return encodeDescribeQuorumResponse(apiVersion, { errorCode: brokerNotAvailable, topics: [] });
    }

    const now = Date.now();
    const voterIds = new Set(this.currentVoters.map(({ nodeId }) => nodeId));
    const topics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map(({ partitionIndex }) => {
        if (topic.name !== '__cluster_metadata' || partitionIndex !== 0) {
          return this.describeQuorumPartitionError(partitionIndex, unknownTopicOrPartition);
        }
        if (!this.isLeader || !this.hasCurrentMetadataLeader) {
          return this.describeQuorumPartitionError(partitionIndex, notLeaderOrFollower);
        }

        const currentVoters = this.currentVoters.map((voter) =>
          this.describeQuorumReplicaState(voter.nodeId, voter.directoryId, logManager, now));
        const observers = [...this.replicaFetchOffsets.keys()]
          .filter((replicaId) => replicaId !== this.identity.nodeId && !voterIds.has(replicaId))
          .filter((replicaId) => {
            const lastFetchAt = this.replicaLastFetchAt.get(replicaId);
            return lastFetchAt !== undefined && now - lastFetchAt <= observerExpirationMs;
          })
          .sort((left, right) => left - right)
          .map((replicaId) => this.describeQuorumReplicaState(replicaId, noDirectoryId, logManager, now));
        const partition: KafkaDescribeQuorumPartition = {
          partitionIndex,
          errorCode: 0,
          leaderId: this.leaderId,
          leaderEpoch: this.epoch,
          highWatermark: logManager.metadataLogHighWatermark,
          currentVoters,
          observers,
        };
        return partition;
      }),
    }));
    const nodes = this.currentVoters.map((voter) => ({
      nodeId: voter.nodeId,
      listeners: voter.endpoints.map(({ name, host, port }) => ({ name, host, port })),
    }));
    return encodeDescribeQuorumResponse(apiVersion, { errorCode: 0, topics, nodes });
  }

  async handleAddRaftVoterRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    const request = decodeAddRaftVoterRequest(apiVersion, body);
    let response: KafkaAddRaftVoterResponse;
    if (!authorized) {
      response = { errorCode: clusterAuthorizationFailed };
    } else if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      response = { errorCode: inconsistentClusterId };
    } else {
      response = await this.queueVoterChange(() => this.addRaftVoter(request));
    }
    return encodeAddRaftVoterResponse(apiVersion, response);
  }

  async handleRemoveRaftVoterRequest(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    const request = decodeRemoveRaftVoterRequest(body);
    let response: KafkaRemoveRaftVoterResponse;
    if (!authorized) {
      response = { errorCode: clusterAuthorizationFailed };
    } else if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      response = { errorCode: inconsistentClusterId };
    } else {
      response = await this.queueVoterChange(() => this.removeRaftVoter(request));
    }
    return encodeRemoveRaftVoterResponse(response);
  }

  async handleUpdateRaftVoterRequest(
    apiVersion: number,
    body: Uint8Array,
  ): Promise<Uint8Array> {
    const request = decodeUpdateRaftVoterRequest(apiVersion, body);
    const response = request.clusterId !== null && request.clusterId !== this.identity.clusterId
      ? { errorCode: inconsistentClusterId, currentLeader: this.currentRaftLeader }
      : await this.queueVoterChange(() => this.updateRaftVoter(request));
    return encodeUpdateRaftVoterResponse(apiVersion, response);
  }

  private async updateRaftVoter(request: KafkaUpdateRaftVoterRequest): Promise<KafkaUpdateRaftVoterResponse> {
    const currentLeader = this.currentRaftLeader;
    if (request.currentLeaderEpoch < this.epoch) {
      return { errorCode: fencedLeaderEpoch, currentLeader };
    }
    if (request.currentLeaderEpoch > this.epoch) {
      return { errorCode: unknownLeaderEpoch, currentLeader };
    }
    if (!this.isLeader) {
      return { errorCode: notLeaderOrFollower, currentLeader };
    }
    if (request.voterId < 0 || request.voterDirectoryId === noDirectoryId ||
      request.minSupportedKRaftVersion < 0 || request.maxSupportedKRaftVersion < 0 ||
      request.maxSupportedKRaftVersion < request.minSupportedKRaftVersion) {
      return { errorCode: invalidRequest, currentLeader };
    }
    const listenerNames = new Set<string>();
    if (request.listeners.length === 0 || request.listeners.some(({ name, host, port }) => {
      const invalid = name.length === 0 || host.length === 0 || !Number.isSafeInteger(port) ||
        port < 1 || port > 0xffff || listenerNames.has(name);
      listenerNames.add(name);
      return invalid;
    }) || !listenerNames.has(this.identity.controllerEndpoint.name)) {
      return { errorCode: invalidRequest, currentLeader };
    }
    const logManager = this.logManager;
    if (!logManager) {
      return { errorCode: brokerNotAvailable, currentLeader };
    }
    if (logManager.metadataLogHighWatermark <= this.leaderEpochStartOffset) {
      return { errorCode: requestTimedOut, currentLeader };
    }
    const kraftVersion = logManager.getFinalizedFeatureLevels().get('kraft.version') ?? 0;
    if (kraftVersion !== 1) {
      return { errorCode: unsupportedVersion, currentLeader };
    }
    if (logManager.voterSetRecordOffset >= logManager.metadataLogHighWatermark) {
      return { errorCode: requestTimedOut, currentLeader };
    }
    if (request.minSupportedKRaftVersion > kraftVersion || request.maxSupportedKRaftVersion < kraftVersion) {
      return { errorCode: invalidRequest, currentLeader };
    }
    const voters = this.currentVoters;
    const target = voters.find((voter) => voter.nodeId === request.voterId &&
      voter.directoryId === request.voterDirectoryId);
    if (!target) {
      return { errorCode: voterNotFound, currentLeader };
    }
    const nextVoters = voters.map((voter) => voter === target
      ? {
        ...voter,
        endpoints: request.listeners.map(({ name, host, port }) => ({ name, host, port })),
        minSupportedKRaftVersion: request.minSupportedKRaftVersion,
        maxSupportedKRaftVersion: request.maxSupportedKRaftVersion,
      }
      : voter);
    await logManager.appendControllerVoterSet(nextVoters);
    return { errorCode: 0, currentLeader: this.currentRaftLeader };
  }

  private get currentRaftLeader(): KafkaUpdateRaftVoterResponse['currentLeader'] {
    const endpoint = this.leaderEndpoint;
    return {
      leaderId: this.leaderId,
      leaderEpoch: this.epoch,
      host: endpoint?.host ?? '',
      port: endpoint?.port ?? 0,
    };
  }

  private async addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<KafkaAddRaftVoterResponse> {
    const logManager = this.logManager;
    if (!logManager) {
      return { errorCode: brokerNotAvailable };
    }
    if (!this.isLeader || !this.hasCurrentMetadataLeader ||
      logManager.metadataLogHighWatermark <= this.leaderEpochStartOffset) {
      return { errorCode: requestTimedOut, errorMessage: 'The current metadata leader has not established a committed high watermark' };
    }
    if (!Number.isSafeInteger(request.timeoutMs) || request.timeoutMs < 0) {
      return { errorCode: invalidRequest, errorMessage: 'TimeoutMs must be a non-negative INT32' };
    }
    if (request.timeoutMs === 0) {
      return { errorCode: requestTimedOut, errorMessage: 'The voter change request timed out immediately' };
    }
    if (logManager.voterSetRecordOffset >= logManager.metadataLogHighWatermark) {
      return { errorCode: requestTimedOut, errorMessage: 'A previous voter change is still pending' };
    }
    const voters = this.currentVoters;
    if (voters.some((voter) => voter.nodeId === request.voterId)) {
      return { errorCode: duplicateVoter, errorMessage: `Voter ${request.voterId} is already in the voter set` };
    }
    const controllerEndpoint = request.listeners.find(({ name }) => name === this.identity.controllerEndpoint.name);
    if (!controllerEndpoint) {
      return { errorCode: invalidRequest, errorMessage: 'The new voter must advertise the active controller listener' };
    }
    let supportedKRaftVersion;
    try {
      supportedKRaftVersion = await new KafkaRaftPeerClient({
        endpoint: controllerEndpoint,
        requestTimeoutMs: Math.min(request.timeoutMs, 5_000),
        ...(this.tls === undefined ? {} : { tls: this.tls }),
      }).getSupportedKRaftVersionRange();
    } catch {
      return { errorCode: requestTimedOut, errorMessage: 'The new voter is not ready to receive requests' };
    }
    if (!supportedKRaftVersion || supportedKRaftVersion.minVersion > 1 || supportedKRaftVersion.maxVersion < 1) {
      return { errorCode: invalidRequest, errorMessage: 'The new voter does not support kraft.version 1' };
    }
    const caughtUpOffset = this.replicaFetchOffsets.get(request.voterId);
    const lastFetchAt = this.replicaLastFetchAt.get(request.voterId);
    const lastCaughtUpAt = this.replicaLastCaughtUpAt.get(request.voterId);
    const leaderEndOffset = logManager.metadataLogEndOffset;
    if (caughtUpOffset === undefined || caughtUpOffset < leaderEndOffset || lastFetchAt === undefined ||
      lastCaughtUpAt === undefined || lastFetchAt < Date.now() - 60 * 60 * 1_000) {
      return { errorCode: requestTimedOut, errorMessage: 'The new voter has not caught up to the metadata log end offset' };
    }
    const nextVoters = [...voters, {
      nodeId: request.voterId,
      directoryId: request.voterDirectoryId,
      endpoints: request.listeners.map(({ name, host, port }) => ({ name, host, port })),
      minSupportedKRaftVersion: supportedKRaftVersion.minVersion,
      maxSupportedKRaftVersion: supportedKRaftVersion.maxVersion,
    }];
    const endOffset = await logManager.appendControllerVoterSet(nextVoters);
    if (request.ackWhenCommitted === false) {
      return { errorCode: 0 };
    }
    return await logManager.waitForMetadataHighWatermark(endOffset, request.timeoutMs)
      ? { errorCode: 0 }
      : { errorCode: requestTimedOut, errorMessage: 'Timed out waiting for the new voter set to commit' };
  }

  private async removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<KafkaRemoveRaftVoterResponse> {
    const logManager = this.logManager;
    if (!logManager) {
      return { errorCode: brokerNotAvailable };
    }
    if (!this.isLeader || !this.hasCurrentMetadataLeader ||
      logManager.metadataLogHighWatermark <= this.leaderEpochStartOffset) {
      return { errorCode: requestTimedOut, errorMessage: 'The current metadata leader has not established a committed high watermark' };
    }
    if (logManager.voterSetRecordOffset >= logManager.metadataLogHighWatermark) {
      return { errorCode: requestTimedOut, errorMessage: 'A previous voter change is still pending' };
    }
    const voters = this.currentVoters;
    const target = voters.find((voter) => voter.nodeId === request.voterId &&
      voter.directoryId === request.voterDirectoryId);
    if (!target) {
      return { errorCode: voterNotFound, errorMessage: `Voter ${request.voterId} is not in the voter set` };
    }
    const nextVoters = voters.filter((voter) => voter !== target);
    if (nextVoters.length === 0) {
      return { errorCode: voterNotFound, errorMessage: 'The last voter cannot be removed' };
    }
    const endOffset = await logManager.appendControllerVoterSet(nextVoters);
    if (!await logManager.waitForMetadataHighWatermark(endOffset, 30_000)) {
      return { errorCode: requestTimedOut, errorMessage: 'Timed out waiting for the new voter set to commit' };
    }
    if (target.nodeId === this.identity.nodeId && target.directoryId === this.identity.directoryId) {
      await this.resignRemovedLeader();
    }
    return { errorCode: 0 };
  }

  private async resignRemovedLeader(): Promise<void> {
    await this.updateQuorumState((state) => ({ ...state, leaderId: -1, votedId: -1, votedDirectoryId: noDirectoryId }));
    this.lastLeaderContactAt = 0;
    this.scheduleElectionTimeout(0);
  }

  private queueVoterChange<Response>(operation: () => Promise<Response>): Promise<Response> {
    const task = this.voterChangeTail.then(operation);
    this.voterChangeTail = task.then(() => undefined, () => undefined);
    return task;
  }

  private describeQuorumPartitionError(partitionIndex: number, errorCode: number): KafkaDescribeQuorumPartition {
    return {
      partitionIndex,
      errorCode,
      leaderId: -1,
      leaderEpoch: -1,
      highWatermark: -1n,
      currentVoters: [],
      observers: [],
    };
  }

  private describeQuorumReplicaState(
    replicaId: number,
    directoryId: string,
    logManager: KafkaLogManager,
    now: number,
  ): KafkaDescribeQuorumReplicaState {
    const local = replicaId === this.identity.nodeId;
    const logEndOffset = local ? logManager.metadataLogEndOffset : this.replicaFetchOffsets.get(replicaId) ?? -1n;
    const lastFetchAt = local ? -1n : BigInt(this.replicaLastFetchAt.get(replicaId) ?? -1);
    const lastCaughtUpAt = BigInt(local ? now : this.replicaLastCaughtUpAt.get(replicaId) ?? -1);
    return {
      replicaId,
      replicaDirectoryId: directoryId,
      logEndOffset,
      lastFetchTimestamp: lastFetchAt,
      lastCaughtUpTimestamp: lastCaughtUpAt,
    };
  }

  async handleBeginQuorumEpochRequest(request: KafkaBeginQuorumEpochRequest): Promise<Uint8Array> {
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return encodeBeginQuorumEpochResponse({ errorCode: inconsistentClusterId, topics: [] });
    }
    if (!this.localIsVoter || request.voterId !== this.identity.nodeId || request.topics.length !== 1 ||
      request.topics[0]?.name !== '__cluster_metadata' || request.topics[0].partitions.length !== 1 ||
      request.topics[0].partitions[0]?.partitionIndex !== 0) {
      return encodeBeginQuorumEpochResponse({ errorCode: invalidRequest, topics: [] });
    }
    const partition = request.topics[0].partitions[0];
    const leader = partition
      ? this.currentVoters.find((voter) => voter.nodeId === partition.leaderId)
      : undefined;
    if (!partition || !leader || partition.leaderEpoch < 0 ||
      partition.voterDirectoryId !== this.identity.directoryId ||
      (request.leaderEndpoints.length > 0 && !request.leaderEndpoints.some((endpoint) => leader.endpoints.some((known) =>
        known.name === endpoint.name && known.host === endpoint.host && known.port === endpoint.port)))) {
      return encodeBeginQuorumEpochResponse({
        errorCode: invalidVoterKey,
        topics: [],
      });
    }

    let errorCode = 0;
    await this.updateQuorumState((state) => {
      if (partition.leaderEpoch < state.leaderEpoch ||
        (partition.leaderEpoch === state.leaderEpoch && state.leaderId >= 0 &&
          state.leaderId !== partition.leaderId) ||
        (partition.leaderEpoch === state.leaderEpoch && state.votedId >= 0 &&
          state.votedId !== partition.leaderId)) {
        errorCode = fencedLeaderEpoch;
        return state;
      }
      return {
        ...state,
        leaderId: partition.leaderId,
        leaderEpoch: partition.leaderEpoch,
        votedId: partition.leaderId,
        votedDirectoryId: leader.directoryId,
      };
    });
    if (errorCode === 0) {
      this.lastLeaderContactAt = Date.now();
      this.failedHeartbeats = 0;
      this.scheduleElectionTimeout();
      this.scheduleFollowerFetch();
    }
    const nodeEndpoints = this.currentLeaderEndpoints();
    return encodeBeginQuorumEpochResponse({
      errorCode: 0,
      topics: [{
        name: '__cluster_metadata',
        partitions: [{
          partitionIndex: partition.partitionIndex,
          errorCode,
          leaderId: this.leaderId,
          leaderEpoch: this.epoch,
        }],
      }],
      ...(nodeEndpoints.length > 0 ? { nodeEndpoints } : {}),
    });
  }

  async handleEndQuorumEpochRequest(request: KafkaEndQuorumEpochRequest): Promise<Uint8Array> {
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return encodeEndQuorumEpochResponse({ errorCode: inconsistentClusterId, topics: [] });
    }
    if (request.topics.length !== 1 || request.topics[0]?.name !== '__cluster_metadata' ||
      request.topics[0].partitions.length !== 1 || request.topics[0].partitions[0]?.partitionIndex !== 0) {
      return encodeEndQuorumEpochResponse({ errorCode: invalidRequest, topics: [] });
    }
    const partition = request.topics[0].partitions[0];
    const leader = partition
      ? this.currentVoters.find((voter) => voter.nodeId === partition.leaderId)
      : undefined;
    let errorCode = 0;
    if (!partition || !leader || partition.leaderEpoch < 0 ||
      (request.leaderEndpoints.length > 0 && !request.leaderEndpoints.some((endpoint) => leader.endpoints.some((known) =>
        known.name === endpoint.name && known.host === endpoint.host && known.port === endpoint.port)))) {
      errorCode = invalidVoterKey;
    } else if (partition.leaderEpoch < this.epoch) {
      errorCode = fencedLeaderEpoch;
    } else if (partition.leaderEpoch > this.epoch) {
      errorCode = unknownLeaderEpoch;
    } else if (partition.leaderId !== this.leaderId) {
      errorCode = fencedLeaderEpoch;
    } else {
      if (this.followerFetchTimer !== undefined) {
        clearTimeout(this.followerFetchTimer);
        this.followerFetchTimer = undefined;
      }
      this.lastLeaderContactAt = Date.now() - electionTimeoutMs;
      this.scheduleElectionTimeout(this.preferredCandidateDelay(partition.preferredCandidates));
    }
    const nodeEndpoints = this.currentLeaderEndpoints();
    return encodeEndQuorumEpochResponse({
      errorCode: 0,
      topics: [{
        name: '__cluster_metadata',
        partitions: [{
          partitionIndex: partition?.partitionIndex ?? 0,
          errorCode,
          leaderId: this.leaderId,
          leaderEpoch: this.epoch,
        }],
      }],
      ...(nodeEndpoints.length > 0 ? { nodeEndpoints } : {}),
    });
  }

  async handleAlterPartitionRequestV2(request: KafkaAlterPartitionRequest): Promise<Uint8Array> {
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return encodeAlterPartitionResponseV2({ errorCode: notController, topics: [] });
    }
    const registration = logManager.getBrokerRegistration(request.brokerId);
    if (!registration || registration.brokerEpoch !== request.brokerEpoch) {
      return encodeAlterPartitionResponseV2({ errorCode: staleBrokerEpoch, topics: [] });
    }
    const responseTopics: KafkaAlterPartitionResponse['topics'][number][] = [];
    const seen = new Set<string>();
    for (const topic of request.topics) {
      const partitions: KafkaAlterPartitionResponse['topics'][number]['partitions'][number][] = [];
      for (const partition of topic.partitions) {
        const key = `${topic.topicId}:${partition.partitionIndex}`;
        const current = logManager.getPartitionRecord(topic.topicId, partition.partitionIndex);
        if (seen.has(key)) {
          partitions.push(alterPartitionResult(partition.partitionIndex, invalidRequest, current));
          continue;
        }
        seen.add(key);
        if (!current) {
          partitions.push(alterPartitionResult(partition.partitionIndex, unknownTopicId));
          continue;
        }
        if (current.leader !== request.brokerId) {
          partitions.push(alterPartitionResult(partition.partitionIndex, notLeaderOrFollower, current));
          continue;
        }
        if (partition.leaderEpoch !== current.leaderEpoch || partition.partitionEpoch !== current.partitionEpoch) {
          partitions.push(alterPartitionResult(
            partition.partitionIndex,
            partition.leaderEpoch !== current.leaderEpoch ? fencedLeaderEpoch : newLeaderElected,
            current,
          ));
          continue;
        }
        if (partition.leaderRecoveryState !== current.leaderRecoveryState ||
          partition.newIsr.length === 0 || new Set(partition.newIsr).size !== partition.newIsr.length ||
          partition.newIsr.some((replica) => !current.replicas.includes(replica)) ||
          !partition.newIsr.includes(current.leader) ||
          partition.newIsr.some((replica) => !this.isReplicaMetadataActive(replica, logManager))) {
          partitions.push(alterPartitionResult(partition.partitionIndex, ineligibleReplica, current));
          continue;
        }
        const completion = completePartitionReassignment(
          current.replicas,
          current.addingReplicas,
          current.removingReplicas,
          partition.newIsr,
        );
        if (sameReplicaSet(partition.newIsr, current.isr) && completion === undefined) {
          partitions.push(alterPartitionResult(partition.partitionIndex, 0, current));
          continue;
        }
        const nextIsr = completion?.isr ?? partition.newIsr;
        const nextLeader = current.leader !== -1 && nextIsr.includes(current.leader)
          ? current.leader
          : completion === undefined
            ? current.leader
            : completion.replicas.find((replica) => nextIsr.includes(replica)) ?? nextIsr[0] as number;
        const leaderChanged = nextLeader !== current.leader;
        const result = await logManager.commitPartitionChange({
          topicId: topic.topicId,
          partitionId: partition.partitionIndex,
          expectedLeaderEpoch: partition.leaderEpoch,
          expectedPartitionEpoch: partition.partitionEpoch,
          isr: nextIsr,
          ...(completion === undefined ? {} : {
            replicas: completion.replicas,
            addingReplicas: [],
            removingReplicas: [],
          }),
          ...(leaderChanged ? { leader: nextLeader } : {}),
          timeoutMs: 5_000,
        });
        const response = alterPartitionCommitResult(partition.partitionIndex, result);
        partitions.push(leaderChanged && result.status === 'updated'
          ? { ...response, errorCode: newLeaderElected }
          : response);
      }
      responseTopics.push({ topicId: topic.topicId, partitions });
    }
    return encodeAlterPartitionResponseV2({ topics: responseTopics });
  }

  async handleElectLeadersRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    const request = decodeElectLeadersRequest(apiVersion, body);
    const encodeError = (errorCode: number, errorMessage: string | null = null): Uint8Array => encodeElectLeadersResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      results: request.topicPartitions?.map(({ topic, partitions }) => ({
        name: topic,
        partitions: partitions.map((partitionIndex) => ({ partitionIndex, errorCode, errorMessage })),
      })) ?? [],
    });
    if (!authorized) {
      return encodeError(clusterAuthorizationFailed, 'Cluster authorization failed.');
    }
    if ((request.electionType !== preferredLeaderElection && request.electionType !== uncleanLeaderElection) ||
      request.timeoutMs < 0) {
      return encodeError(
        invalidRequest,
        request.electionType !== preferredLeaderElection && request.electionType !== uncleanLeaderElection
          ? `Unknown election type ${request.electionType}.`
          : 'ElectLeaders timeout must be non-negative.',
      );
    }
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return encodeError(notController);
    }

    const electAllPartitions = request.topicPartitions === null;
    const topicPartitions: readonly KafkaElectLeadersTopicPartitions[] = electAllPartitions
      ? logManager.listTopics().map(({ name }) => ({
        topic: name,
        partitions: logManager.getTopicPartitionMetadata(name).map(({ partition }) => partition),
      }))
      : request.topicPartitions ?? [];
    const topicResults: Array<{ name: string; partitions: KafkaElectLeadersPartitionResult[] }> =
      topicPartitions.map(({ topic }) => ({ name: topic, partitions: [] }));
    const pending: Array<{
      readonly topicResultIndex: number;
      readonly partitionIndex: number;
      readonly request: KafkaPartitionChangeRequest;
    }> = [];
    const seenPartitions = new Set<string>();

    for (let topicIndex = 0; topicIndex < topicPartitions.length; topicIndex += 1) {
      const topicRequest = topicPartitions[topicIndex];
      const topicResult = topicResults[topicIndex];
      if (!topicRequest || !topicResult) {
        continue;
      }
      const topicId = logManager.getTopicId(topicRequest.topic);
      for (const partitionIndex of topicRequest.partitions) {
        const partitionKey = `${topicRequest.topic}\u0000${partitionIndex}`;
        if (seenPartitions.has(partitionKey)) {
          topicResult.partitions.push({
            partitionIndex,
            errorCode: invalidRequest,
            errorMessage: 'The partition appears more than once in the election request.',
          });
          continue;
        }
        seenPartitions.add(partitionKey);
        const current = topicId === undefined
          ? undefined
          : logManager.getPartitionRecord(topicId, partitionIndex);
        if (!current) {
          if (!electAllPartitions) {
            topicResult.partitions.push({
              partitionIndex,
              errorCode: unknownTopicOrPartition,
              errorMessage: topicId === undefined
                ? `No such topic as ${topicRequest.topic}`
                : `No such partition as ${topicRequest.topic}-${partitionIndex}`,
            });
          }
          continue;
        }

        const plan = this.planLeaderElection(current, request.electionType, logManager);
        if (plan.errorCode !== 0) {
          if (!electAllPartitions || plan.errorCode !== electionNotNeeded) {
            topicResult.partitions.push({
              partitionIndex,
              errorCode: plan.errorCode,
              errorMessage: plan.errorMessage,
            });
          }
          continue;
        }
        if (plan.leader === undefined) {
          throw new KafkaProtocolError('Kafka leader election plan did not select a leader');
        }
        pending.push({
          topicResultIndex: topicIndex,
          partitionIndex,
          request: {
            topicId: current.topicId,
            partitionId: partitionIndex,
            expectedLeaderEpoch: current.leaderEpoch,
            expectedPartitionEpoch: current.partitionEpoch,
            leader: plan.leader,
            ...(plan.isr === undefined ? {} : { isr: plan.isr }),
            ...(plan.leaderRecoveryState === undefined ? {} : { leaderRecoveryState: plan.leaderRecoveryState }),
          },
        });
      }
    }

    if (pending.length > 0) {
      const committed = await logManager.commitPartitionChanges(
        pending.map(({ request: change }) => change),
        { timeoutMs: request.timeoutMs },
      );
      for (let index = 0; index < pending.length; index += 1) {
        const election = pending[index];
        const result = committed[index];
        if (!election || !result) {
          throw new KafkaProtocolError(`Kafka leader election ${index} did not return a commit result`);
        }
        const errorCode = result.status === 'updated'
          ? 0
          : result.status === 'stale'
            ? newLeaderElected
            : result.status === 'timeout'
              ? requestTimedOut
              : unknownTopicOrPartition;
        const errorMessage = result.status === 'stale'
          ? 'A new leader was elected before this election completed.'
          : result.status === 'timeout'
            ? 'The leader election timed out.'
            : result.status === 'missing'
              ? 'The topic partition no longer exists.'
              : null;
        topicResults[election.topicResultIndex]?.partitions.push({
          partitionIndex: election.partitionIndex,
          errorCode,
          errorMessage,
        });
      }
    }

    return encodeElectLeadersResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      results: topicResults,
    });
  }

  async handleAlterPartitionReassignmentsRequest(
    apiVersion: number,
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    const request = decodeAlterPartitionReassignmentsRequest(apiVersion, body);
    const response = (
      errorCode: number,
      errorMessage: string | null,
      responses: KafkaAlterPartitionReassignmentsResponse['responses'] = [],
    ): Uint8Array => encodeAlterPartitionReassignmentsResponse(apiVersion, {
      throttleTimeMs: 0,
      allowReplicationFactorChange: request.allowReplicationFactorChange,
      errorCode,
      errorMessage,
      responses,
    });
    if (!authorized) {
      return response(clusterAuthorizationFailed, 'Cluster authorization failed.');
    }
    if (request.timeoutMs < 0) {
      return response(invalidRequest, 'AlterPartitionReassignments timeout must be non-negative.');
    }
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return response(notController, 'This broker is not the active controller.');
    }

    const brokerIds = new Set(logManager.getConfiguredBrokerIds());
    const responses: Array<{
      readonly name: string;
      readonly partitions: KafkaReassignablePartitionResult[];
    }> = request.topics.map(({ name }) => ({ name, partitions: [] }));
    const pending: Array<{
      readonly topicIndex: number;
      readonly resultIndex: number;
      readonly change: KafkaPartitionChangeRequest;
    }> = [];
    const seen = new Set<string>();
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const topicResponse = responses[topicIndex];
      if (!topic || !topicResponse) {
        continue;
      }
      const topicId = logManager.getTopicId(topic.name);
      for (const partition of topic.partitions) {
        const key = `${topic.name}\u0000${partition.partitionIndex}`;
        const addResult = (errorCode: number, errorMessage: string | null = null): void => {
          topicResponse.partitions.push({ partitionIndex: partition.partitionIndex, errorCode, errorMessage });
        };
        if (seen.has(key)) {
          addResult(invalidRequest, 'The topic partition appears more than once in the request.');
          continue;
        }
        seen.add(key);
        const current = topicId === undefined
          ? undefined
          : logManager.getPartitionRecord(topicId, partition.partitionIndex);
        if (!current) {
          addResult(unknownTopicOrPartition, `No such topic partition as ${topic.name}-${partition.partitionIndex}.`);
          continue;
        }
        if (partition.replicas === null) {
          if (current.addingReplicas.length === 0 && current.removingReplicas.length === 0) {
            addResult(noReassignmentInProgress, 'No partition reassignment is in progress.');
            continue;
          }
          const originalReplicas = current.replicas.filter((replica) => !current.addingReplicas.includes(replica));
          const originalIsr = current.isr.filter((replica) => originalReplicas.includes(replica));
          if (originalIsr.length === 0) {
            addResult(
              invalidReplicaAssignment,
              'The reassignment cannot be cancelled without removing every in-sync replica.',
            );
            continue;
          }
          const nextLeader = originalIsr.includes(current.leader)
            ? current.leader
            : originalReplicas.find((replica) => originalIsr.includes(replica)) ?? originalIsr[0] as number;
          pending.push({
            topicIndex,
            resultIndex: topicResponse.partitions.length,
            change: {
              topicId: current.topicId,
              partitionId: current.partitionId,
              expectedLeaderEpoch: current.leaderEpoch,
              expectedPartitionEpoch: current.partitionEpoch,
              replicas: originalReplicas,
              isr: originalIsr,
              addingReplicas: [],
              removingReplicas: [],
              ...(nextLeader === current.leader ? {} : { leader: nextLeader }),
            },
          });
          topicResponse.partitions.push({ partitionIndex: partition.partitionIndex, errorCode: 0, errorMessage: null });
          continue;
        }

        const targetReplicas = partition.replicas;
        if (targetReplicas.length === 0 || new Set(targetReplicas).size !== targetReplicas.length ||
          targetReplicas.some((replica) => replica < 0 || !brokerIds.has(replica))) {
          addResult(invalidReplicaAssignment, 'The requested replica assignment is invalid.');
          continue;
        }
        if (targetReplicas.length > brokerIds.size) {
          addResult(invalidReplicationFactor, 'The replication factor exceeds the number of configured brokers.');
          continue;
        }
        if (!request.allowReplicationFactorChange && targetReplicas.length !== current.replicas.length) {
          addResult(invalidReplicationFactor, 'The replication factor change is disabled for this request.');
          continue;
        }
        const currentReplicas = new Set(current.replicas);
        const targetSet = new Set(targetReplicas);
        const removingReplicas = [...currentReplicas].filter((replica) => !targetSet.has(replica)).sort((a, b) => a - b);
        const addingReplicas = [...targetSet].filter((replica) => !currentReplicas.has(replica)).sort((a, b) => a - b);
        const transitionalReplicas = [...targetReplicas, ...removingReplicas];
        const completion = completePartitionReassignment(
          transitionalReplicas,
          addingReplicas,
          removingReplicas,
          current.isr,
        );
        const nextReplicas = completion?.replicas ?? transitionalReplicas;
        const nextIsr = completion?.isr ?? current.isr;
        const nextAddingReplicas = completion ? [] : addingReplicas;
        const nextRemovingReplicas = completion ? [] : removingReplicas;
        if (sameReplicaSet(nextReplicas, current.replicas) &&
          sameReplicaSet(nextIsr, current.isr) &&
          sameReplicaSet(nextAddingReplicas, current.addingReplicas) &&
          sameReplicaSet(nextRemovingReplicas, current.removingReplicas)) {
          addResult(0);
          continue;
        }
        const nextLeader = nextIsr.includes(current.leader)
          ? current.leader
          : nextReplicas.find((replica) => nextIsr.includes(replica)) ?? nextIsr[0] as number;
        pending.push({
          topicIndex,
          resultIndex: topicResponse.partitions.length,
          change: {
            topicId: current.topicId,
            partitionId: current.partitionId,
            expectedLeaderEpoch: current.leaderEpoch,
            expectedPartitionEpoch: current.partitionEpoch,
            replicas: nextReplicas,
            isr: nextIsr,
            addingReplicas: nextAddingReplicas,
            removingReplicas: nextRemovingReplicas,
            ...(nextLeader === current.leader ? {} : { leader: nextLeader }),
          },
        });
        topicResponse.partitions.push({ partitionIndex: partition.partitionIndex, errorCode: 0, errorMessage: null });
      }
    }

    if (pending.length > 0) {
      const results = await logManager.commitPartitionChanges(
        pending.map(({ change }) => change),
        { timeoutMs: request.timeoutMs },
      );
      for (let index = 0; index < pending.length; index += 1) {
        const item = pending[index];
        const result = results[index];
        const topicResponse = item ? responses[item.topicIndex] : undefined;
        if (!item || !result || !topicResponse) {
          throw new KafkaProtocolError(`Kafka partition reassignment ${index} did not return a commit result`);
        }
        const errorCode = result.status === 'updated'
          ? 0
          : result.status === 'stale'
            ? newLeaderElected
            : result.status === 'timeout'
              ? requestTimedOut
              : unknownTopicOrPartition;
        topicResponse.partitions[item.resultIndex] = {
          partitionIndex: item.change.partitionId,
          errorCode,
          errorMessage: result.status === 'stale'
            ? 'Partition metadata changed before the reassignment was committed.'
            : result.status === 'timeout'
              ? 'The partition reassignment timed out.'
              : result.status === 'missing'
                ? 'The topic partition no longer exists.'
                : null,
        };
      }
    }
    return response(0, null, responses);
  }

  async handleListPartitionReassignmentsRequest(
    body: Uint8Array,
    authorized: boolean,
  ): Promise<Uint8Array> {
    const request = decodeListPartitionReassignmentsRequest(body);
    const response = (errorCode: number, errorMessage: string | null): Uint8Array =>
      encodeListPartitionReassignmentsResponse({ throttleTimeMs: 0, errorCode, errorMessage, topics: [] });
    if (!authorized) {
      return response(clusterAuthorizationFailed, 'Cluster authorization failed.');
    }
    if (request.timeoutMs < 0) {
      return response(invalidRequest, 'ListPartitionReassignments timeout must be non-negative.');
    }
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return response(notController, 'This broker is not the active controller.');
    }
    const topics = new Map<string, KafkaListPartitionReassignmentsResponse['topics'][number]['partitions'][number][]>();
    const filters = request.topics === null
      ? logManager.listTopics().map(({ name }) => ({ name, partitionIndexes: null as readonly number[] | null }))
      : request.topics;
    for (const filter of filters) {
      const partitions = logManager.getTopicPartitionMetadata(filter.name);
      for (const partition of partitions) {
        if ((filter.partitionIndexes !== null && !filter.partitionIndexes.includes(partition.partition)) ||
          (partition.addingReplicas.length === 0 && partition.removingReplicas.length === 0)) {
          continue;
        }
        let results = topics.get(filter.name);
        if (!results) {
          results = [];
          topics.set(filter.name, results);
        }
        if (results.some((result) => result.partitionIndex === partition.partition)) {
          continue;
        }
        results.push({
          partitionIndex: partition.partition,
          replicas: partition.replicas,
          addingReplicas: partition.addingReplicas,
          removingReplicas: partition.removingReplicas,
        });
      }
    }
    return encodeListPartitionReassignmentsResponse({
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      topics: [...topics].map(([name, partitions]) => ({
        name,
        partitions: partitions.sort((left, right) => left.partitionIndex - right.partitionIndex),
      })),
    });
  }

  private planLeaderElection(
    current: KafkaPartitionRecord,
    electionType: number,
    logManager: KafkaLogManager,
  ): {
    readonly errorCode: number;
    readonly errorMessage: string | null;
    readonly leader?: number;
    readonly isr?: readonly number[];
    readonly leaderRecoveryState?: number;
  } {
    const isActiveIsr = (replicaId: number): boolean =>
      current.isr.includes(replicaId) && this.isReplicaMetadataActive(replicaId, logManager);

    if (electionType === preferredLeaderElection) {
      const preferredReplica = current.replicas[0];
      if (preferredReplica !== undefined && current.leader === preferredReplica) {
        return { errorCode: electionNotNeeded, errorMessage: null };
      }
      const leader = preferredReplica !== undefined && isActiveIsr(preferredReplica)
        ? preferredReplica
        : isActiveIsr(current.leader)
          ? current.leader
          : current.replicas.slice(1).find(isActiveIsr);
      if (leader === undefined || leader === current.leader) {
        return { errorCode: preferredLeaderNotAvailable, errorMessage: null };
      }
      return { errorCode: 0, errorMessage: null, leader };
    }

    if (current.leader !== -1) {
      return { errorCode: electionNotNeeded, errorMessage: null };
    }
    const leader = current.replicas.find(isActiveIsr) ??
      current.replicas.find((replicaId) => this.isReplicaMetadataActive(replicaId, logManager));
    if (leader === undefined) {
      return { errorCode: eligibleLeadersNotAvailable, errorMessage: null };
    }
    if (current.isr.includes(leader)) {
      return { errorCode: 0, errorMessage: null, leader };
    }
    return {
      errorCode: 0,
      errorMessage: null,
      leader,
      isr: [leader],
      ...(current.leaderRecoveryState === 1 ? {} : { leaderRecoveryState: 1 }),
    };
  }

  private updateQuorumState(
    update: (state: PersistedQuorumState) => PersistedQuorumState,
  ): Promise<PersistedQuorumState> {
    const operation = this.stateWriteTail.then(async () => {
      const next = update(this.quorumState);
      if (next !== this.quorumState) {
        await writeQuorumState(this.quorumStatePath, next);
        this.quorumState = next;
        this.logManager?.setLeaderEpoch(next.leaderEpoch);
      }
      return this.quorumState;
    });
    this.stateWriteTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private scheduleElectionTimeout(delayMs = electionTimeoutMs + Math.floor(Math.random() * electionTimeoutMs)): void {
    if (this.closing || this.stopped || !this.started || this.isLeader || this.currentVoters.length === 0) {
      return;
    }
    if (this.electionTimer !== undefined) {
      clearTimeout(this.electionTimer);
    }
    this.electionTimer = setTimeout(() => {
      this.electionTimer = undefined;
      const task = this.onElectionTimeout().catch((cause: unknown) => {
        this.failBackgroundTask(cause);
      });
      this.electionTask = task;
      void task.finally(() => {
        if (this.electionTask === task) {
          this.electionTask = undefined;
        }
      });
    }, delayMs);
  }

  private async onElectionTimeout(): Promise<void> {
    if (this.closing || this.stopped || this.isLeader) {
      return;
    }
    if (this.leaderId >= 0 && Date.now() - this.lastLeaderContactAt < electionTimeoutMs) {
      this.scheduleElectionTimeout();
      return;
    }
    if (!this.localIsVoter) {
      await this.discoverLeader();
      this.scheduleElectionTimeout();
      return;
    }
    await this.runElection();
    if (!this.isLeader) {
      this.scheduleElectionTimeout();
    }
  }

  private async runElection(): Promise<void> {
    if (this.electionInProgress || this.closing || this.stopped || !this.logManager || !this.localIsVoter) {
      return;
    }
    this.electionInProgress = true;
    const initialEpoch = this.epoch;
    try {
      const preVotes = await this.requestVotes(initialEpoch, true);
      if (this.closing || this.stopped || this.epoch !== initialEpoch || preVotes.length < this.quorumSize()) {
        return;
      }
      if (initialEpoch === 0x7fff_ffff) {
        throw new KafkaProtocolError('Kafka controller leader epoch reached INT32_MAX');
      }
      const candidateEpoch = initialEpoch + 1;
      const localId = this.identity.nodeId;
      const localDirectoryId = this.identity.directoryId;
      await this.updateQuorumState((state) => {
        if (state.leaderEpoch !== initialEpoch ||
          (state.leaderId >= 0 && Date.now() - this.lastLeaderContactAt < electionTimeoutMs)) {
          return state;
        }
        return {
          ...state,
          leaderId: -1,
          leaderEpoch: candidateEpoch,
          votedId: localId,
          votedDirectoryId: localDirectoryId,
        };
      });
      if (this.epoch !== candidateEpoch || this.quorumState.votedId !== localId) {
        return;
      }
      this.logManager.setLeaderEpoch(candidateEpoch);
      const grantingVoters = await this.requestVotes(candidateEpoch, false);
      if (this.closing || this.stopped || this.epoch !== candidateEpoch ||
        grantingVoters.length < this.quorumSize()) {
        return;
      }
      await this.updateQuorumState((state) => {
        if (state.leaderEpoch !== candidateEpoch || state.votedId !== localId ||
          state.votedDirectoryId !== localDirectoryId) {
          return state;
        }
        return {
          ...state,
          leaderId: localId,
        };
      });
      if (!this.isLeader) {
        return;
      }
      this.leaderEpochStartOffset = this.logManager.metadataLogEndOffset;
      this.resetBrokerHeartbeatSessions(this.logManager);
      this.replicaFetchOffsets.clear();
      this.voterLastContactAt.clear();
      this.replicaLastFetchAt.clear();
      this.replicaLastCaughtUpAt.clear();
      this.replicaLastLeaderEndOffset.clear();
      this.replicaFetchOffsets.set(localId, this.leaderEpochStartOffset);
      this.voterLastContactAt.set(localId, Date.now());
      this.logManager.resetMetadataLogHighWatermark(0n);
      await this.logManager.appendLeaderChangeRecord({
        leaderId: localId,
        voters: this.currentVoters,
        grantingVoters,
        epoch: candidateEpoch,
      });
      this.lastLeaderContactAt = Date.now();
      this.failedHeartbeats = 0;
      this.beginLeaderHeartbeats();
      this.beginPartitionLeadershipChecks();
    } finally {
      this.electionInProgress = false;
    }
  }

  private async discoverLeader(): Promise<boolean> {
    const voters = this.currentVoters;
    const discoveries = await Promise.all(voters.map(async (voter) => {
      const endpoint = this.endpointFor(voter);
      if (!endpoint || voter.nodeId === this.identity.nodeId) {
        return undefined;
      }
      try {
        const response = await new KafkaRaftPeerClient({
          endpoint,
          requestTimeoutMs: 1_500,
          ...(this.tls === undefined ? {} : { tls: this.tls }),
        }).describeMetadataQuorum();
        const partition = response.topics.find((topic) => topic.name === '__cluster_metadata')
          ?.partitions.find((item) => item.partitionIndex === 0);
        if (response.errorCode === 0 && partition?.errorCode === 0 && partition && partition.leaderId >= 0 &&
          partition.leaderEpoch >= this.epoch) {
          const leader = voters.find((candidate) => candidate.nodeId === partition.leaderId);
          if (leader) {
            return { leader, epoch: partition.leaderEpoch };
          }
        }
      } catch {
        // Vote is the fallback when DescribeQuorum is unavailable or unauthorized.
      }
      const logManager = this.logManager;
      if (!logManager) {
        return undefined;
      }
      try {
        const lastOffsetEpoch = logManager.metadataLogLastFetchedEpoch;
        const response = await new KafkaRaftPeerClient({
          endpoint,
          requestTimeoutMs: 1_500,
          ...(this.tls === undefined ? {} : { tls: this.tls }),
        }).requestVote({
          apiVersion: 2,
          clusterId: this.identity.clusterId,
          voterId: voter.nodeId,
          topics: [{
            name: '__cluster_metadata',
            partitions: [{
              partitionIndex: 0,
              replicaEpoch: Math.max(this.epoch, lastOffsetEpoch),
              replicaId: this.identity.nodeId,
              replicaDirectoryId: this.identity.directoryId,
              voterDirectoryId: voter.directoryId,
              lastOffsetEpoch,
              lastOffset: logManager.metadataLogEndOffset,
              preVote: true,
            }],
          }],
        });
        const partition = response.topics[0]?.partitions[0];
        const leader = voters.find((candidate) => candidate.nodeId === partition?.leaderId);
        return leader && partition && partition.leaderEpoch >= this.epoch
          ? { leader, epoch: partition.leaderEpoch }
          : undefined;
      } catch {
        return undefined;
      }
    }));
    const discovered = discoveries.find((value) => value !== undefined);
    if (!discovered) {
      return false;
    }
    await this.updateQuorumState((state) => state.leaderEpoch > discovered.epoch
      ? state
      : {
        ...state,
        leaderId: discovered.leader.nodeId,
        leaderEpoch: discovered.epoch,
        votedId: discovered.leader.nodeId,
        votedDirectoryId: discovered.leader.directoryId,
      });
    this.lastLeaderContactAt = Date.now();
    this.scheduleFollowerFetch();
    return true;
  }

  private async requestVotes(epoch: number, preVote: boolean): Promise<readonly number[]> {
    const logManager = this.logManager;
    if (!logManager) {
      return [];
    }
    const localId = this.identity.nodeId;
    const lastOffsetEpoch = logManager.metadataLogLastFetchedEpoch;
    const lastOffset = logManager.metadataLogEndOffset;
    if (lastOffsetEpoch >= epoch && !preVote) {
      throw new KafkaProtocolError('Kafka candidate log epoch must be less than its new election epoch');
    }
    const requests = this.currentVoters
      .filter((voter) => voter.nodeId !== localId)
      .map(async (voter) => {
        const endpoint = this.endpointFor(voter);
        if (!endpoint) {
          return { nodeId: voter.nodeId, granted: false };
        }
        try {
          const response = await new KafkaRaftPeerClient({
            endpoint,
            requestTimeoutMs: 1_500,
            ...(this.tls === undefined ? {} : { tls: this.tls }),
          }).requestVote({
            apiVersion: 2,
            clusterId: this.identity.clusterId,
            voterId: voter.nodeId,
            topics: [{
              name: '__cluster_metadata',
              partitions: [{
                partitionIndex: 0,
                replicaEpoch: epoch,
                replicaId: localId,
                replicaDirectoryId: this.identity.directoryId,
                voterDirectoryId: voter.directoryId,
                lastOffsetEpoch,
                lastOffset,
                preVote,
              }],
            }],
          });
          const partition = response.topics[0]?.partitions[0];
          if (partition && partition.leaderEpoch > this.epoch) {
            await this.observeHigherEpoch(partition.leaderEpoch, partition.leaderId);
          }
          return {
            nodeId: voter.nodeId,
            granted: response.errorCode === 0 && partition?.errorCode === 0 && partition.voteGranted,
          };
        } catch {
          return { nodeId: voter.nodeId, granted: false };
        }
      });
    const responses = await Promise.all(requests);
    return [localId, ...responses.filter(({ granted }) => granted).map(({ nodeId }) => nodeId)];
  }

  private async observeHigherEpoch(epoch: number, leaderId: number): Promise<void> {
    if (epoch <= this.epoch || !this.currentVoters.some((voter) => voter.nodeId === leaderId)) {
      return;
    }
    await this.updateQuorumState((state) => epoch > state.leaderEpoch
      ? {
        ...state,
        leaderId,
        leaderEpoch: epoch,
        votedId: leaderId,
        votedDirectoryId: this.currentVoters.find((voter) => voter.nodeId === leaderId)?.directoryId ?? noDirectoryId,
      }
      : state);
    this.lastLeaderContactAt = Date.now();
    this.scheduleElectionTimeout();
    this.scheduleFollowerFetch();
  }

  private scheduleFollowerFetch(delayMs = 0): void {
    if (this.closing || this.stopped || !this.started || this.currentVoters.length === 0 ||
      this.leaderId < 0 || this.isLeader || this.followerFetchTimer !== undefined ||
      this.followerFetchTask !== undefined) {
      return;
    }
    this.followerFetchTimer = setTimeout(() => {
      this.followerFetchTimer = undefined;
      const task = this.fetchMetadataFromLeader().catch((cause: unknown) => {
        this.failBackgroundTask(cause);
      });
      this.followerFetchTask = task;
      void task.finally(() => {
        if (this.followerFetchTask === task) {
          this.followerFetchTask = undefined;
        }
        this.scheduleFollowerFetch(heartbeatIntervalMs);
      });
    }, delayMs);
  }

  private async fetchMetadataFromLeader(): Promise<void> {
    const logManager = this.logManager;
    const leaderId = this.leaderId;
    const leader = this.currentVoters.find((voter) => voter.nodeId === leaderId);
    const endpoint = leader ? this.endpointFor(leader) : undefined;
    if (!logManager || !leader || !endpoint || leaderId === this.identity.nodeId) {
      return;
    }
    let response;
    try {
      response = await new KafkaRaftPeerClient({
        endpoint,
        requestTimeoutMs: 1_500,
        ...(this.tls === undefined ? {} : { tls: this.tls }),
      }).fetchMetadataLog({
        clusterId: this.identity.clusterId,
        replicaId: this.identity.nodeId,
        maxWaitMs: 500,
        minBytes: 1,
        maxBytes: maxMetadataFetchBytes,
        isolationLevel: 0,
        sessionId: 0,
        sessionEpoch: -1,
        topics: [{
          name: '__cluster_metadata',
          partitions: [{
            partitionIndex: 0,
            currentLeaderEpoch: this.epoch,
            fetchOffset: logManager.metadataLogEndOffset,
            lastFetchedEpoch: logManager.metadataLogLastFetchedEpoch,
            logStartOffset: logManager.metadataLogStartOffset,
            maxBytes: maxMetadataFetchBytes,
          }],
        }],
      });
    } catch {
      return;
    }
    if (this.stopped || this.closing || this.leaderId !== leaderId) {
      return;
    }
    const partition = response.topics[0]?.partitions[0];
    if (!partition) {
      throw new KafkaProtocolError('Kafka metadata Fetch response omitted its partition');
    }
    if (partition.currentLeaderEpoch > this.epoch) {
      await this.observeHigherEpoch(partition.currentLeaderEpoch, partition.currentLeaderId);
      return;
    }
    if (response.errorCode !== 0 || partition.errorCode !== 0) {
      return;
    }
    if (partition.currentLeaderId !== leaderId || partition.currentLeaderEpoch !== this.epoch) {
      return;
    }
    if (partition.snapshotId !== undefined) {
      const snapshotId = partition.snapshotId;
      if (snapshotId.endOffset < 0n || snapshotId.epoch < 0) {
        throw new KafkaProtocolError('Kafka metadata leader returned an invalid snapshot ID');
      }
      try {
        await logManager.installMetadataSnapshot(
          snapshotId,
          async (position, maxBytes) => {
            if (this.stopped || this.closing || this.leaderId !== leaderId || this.epoch !== partition.currentLeaderEpoch) {
              throw new RetryableMetadataSnapshotFetchError();
            }
            let snapshotResponse;
            try {
              snapshotResponse = await new KafkaRaftPeerClient({
                endpoint,
                requestTimeoutMs: 1_500,
                ...(this.tls === undefined ? {} : { tls: this.tls }),
              }).fetchMetadataSnapshot(fetchSnapshotMaxVersion, {
                clusterId: this.identity.clusterId,
                replicaId: this.identity.nodeId,
                maxBytes,
                topics: [{
                  name: '__cluster_metadata',
                  partitions: [{
                    partitionIndex: 0,
                    currentLeaderEpoch: partition.currentLeaderEpoch,
                    snapshotId,
                    position,
                    replicaDirectoryId: this.identity.directoryId,
                  }],
                }],
              });
            } catch {
              throw new RetryableMetadataSnapshotFetchError();
            }
            const snapshotPartition = snapshotResponse.topics[0]?.partitions[0];
            if (!snapshotPartition) {
              throw new KafkaProtocolError('Kafka FetchSnapshot response omitted its partition');
            }
            if (snapshotPartition.currentLeaderEpoch > this.epoch) {
              await this.observeHigherEpoch(snapshotPartition.currentLeaderEpoch, snapshotPartition.currentLeaderId);
              throw new RetryableMetadataSnapshotFetchError();
            }
            if (snapshotResponse.errorCode !== 0 || snapshotPartition.errorCode !== 0 ||
              snapshotPartition.currentLeaderId !== leaderId ||
              snapshotPartition.currentLeaderEpoch !== partition.currentLeaderEpoch ||
              snapshotPartition.snapshotId.endOffset !== snapshotId.endOffset ||
              snapshotPartition.snapshotId.epoch !== snapshotId.epoch) {
              throw new RetryableMetadataSnapshotFetchError();
            }
            return {
              size: snapshotPartition.size,
              position: snapshotPartition.position,
              records: snapshotPartition.records,
            };
          },
          () => !this.stopped && !this.closing && this.leaderId === leaderId && this.epoch === partition.currentLeaderEpoch,
        );
      } catch (cause) {
        if (cause instanceof RetryableMetadataSnapshotFetchError || this.stopped || this.closing ||
          this.leaderId !== leaderId || this.epoch !== partition.currentLeaderEpoch) {
          return;
        }
        throw cause;
      }
    } else if (partition.divergingEpoch !== undefined) {
      const truncationOffset = partition.divergingEpoch.endOffset < logManager.metadataLogEndOffset
        ? partition.divergingEpoch.endOffset
        : logManager.metadataLogEndOffset;
      if (truncationOffset < logManager.metadataLogHighWatermark) {
        throw new KafkaProtocolError('Kafka metadata leader requested truncation below the follower high watermark');
      }
      await logManager.truncateMetadataLog(truncationOffset);
    } else if (partition.records && partition.records.byteLength > 0) {
      await logManager.appendMetadataLogAsFollower(partition.records, this.epoch);
    }
    if (this.stopped || this.closing || this.leaderId !== leaderId || this.epoch !== partition.currentLeaderEpoch) {
      return;
    }
    const previousHighWatermark = logManager.metadataLogHighWatermark;
    if (partition.highWatermark >= previousHighWatermark) {
      logManager.setMetadataLogHighWatermark(
        partition.highWatermark > logManager.metadataLogEndOffset
          ? logManager.metadataLogEndOffset
          : partition.highWatermark,
      );
    }
    if (logManager.metadataLogHighWatermark > previousHighWatermark) {
      await logManager.reconcileLocalTopicPartitions();
      await logManager.cleanupCommittedTopicDeletes();
    }
    this.lastLeaderContactAt = Date.now();
    this.scheduleElectionTimeout();
  }

  private isReplicaMetadataActive(replicaId: number, logManager: KafkaLogManager): boolean {
    if (!this.isBrokerEligibleForPartitionLeadership(replicaId, logManager)) {
      return false;
    }
    if (replicaId === this.identity.nodeId) {
      return this.hasCurrentMetadataLeader;
    }
    const fetchOffset = this.replicaFetchOffsets.get(replicaId);
    return this.isReplicaContactFresh(replicaId) && fetchOffset !== undefined &&
      fetchOffset >= logManager.metadataLogHighWatermark;
  }

  private isBrokerEligibleForPartitionLeadership(replicaId: number, logManager: KafkaLogManager): boolean {
    const registration = logManager.getBrokerRegistration(replicaId);
    return registration !== undefined && !registration.fenced && !registration.inControlledShutdown;
  }

  private isReplicaContactFresh(replicaId: number): boolean {
    if (replicaId === this.identity.nodeId) {
      return this.hasCurrentMetadataLeader;
    }
    const lastContactAt = this.voterLastContactAt.get(replicaId);
    return lastContactAt !== undefined && Date.now() - lastContactAt <= brokerContactTimeoutMs;
  }

  private beginPartitionLeadershipChecks(): void {
    if (this.closing || this.stopped || !this.isLeader || !this.hasCurrentMetadataLeader ||
      this.currentVoters.length <= 1 || this.partitionLeadershipTask) {
      return;
    }
    if (this.partitionLeadershipTimer !== undefined) {
      clearTimeout(this.partitionLeadershipTimer);
    }
    this.partitionLeadershipTimer = setTimeout(() => {
      this.partitionLeadershipTimer = undefined;
      const task = this.checkPartitionLeadership().catch((cause: unknown) => {
        this.failBackgroundTask(cause);
      });
      this.partitionLeadershipTask = task;
      void task.finally(() => {
        if (this.partitionLeadershipTask === task) {
          this.partitionLeadershipTask = undefined;
        }
        this.beginPartitionLeadershipChecks();
      });
    }, partitionLeadershipCheckIntervalMs);
  }

  private async checkPartitionLeadership(): Promise<void> {
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return;
    }
    const changes: KafkaPartitionChangeRequest[] = [];
    for (const current of logManager.getCommittedPartitionRecords()) {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return;
      }
      const leaderContactFresh = current.leader >= 0 && this.isReplicaContactFresh(current.leader);
      const leaderRegistration = current.leader < 0 ? undefined : logManager.getBrokerRegistration(current.leader);
      const leaderExcludedByBrokerState = leaderRegistration?.inControlledShutdown === true ||
        (leaderRegistration?.fenced === true && !this.brokerLastContactAt.has(current.leader));
      const leaderAvailable = leaderContactFresh && this.isReplicaMetadataActive(current.leader, logManager);
      if (leaderContactFresh && !leaderAvailable && !leaderExcludedByBrokerState) {
        continue;
      }
      if (leaderAvailable && current.isr.includes(current.leader)) {
        continue;
      }
      const liveIsrSet = new Set(current.isr.filter((replicaId) => this.isReplicaMetadataActive(replicaId, logManager)));
      if (leaderAvailable) {
        liveIsrSet.add(current.leader);
      }
      const liveIsr = current.replicas.filter((replicaId) => liveIsrSet.has(replicaId));
      const nextLeader = leaderAvailable ? current.leader : liveIsr[0] ?? -1;
      if (nextLeader < 0) {
        continue;
      }
      const leaderChanged = nextLeader !== current.leader;
      const isrChanged = !sameReplicaSet(liveIsr, current.isr);
      if (!leaderChanged && !isrChanged) {
        continue;
      }
      changes.push({
        topicId: current.topicId,
        partitionId: current.partitionId,
        expectedLeaderEpoch: current.leaderEpoch,
        expectedPartitionEpoch: current.partitionEpoch,
        ...(isrChanged ? { isr: liveIsr } : {}),
        ...(leaderChanged ? { leader: nextLeader } : {}),
      });
    }
    const batchSize = Math.max(1, Math.min(
      maxPartitionLeadershipBatchSize,
      Math.floor(logManager.maxBatchBytes / estimatedPartitionChangeRecordBytes),
    ));
    for (let index = 0; index < changes.length; index += batchSize) {
      const results = await logManager.commitPartitionChanges(changes.slice(index, index + batchSize), {
        timeoutMs: 4_000,
      });
      if (results.some(({ status }) => status === 'timeout')) {
        return;
      }
    }
  }

  private recordReplicaFetch(replicaId: number, fetchOffset: bigint, logManager: KafkaLogManager): void {
    if (replicaId < 0 || replicaId === this.identity.nodeId) {
      return;
    }
    const now = Date.now();
    const leaderEndOffset = logManager.metadataLogEndOffset;
    const offset = fetchOffset > leaderEndOffset ? leaderEndOffset : fetchOffset;
    const previousFetchAt = this.replicaLastFetchAt.get(replicaId);
    const previousLeaderEndOffset = this.replicaLastLeaderEndOffset.get(replicaId);
    const previousCaughtUpAt = this.replicaLastCaughtUpAt.get(replicaId) ?? -1;
    if (offset >= leaderEndOffset) {
      this.replicaLastCaughtUpAt.set(replicaId, Math.max(previousCaughtUpAt, now));
    } else if (previousLeaderEndOffset !== undefined && previousLeaderEndOffset > 0n &&
      offset >= previousLeaderEndOffset &&
      previousFetchAt !== undefined) {
      this.replicaLastCaughtUpAt.set(replicaId, Math.max(previousCaughtUpAt, previousFetchAt));
    }
    this.replicaFetchOffsets.set(replicaId, offset);
    this.voterLastContactAt.set(replicaId, now);
    this.replicaLastFetchAt.set(replicaId, Math.max(previousFetchAt ?? -1, now));
    this.replicaLastLeaderEndOffset.set(replicaId, leaderEndOffset);
    const quorumOffsets = this.currentVoters.map((voter) =>
      voter.nodeId === this.identity.nodeId
        ? logManager.metadataLogEndOffset
        : this.replicaFetchOffsets.get(voter.nodeId) ?? 0n,
    ).sort((left, right) => left > right ? -1 : left < right ? 1 : 0);
    const majorityOffset = quorumOffsets[this.quorumSize() - 1];
    if (majorityOffset !== undefined && majorityOffset > this.leaderEpochStartOffset &&
      majorityOffset > logManager.metadataLogHighWatermark) {
      logManager.setMetadataLogHighWatermark(majorityOffset);
      if (!this.localIsVoter && this.isLeader && logManager.voterSetRecordOffset >= 0n &&
        majorityOffset > logManager.voterSetRecordOffset) {
        void this.resignRemovedLeader().catch((cause: unknown) => this.failBackgroundTask(cause));
      }
    }
  }

  private beginLeaderHeartbeats(): void {
    if (this.closing || this.stopped || !this.isLeader) {
      return;
    }
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
    }
    this.heartbeatTimer = setTimeout(() => {
      this.heartbeatTimer = undefined;
      const task = this.sendBeginQuorumEpochRequests().catch((cause: unknown) => {
        this.failBackgroundTask(cause);
      });
      this.heartbeatTask = task;
      void task.finally(() => {
        if (this.heartbeatTask === task) {
          this.heartbeatTask = undefined;
        }
      });
    }, heartbeatIntervalMs);
  }

  private async sendBeginQuorumEpochRequests(): Promise<void> {
    if (this.closing || this.stopped || !this.isLeader) {
      return;
    }
    const localVoter = this.currentVoters.find((voter) => voter.nodeId === this.identity.nodeId);
    if (!localVoter) {
      return;
    }
    const remoteVoters = this.currentVoters.filter((voter) => voter.nodeId !== this.identity.nodeId);
    const responses = await Promise.all(remoteVoters.map(async (voter) => {
      const endpoint = this.endpointFor(voter);
      if (!endpoint) {
        return { nodeId: voter.nodeId, acknowledged: false };
      }
      try {
        const response = await new KafkaRaftPeerClient({
          endpoint,
          requestTimeoutMs: 1_500,
          ...(this.tls === undefined ? {} : { tls: this.tls }),
        })
          .beginQuorumEpoch({
            clusterId: this.identity.clusterId,
            voterId: voter.nodeId,
            topics: [{
              name: '__cluster_metadata',
              partitions: [{
                partitionIndex: 0,
                voterDirectoryId: voter.directoryId,
                leaderId: this.identity.nodeId,
                leaderEpoch: this.epoch,
              }],
            }],
            leaderEndpoints: localVoter.endpoints,
          });
        const partition = response.topics[0]?.partitions[0];
        return {
          nodeId: voter.nodeId,
          acknowledged: response.errorCode === 0 && partition?.errorCode === 0 &&
            partition.leaderId === this.identity.nodeId && partition.leaderEpoch === this.epoch,
        };
      } catch {
        return { nodeId: voter.nodeId, acknowledged: false };
      }
    }));
    if (!this.isLeader || this.closing || this.stopped) {
      return;
    }
    const now = Date.now();
    this.voterLastContactAt.set(this.identity.nodeId, now);
    for (const response of responses) {
      if (response.acknowledged) {
        this.voterLastContactAt.set(response.nodeId, now);
      }
    }
    const acknowledgements = 1 + responses.filter(({ acknowledged }) => acknowledged).length;
    if (acknowledgements < this.quorumSize()) {
      this.failedHeartbeats += 1;
      if (this.failedHeartbeats >= 3) {
        const localId = this.identity.nodeId;
        await this.updateQuorumState((state) => state.leaderId === localId
          ? { ...state, leaderId: -1 }
          : state);
        this.lastLeaderContactAt = 0;
        this.scheduleElectionTimeout();
        return;
      }
    } else {
      this.failedHeartbeats = 0;
      this.lastLeaderContactAt = now;
    }
    void this.fenceOneExpiredBroker().catch((cause: unknown) => this.failBackgroundTask(cause));
    void this.logManager?.maybeCreateMetadataSnapshot().catch((cause: unknown) => this.failBackgroundTask(cause));
    this.beginLeaderHeartbeats();
  }

  private async sendEndQuorumEpochRequests(): Promise<void> {
    const localVoter = this.currentVoters.find((voter) => voter.nodeId === this.identity.nodeId);
    if (!localVoter) {
      return;
    }
    const preferredCandidates = this.currentVoters
      .filter((voter) => voter.nodeId !== this.identity.nodeId)
      .map((voter) => ({
        candidateId: voter.nodeId,
        candidateDirectoryId: voter.directoryId,
      }));
    await Promise.all(this.currentVoters
      .filter((voter) => voter.nodeId !== this.identity.nodeId)
      .map(async (voter) => {
        const endpoint = this.endpointFor(voter);
        if (!endpoint) {
          return;
        }
        try {
          await new KafkaRaftPeerClient({
            endpoint,
            requestTimeoutMs: 1_500,
            ...(this.tls === undefined ? {} : { tls: this.tls }),
          }).endQuorumEpoch({
            clusterId: this.identity.clusterId,
            topics: [{
              name: '__cluster_metadata',
              partitions: [{
                partitionIndex: 0,
                leaderId: this.identity.nodeId,
                leaderEpoch: this.epoch,
                preferredCandidates,
              }],
            }],
            leaderEndpoints: localVoter.endpoints,
          });
        } catch {
          // The election timeout remains the fallback when a voter cannot be reached.
        }
      }));
  }

  private preferredCandidateDelay(
    candidates: readonly { readonly candidateId: number; readonly candidateDirectoryId: string }[],
  ): number {
    const position = candidates.findIndex((candidate) => candidate.candidateId === this.identity.nodeId &&
      candidate.candidateDirectoryId === this.identity.directoryId);
    const candidatePosition = position < 0 ? candidates.length : position;
    if (candidatePosition === 0 && candidates.length > 0) {
      return 0;
    }
    if (candidatePosition >= candidates.length) {
      return electionTimeoutMs;
    }
    const baseDelay = Math.floor(electionTimeoutMs / 2 ** (candidates.length - 1));
    return Math.min(electionTimeoutMs, baseDelay * 2 ** (candidatePosition - 1));
  }

  private quorumSize(): number {
    return Math.floor(this.currentVoters.length / 2) + 1;
  }

  async handleVoteRequest(request: KafkaVoteRequest): Promise<Uint8Array> {
    const response = this.voteResponse(request.apiVersion);
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return encodeTopLevelVoteError(request.apiVersion, inconsistentClusterId);
    }
    if (request.topics.length !== 1 || request.topics[0]?.name !== '__cluster_metadata' ||
      request.topics[0].partitions.length !== 1 || request.topics[0].partitions[0]?.partitionIndex !== 0) {
      return encodeTopLevelVoteError(request.apiVersion, invalidRequest);
    }

    const partition = request.topics[0].partitions[0];
    if (!partition || partition.replicaId < 0 || partition.replicaEpoch < 0 ||
      partition.lastOffset < 0n || partition.lastOffsetEpoch < 0 ||
      (partition.preVote ? partition.lastOffsetEpoch > partition.replicaEpoch :
        partition.lastOffsetEpoch >= partition.replicaEpoch)) {
      return encodeVoteResponse({
        ...response,
        topics: [emptyVoteTopic(partition?.partitionIndex ?? 0, invalidRequest, this.identity.nodeId, this.epoch)],
      });
    }
    if (!this.localIsVoter) {
      return encodeVoteResponse({
        ...response,
        topics: [emptyVoteTopic(partition.partitionIndex, invalidVoterKey, this.identity.nodeId, this.epoch)],
      });
    }
    if (request.voterId >= 0 && (request.voterId !== this.identity.nodeId ||
      (partition.voterDirectoryId !== null && partition.voterDirectoryId !== noDirectoryId &&
        partition.voterDirectoryId !== this.identity.directoryId))) {
      return encodeVoteResponse({
        ...response,
        topics: [emptyVoteTopic(partition.partitionIndex, invalidVoterKey, this.identity.nodeId, this.epoch)],
      });
    }
    const candidate = this.currentVoters.find((voter) => voter.nodeId === partition.replicaId);
    if (!candidate || (partition.replicaDirectoryId !== null &&
      partition.replicaDirectoryId !== candidate.directoryId)) {
      return encodeVoteResponse({
        ...response,
        topics: [emptyVoteTopic(partition.partitionIndex, invalidVoterKey, this.identity.nodeId, this.epoch)],
      });
    }
    if (partition.replicaEpoch < this.epoch) {
      return encodeVoteResponse({
        ...response,
        topics: [emptyVoteTopic(partition.partitionIndex, fencedLeaderEpoch, this.leaderId, this.epoch)],
      });
    }

    const logManager = this.logManager;
    const localLastEpoch = logManager?.metadataLogLastFetchedEpoch ?? 0;
    const localEndOffset = logManager?.metadataLogEndOffset ?? 0n;
    const candidateIsUpToDate = partition.lastOffsetEpoch > localLastEpoch ||
      (partition.lastOffsetEpoch === localLastEpoch && partition.lastOffset >= localEndOffset);
    let errorCode = 0;
    let voteGranted = false;
    await this.updateQuorumState((state) => {
      if (partition.replicaEpoch < state.leaderEpoch) {
        errorCode = fencedLeaderEpoch;
        return state;
      }
      let nextState = state;
      if (!partition.preVote && partition.replicaEpoch > state.leaderEpoch) {
        nextState = {
          ...state,
          leaderId: -1,
          leaderEpoch: partition.replicaEpoch,
          votedId: -1,
          votedDirectoryId: noDirectoryId,
        };
      }
      if (partition.preVote && nextState.leaderId >= 0 &&
        Date.now() - this.lastLeaderContactAt < electionTimeoutMs) {
        return nextState;
      }
      const votedForAnotherCandidate = !partition.preVote && nextState.votedId >= 0 &&
        (nextState.votedId !== candidate.nodeId ||
          (nextState.votedDirectoryId !== noDirectoryId &&
            nextState.votedDirectoryId !== candidate.directoryId));
      const conflictingLeader = !partition.preVote && nextState.leaderId >= 0 &&
        nextState.leaderId !== candidate.nodeId;
      if (!candidateIsUpToDate || conflictingLeader || votedForAnotherCandidate) {
        return nextState;
      }
      voteGranted = true;
      if (partition.preVote || (nextState.votedId === candidate.nodeId &&
        nextState.votedDirectoryId === candidate.directoryId)) {
        return nextState;
      }
      return {
        ...nextState,
        leaderId: -1,
        votedId: candidate.nodeId,
        votedDirectoryId: candidate.directoryId,
      };
    });
    if (voteGranted && !partition.preVote) {
      this.scheduleElectionTimeout();
    }
    const currentLeader = this.leaderId;
    return encodeVoteResponse({
      ...this.voteResponse(request.apiVersion),
      topics: [emptyVoteTopic(partition.partitionIndex, errorCode, currentLeader, this.epoch, voteGranted)],
    });
  }

  async handleFetchRequestV12(
    request: KafkaRaftFetchRequest,
    logManager: KafkaLogManager,
    signal: AbortSignal,
    responseBudget?: {
      readonly maxResponseBytes: number;
      readonly reserveBytes: (bytes: number) => Promise<void>;
      readonly releaseBytes: (bytes: number) => void;
    },
  ): Promise<Uint8Array | null> {
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return encodeRaftFetchResponseV12({ errorCode: inconsistentClusterId, sessionId: 0, topics: [] });
    }
    if (request.maxWaitMs < 0 || request.minBytes < 0 || request.maxBytes < 0 ||
      request.isolationLevel !== 0 || request.topics.length !== 1 ||
      request.topics[0]?.name !== '__cluster_metadata' || request.topics[0].partitions.length !== 1 ||
      request.topics[0].partitions[0]?.partitionIndex !== 0) {
      return encodeRaftFetchResponseV12({ errorCode: invalidRequest, sessionId: 0, topics: [] });
    }

    const partition = request.topics[0].partitions[0];
    if (!partition) {
      return encodeRaftFetchResponseV12({ errorCode: invalidRequest, sessionId: 0, topics: [] });
    }
    let partitionError = 0;
    if (partition.fetchOffset < 0n || partition.lastFetchedEpoch < 0 ||
      partition.lastFetchedEpoch > this.epoch || partition.maxBytes < 0) {
      partitionError = invalidRequest;
    } else if (partition.currentLeaderEpoch < this.epoch) {
      partitionError = fencedLeaderEpoch;
    } else if (partition.currentLeaderEpoch > this.epoch) {
      partitionError = unknownLeaderEpoch;
    }

    if (partitionError !== 0) {
      return this.fetchErrorResponse(partition.partitionIndex, partitionError, logManager);
    }

    if (!this.isLeader) {
      return this.fetchErrorResponse(partition.partitionIndex, notLeaderOrFollower, logManager);
    }

    if (partition.fetchOffset < logManager.metadataLogStartOffset) {
      const snapshot = logManager.latestMetadataSnapshot;
      if (!snapshot || snapshot.endOffset !== logManager.metadataLogStartOffset) {
        throw new KafkaProtocolError('Kafka metadata log start offset has no matching snapshot');
      }
      return encodeRaftFetchResponseV12({
        errorCode: 0,
        sessionId: 0,
        topics: [{
          name: '__cluster_metadata',
          partitions: [{
            ...this.fetchPartitionResponse(partition.partitionIndex, 0, null, logManager),
            snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
          }],
        }],
      });
    }

    const divergingEpoch = logManager.validateMetadataFetchOffsetAndEpoch(
      partition.fetchOffset,
      partition.lastFetchedEpoch,
    );
    if (divergingEpoch) {
      return encodeRaftFetchResponseV12({
        errorCode: 0,
        sessionId: 0,
        topics: [{
          name: '__cluster_metadata',
          partitions: [this.fetchPartitionResponse(partition.partitionIndex, 0, null, logManager, divergingEpoch)],
        }],
      });
    }

    this.recordReplicaFetch(request.replicaId, partition.fetchOffset, logManager);

    const startedAt = Date.now();
    const responseLimit = Math.min(responseBudget?.maxResponseBytes ?? 100 * 1024 * 1024, 100 * 1024 * 1024);
    const responseDataLimit = Math.max(0, responseLimit - 1_024);
    const responseReservationBytes = responseLimit * 2;
    while (true) {
      if (signal.aborted) {
        return null;
      }
      if (partition.currentLeaderEpoch < this.epoch) {
        return this.fetchErrorResponse(partition.partitionIndex, fencedLeaderEpoch, logManager);
      }
      if (partition.currentLeaderEpoch > this.epoch) {
        return this.fetchErrorResponse(partition.partitionIndex, unknownLeaderEpoch, logManager);
      }
      if (!this.isLeader) {
        return this.fetchErrorResponse(partition.partitionIndex, notLeaderOrFollower, logManager);
      }
      const generation = logManager.dataGeneration;
      const hasData = partition.fetchOffset < logManager.metadataLogEndOffset;
      if (hasData) {
        await responseBudget?.reserveBytes(responseReservationBytes);
      }
      const maxBytes = Math.max(0, Math.min(request.maxBytes, partition.maxBytes, responseDataLimit));
      const fetched = await logManager.fetchMetadataLog(partition.fetchOffset, maxBytes, responseDataLimit);
      if (fetched.oversizedBatch) {
        return this.fetchErrorResponse(partition.partitionIndex, messageTooLarge, logManager);
      }
      const records = fetched.records;
      const remainingWaitMs = request.maxWaitMs - (Date.now() - startedAt);
      if ((records?.byteLength ?? 0) >= request.minBytes || request.maxWaitMs === 0 || remainingWaitMs <= 0) {
        return encodeRaftFetchResponseV12({
          errorCode: 0,
          sessionId: 0,
          topics: [{
            name: '__cluster_metadata',
            partitions: [this.fetchPartitionResponse(partition.partitionIndex, 0, records, logManager)],
          }],
        });
      }
      if (hasData) {
        responseBudget?.releaseBytes(responseReservationBytes);
      }
      await logManager.waitForDataAfter(generation, remainingWaitMs, signal);
    }
  }

  private voteResponse(apiVersion: number): KafkaVoteResponse {
    const response: KafkaVoteResponse = {
      apiVersion,
      errorCode: 0,
      topics: [],
    };
    if (apiVersion >= 1) {
      return {
        ...response,
        nodeEndpoints: this.currentLeaderEndpoints(),
      };
    }
    return response;
  }

  async handleFetchSnapshotRequest(
    apiVersion: number,
    body: Uint8Array,
    logManager: KafkaLogManager,
    maxResponseBytes: number,
  ): Promise<Uint8Array> {
    if (apiVersion < fetchSnapshotMinVersion || apiVersion > fetchSnapshotMaxVersion) {
      throw new KafkaProtocolError(`FetchSnapshot API version ${apiVersion} is not supported`);
    }
    const request = decodeFetchSnapshotRequest(apiVersion, body);
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return encodeFetchSnapshotResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: inconsistentClusterId,
        topics: [],
      });
    }
    if (request.maxBytes < 0 || request.topics.length !== 1 ||
      request.topics[0]?.partitions.length !== 1) {
      return encodeFetchSnapshotResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        topics: [],
      });
    }

    const topic = request.topics[0];
    const partition = topic?.partitions[0];
    if (!topic || !partition) {
      return encodeFetchSnapshotResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        topics: [],
      });
    }

    const latestSnapshot = logManager.latestMetadataSnapshot;
    let errorCode = 0;
    let size = 0n;
    let records: Uint8Array | null = null;
    if (topic.name !== '__cluster_metadata' || partition.partitionIndex !== 0) {
      errorCode = unknownTopicOrPartition;
    } else if (partition.currentLeaderEpoch < this.epoch) {
      errorCode = fencedLeaderEpoch;
    } else if (partition.currentLeaderEpoch > this.epoch) {
      errorCode = invalidRequest;
    } else if (!this.isLeader) {
      errorCode = notLeaderOrFollower;
    } else if (!latestSnapshot || latestSnapshot.endOffset !== partition.snapshotId.endOffset ||
      latestSnapshot.epoch !== partition.snapshotId.epoch) {
      errorCode = snapshotNotFoundErrorCode;
    } else if (partition.position < 0n || partition.position >= latestSnapshot.sizeBytes) {
      errorCode = positionOutOfRangeErrorCode;
      size = latestSnapshot.sizeBytes;
    } else {
      const chunk = await logManager.readMetadataSnapshotChunk(
        partition.snapshotId,
        partition.position,
        Math.max(0, Math.min(request.maxBytes, maxResponseBytes - 1_024)),
      );
      if (chunk) {
        size = chunk.size;
        records = chunk.records;
        this.recordReplicaFetch(request.replicaId, partition.snapshotId.endOffset, logManager);
      } else {
        errorCode = snapshotNotFoundErrorCode;
      }
    }

    const currentLeaderEndpoints = this.currentLeaderEndpoints();
    return encodeFetchSnapshotResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      topics: [{
        name: topic.name,
        partitions: [{
          partitionIndex: partition.partitionIndex,
          errorCode,
          snapshotId: partition.snapshotId,
          currentLeaderId: this.leaderId,
          currentLeaderEpoch: this.epoch,
          size,
          position: partition.position,
          records,
        }],
      }],
      ...(apiVersion >= 1 ? {
        nodeEndpoints: currentLeaderEndpoints.map(({ nodeId, host, port }) => ({ nodeId, host, port })),
      } : {}),
    });
  }

  private fetchErrorResponse(
    partitionIndex: number,
    errorCode: number,
    logManager: KafkaLogManager,
  ): Uint8Array {
    return encodeRaftFetchResponseV12({
      errorCode: 0,
      sessionId: 0,
      topics: [{
        name: '__cluster_metadata',
        partitions: [this.fetchPartitionResponse(partitionIndex, errorCode, null, logManager)],
      }],
    });
  }

  private fetchPartitionResponse(
    partitionIndex: number,
    errorCode: number,
    records: Uint8Array | null,
    logManager: KafkaLogManager,
    divergingEpoch?: { readonly epoch: number; readonly endOffset: bigint },
  ): KafkaRaftFetchPartitionResponse {
    const highWatermark = logManager.metadataLogHighWatermark;
    return {
      partitionIndex,
      errorCode,
      highWatermark,
      lastStableOffset: -1n,
      logStartOffset: logManager.metadataLogStartOffset,
      currentLeaderId: this.leaderId,
      currentLeaderEpoch: this.epoch,
      preferredReadReplica: -1,
      records,
      ...(divergingEpoch === undefined ? {} : { divergingEpoch }),
    };
  }

  private currentLeaderEndpoints(): ReturnType<typeof controllerNodeEndpoint>[] {
    const leaderId = this.leaderId;
    if (leaderId < 0) {
      return [];
    }
    const leader = this.currentVoters.find((voter) => voter.nodeId === leaderId);
    return leader?.endpoints.map((endpoint) => controllerNodeEndpoint(leader.nodeId, endpoint)) ?? [];
  }

  private endpointFor(voter: KafkaStorageIdentity['controllerVoters'][number]) {
    return voter.endpoints.find((endpoint) => endpoint.name === this.identity.controllerEndpoint.name);
  }

  private failBackgroundTask(cause: unknown): void {
    this.stopped = true;
    if (this.electionTimer !== undefined) {
      clearTimeout(this.electionTimer);
      this.electionTimer = undefined;
    }
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    if (this.followerFetchTimer !== undefined) {
      clearTimeout(this.followerFetchTimer);
      this.followerFetchTimer = undefined;
    }
    if (this.partitionLeadershipTimer !== undefined) {
      clearTimeout(this.partitionLeadershipTimer);
      this.partitionLeadershipTimer = undefined;
    }
    process.emitWarning(new KafkaProtocolError('Kafka Raft controller background task failed', { cause }));
  }
}

function encodeTopLevelVoteError(apiVersion: number, errorCode: number): Uint8Array {
  return encodeVoteResponse({ apiVersion, errorCode, topics: [] });
}

function sameReplicaSet(left: readonly number[], right: readonly number[]): boolean {
  return left.length === right.length && left.every((replica, index) => replica === right[index]);
}

function completePartitionReassignment(
  replicas: readonly number[],
  addingReplicas: readonly number[],
  removingReplicas: readonly number[],
  targetIsr: readonly number[],
): { readonly replicas: readonly number[]; readonly isr: readonly number[] } | undefined {
  if (addingReplicas.length === 0 && removingReplicas.length === 0) {
    return undefined;
  }
  let completedIsr = [...targetIsr];
  let completedReplicas = [...replicas];
  if (removingReplicas.length > 0) {
    completedIsr = completedIsr.filter((replica) => !removingReplicas.includes(replica));
    completedReplicas = completedReplicas.filter((replica) => !removingReplicas.includes(replica));
    if (completedIsr.length === 0 || completedReplicas.length === 0) {
      return undefined;
    }
  }
  if (!addingReplicas.every((replica) => completedIsr.includes(replica))) {
    return undefined;
  }
  if (addingReplicas.length < removingReplicas.length &&
    !completedReplicas.every((replica) => completedIsr.includes(replica))) {
    return undefined;
  }
  return { replicas: completedReplicas, isr: completedIsr };
}

function alterPartitionResult(
  partitionIndex: number,
  errorCode: number,
  record?: KafkaPartitionRecord,
): KafkaAlterPartitionResponse['topics'][number]['partitions'][number] {
  return {
    partitionIndex,
    errorCode,
    leaderId: record?.leader ?? -1,
    leaderEpoch: record?.leaderEpoch ?? -1,
    isr: record?.isr ?? [],
    leaderRecoveryState: record?.leaderRecoveryState ?? 0,
    partitionEpoch: record?.partitionEpoch ?? -1,
  };
}

function alterPartitionCommitResult(
  partitionIndex: number,
  result: KafkaPartitionChangeResult,
): KafkaAlterPartitionResponse['topics'][number]['partitions'][number] {
  switch (result.status) {
    case 'updated':
      return alterPartitionResult(partitionIndex, 0, result.record);
    case 'stale':
      return alterPartitionResult(partitionIndex, newLeaderElected, result.record);
    case 'missing':
      return alterPartitionResult(partitionIndex, unknownTopicId);
    case 'timeout':
      return alterPartitionResult(partitionIndex, requestTimedOut, result.record);
  }
}

function emptyVoteTopic(
  partitionIndex: number,
  errorCode: number,
  leaderId: number,
  leaderEpoch: number,
  voteGranted = false,
) {
  return {
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex,
      errorCode,
      leaderId,
      leaderEpoch,
      voteGranted,
    }],
  };
}

function controllerNodeEndpoint(nodeId: number, endpoint: KafkaControllerEndpoint) {
  return { nodeId, host: endpoint.host, port: endpoint.port };
}

async function readQuorumState(path: string): Promise<PersistedQuorumState | undefined> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return undefined;
    }
    throw new KafkaProtocolError(`Kafka quorum state at ${path} could not be read`, { cause });
  }

  let value: unknown;
  try {
    value = JSON.parse(contents);
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka quorum state at ${path} contains invalid JSON`, { cause });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError(`Kafka quorum state at ${path} has an unsupported format`);
  }
  const state = value as Record<string, unknown>;
  if (state.data_version !== 1 || !isNodeId(state.leaderId, true) || !isNodeId(state.votedId, true) ||
    !Number.isSafeInteger(state.leaderEpoch) || (state.leaderEpoch as number) < 0 ||
    (state.leaderEpoch as number) > 0x7fff_ffff || typeof state.votedDirectoryId !== 'string' ||
    !isUuid(state.votedDirectoryId)) {
    throw new KafkaProtocolError(`Kafka quorum state at ${path} has invalid election fields`);
  }
  return {
    leaderId: state.leaderId,
    leaderEpoch: state.leaderEpoch as number,
    votedId: state.votedId,
    votedDirectoryId: state.votedDirectoryId,
    data_version: 1,
  };
}

async function writeQuorumState(path: string, state: PersistedQuorumState): Promise<void> {
  const temporaryPath = path + '.tmp';
  await unlink(temporaryPath).catch((cause: unknown) => {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw cause;
    }
  });
  let file: FileHandle | undefined;
  try {
    file = await open(temporaryPath, 'wx');
    await file.writeFile(JSON.stringify(state) + '\n', 'utf8');
    await file.sync();
    await file.close();
    file = undefined;
    await rename(temporaryPath, path);
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } catch (cause) {
    await file?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    throw new KafkaProtocolError(`Kafka quorum state at ${path} could not be written`, { cause });
  }
}

function isNodeId(value: unknown, allowSentinel: boolean): value is number {
  return Number.isSafeInteger(value) && (value as number) <= 0x7fff_ffff &&
    (value as number) >= (allowSentinel ? -1 : 0);
}

function isUuid(value: string): boolean {
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value;
}
