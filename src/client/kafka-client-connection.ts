import { kafkaErrorNames as brokerErrorNames, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { isAbsolute } from 'node:path';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { requestHeaderVersionForApi as requestHeaderVersion, responseHeaderVersionForApi as responseHeaderVersion } from '../protocol/frame.js';
import { apiVersionsKey, negotiateApiVersion, type KafkaApiVersion } from '../protocol/api-versions.js';
import { decodeMetadataResponse, decodeMetadataResponseV1, type KafkaBroker, type KafkaMetadata, type KafkaMetadataTopicInput } from '../protocol/metadata.js';
import { decodeDescribeTopicPartitionsResponse, describeTopicPartitionsApiKey, encodeDescribeTopicPartitionsRequest, type KafkaDescribeTopicPartitionsRequest, type KafkaDescribeTopicPartitionsResponse } from '../protocol/topic-partitions.js';
import { decodeDescribeClusterResponse, describeClusterApiKey, describeClusterBrokerEndpoint, describeClusterControllerEndpoint, describeClusterMaxVersion, describeClusterMinVersion, encodeDescribeClusterRequest, type KafkaDescribeClusterRequest, type KafkaDescribeClusterResponse } from '../protocol/describe-cluster.js';
import { decodeDescribeProducersResponse, describeProducersApiKey, encodeDescribeProducersRequest, type KafkaDescribeProducersRequest, type KafkaDescribeProducersResponse } from '../protocol/describe-producers.js';
import { decodeDescribeLogDirsResponse, describeLogDirsApiKey, describeLogDirsMaxVersion, describeLogDirsMinVersion, encodeDescribeLogDirsRequest } from '../protocol/log-dirs.js';
import { alterReplicaLogDirsApiKey, alterReplicaLogDirsMaxVersion, alterReplicaLogDirsMinVersion, decodeAlterReplicaLogDirsResponse, encodeAlterReplicaLogDirsRequest } from '../protocol/alter-replica-log-dirs.js';
import { electLeadersApiKey, electLeadersMaxVersion, electLeadersMinVersion, encodeElectLeadersRequest, decodeElectLeadersResponse, preferredLeaderElection, uncleanLeaderElection, type KafkaElectLeadersResponse } from '../protocol/elect-leaders.js';
import { alterPartitionReassignmentsApiKey, alterPartitionReassignmentsMaxVersion, alterPartitionReassignmentsMinVersion, decodeAlterPartitionReassignmentsResponse, decodeListPartitionReassignmentsResponse, encodeAlterPartitionReassignmentsRequest, encodeListPartitionReassignmentsRequest, listPartitionReassignmentsApiKey, listPartitionReassignmentsMaxVersion, listPartitionReassignmentsMinVersion, type KafkaAlterPartitionReassignmentsResponse, type KafkaListPartitionReassignmentsResponse } from '../protocol/partition-reassignments.js';
import { decodeListTransactionsResponse, encodeListTransactionsRequest, listTransactionsApiKey, listTransactionsMaxVersion, listTransactionsMinVersion, type KafkaListTransactionsResponse } from '../protocol/transaction-admin.js';
import { decodeDescribeQuorumResponse, describeQuorumApiKey, describeQuorumMaxVersion, describeQuorumMinVersion, encodeDescribeQuorumRequest, type KafkaDescribeQuorumResponse } from '../protocol/describe-quorum.js';
import { decodeUnregisterBrokerResponse, encodeUnregisterBrokerRequest, unregisterBrokerApiKey, unregisterBrokerMaxVersion } from '../protocol/broker-lifecycle.js';
import { decodeControllerLifecycleResponse, encodeControllerRegistrationRequest, encodeUnregisterControllerRequest, controllerRegistrationApiKey, controllerRegistrationMaxVersion, unregisterControllerApiKey, unregisterControllerMaxVersion, type KafkaControllerRegistrationRequest } from '../protocol/controller-lifecycle.js';
import { addRaftVoterApiKey, addRaftVoterMaxVersion, decodeAddRaftVoterResponse, decodeRemoveRaftVoterResponse, encodeAddRaftVoterRequest, encodeRemoveRaftVoterRequest, removeRaftVoterApiKey, removeRaftVoterMaxVersion, type KafkaAddRaftVoterRequest, type KafkaAddRaftVoterResponse, type KafkaRemoveRaftVoterRequest, type KafkaRemoveRaftVoterResponse } from '../protocol/raft-voters.js';
import { type KafkaProduceMessage } from '../protocol/produce.js';
import { KafkaConnection, type KafkaResponse } from '../network/kafka-connection.js';
import { emitKafkaLog } from '../observability.js';
import { authenticateKafkaConnection } from './sasl.js';
import { KafkaBrokerConnectionError, assertMetadataSuccess, canRefreshMetadataFromAnotherBroker, isRetryableBootstrapConnectionFailure, kafkaClientDebug, mergeKafkaMetadata, metadataApiKey, metadataRequestBody, positiveInteger, positiveMurmur2, requestApiVersions, topicMetadataRetryIntervalMs, waitForAbort } from './kafka-client-shared.js';
import type { KafkaAlterPartitionReassignmentsOptions, KafkaAlterReplicaLogDirsBrokerResponse, KafkaAlterReplicaLogDirsOptions, KafkaBrokerAddress, KafkaBrokerConnection, KafkaBrokerRequestOptions, KafkaDescribeLogDirsBrokerResponse, KafkaDescribeLogDirsOptions, KafkaElectLeadersOptions, KafkaListPartitionReassignmentsOptions, KafkaListTransactionsOptions } from './kafka-client-shared.js';
import { KafkaClientBase } from './kafka-client-base.js';

export abstract class KafkaClientConnection extends KafkaClientBase {
  get connected(): boolean {
    return (this.state === 'connected' && this.connection?.connected === true) ||
      this.controllerBootstrapConnection?.connection.connected === true ||
      [...this.nodeConnections.values()].some(({ connection }) => connection.connected);
  }

  get apiVersions(): readonly KafkaApiVersion[] {
    return this.apiVersionList.length > 0
      ? this.apiVersionList
      : this.controllerBootstrapConnection?.apiVersions ??
        [...this.nodeConnections.values()][0]?.apiVersions ?? [];
  }

  get metadataSnapshot(): KafkaMetadata | undefined {
    return this.metadataValue;
  }

  protected isClosed(): boolean {
    return this.state === 'closed';
  }

  protected startMetadataRefreshTimer(): void {
    if (this.metadataRefreshIntervalMs === 0 || this.metadataRefreshTimer !== undefined || this.isClosed()) {
      return;
    }
    this.metadataRefreshTimer = setInterval(() => {
      if (this.metadataRequestsInFlight > 0 || this.metadataRefreshTask !== undefined || this.isClosed()) {
        return;
      }
      const task = this.fetchMetadata().then(() => {
        this.metadataRefreshFailureReported = false;
      }).catch((cause: unknown) => {
        if (!this.onLog) {
          kafkaClientDebug('periodic metadata refresh failed: %O', cause);
          return;
        }
        if (this.metadataRefreshFailureReported) {
          return;
        }
        this.metadataRefreshFailureReported = true;
        emitKafkaLog(this.onLog, {
          level: 'warn',
          component: 'client',
          message: 'Kafka client metadata refresh failed; retries will continue',
          cause,
        });
      }).finally(() => {
        if (this.metadataRefreshTask === task) {
          this.metadataRefreshTask = undefined;
        }
      });
      this.metadataRefreshTask = task;
    }, this.metadataRefreshIntervalMs);
    this.metadataRefreshTimer.unref?.();
  }

  async connect(): Promise<void> {
    return this.connectInternal();
  }

  protected async connectInternal(deadlineMs?: number): Promise<void> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    if (this.brokers.length === 0) {
      throw new KafkaProtocolError('Kafka broker bootstrap addresses are required for broker APIs');
    }
    if (this.state === 'connected' && this.connection?.connected) {
      return;
    }
    if (this.connectionTask) {
      return this.connectionTask;
    }
    this.connection?.close();
    this.connection = undefined;
    const opening = this.connectToBootstrapBroker(deadlineMs);
    this.connectionTask = opening;
    try {
      await opening;
    } finally {
      if (this.connectionTask === opening) {
        this.connectionTask = undefined;
      }
    }
  }

  protected async connectToBootstrapBroker(deadlineMs?: number): Promise<void> {
    this.state = 'connecting';
    const failures: Error[] = [];
    for (let brokerIndex = 0; brokerIndex < this.brokers.length; brokerIndex += 1) {
      const broker = this.brokers[brokerIndex];
      if (!broker) {
        continue;
      }
      const remainingMs = deadlineMs === undefined ? undefined : deadlineMs - Date.now();
      if (remainingMs !== undefined && remainingMs <= 0) {
        failures.push(new KafkaTransportError('Kafka Produce delivery deadline expired'));
        break;
      }
      const brokerAttemptTimeoutMs = remainingMs === undefined
        ? undefined
        : Math.max(1, Math.floor(remainingMs / (this.brokers.length - brokerIndex)));
      const connection = new KafkaConnection({
        ...broker,
        clientId: this.clientId,
        connectionTimeoutMs: brokerAttemptTimeoutMs === undefined
          ? this.connectionTimeoutMs
          : Math.max(1, Math.min(this.connectionTimeoutMs, brokerAttemptTimeoutMs)),
        requestTimeoutMs: brokerAttemptTimeoutMs === undefined
          ? this.requestTimeoutMs
          : Math.max(1, Math.min(this.requestTimeoutMs, brokerAttemptTimeoutMs)),
        maxFrameBytes: this.maxFrameBytes,
        ...(this.onRequest ? { onRequest: this.onRequest } : {}),
        ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
      });
      this.connection = connection;
      const deadlineTimer = brokerAttemptTimeoutMs === undefined
        ? undefined
        : setTimeout(() => connection.close(), brokerAttemptTimeoutMs);
      try {
        await connection.connect();
        const apiVersions = await requestApiVersions(connection);
        negotiateApiVersion(apiVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
        await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
        const metadataVersion = negotiateApiVersion(
          apiVersions,
          metadataApiKey,
          { minimum: 0, maximum: 13 },
        );
        const metadataResponse = await connection.request({
          apiKey: metadataApiKey,
          apiVersion: metadataVersion,
          body: metadataRequestBody(undefined, metadataVersion),
          requestHeaderVersion: requestHeaderVersion(metadataApiKey, metadataVersion),
          responseHeaderVersion: responseHeaderVersion(metadataApiKey, metadataVersion),
        });
        const metadata = decodeMetadataResponse(metadataVersion, metadataResponse.body);
        assertMetadataSuccess(metadata);
        if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
          throw new KafkaTransportError('Kafka Produce delivery deadline expired');
        }
        if (this.state !== 'connecting') {
          throw new KafkaTransportError('Kafka client closed during connection setup');
        }
        this.connection = connection;
        this.apiVersionList = apiVersions;
        this.metadataValue = mergeKafkaMetadata(this.metadataValue, metadata, undefined);
        this.cacheMatchingBrokerConnections(connection, apiVersions, this.metadataValue, broker);
        this.state = 'connected';
        this.startMetadataRefreshTimer();
        return;
      } catch (cause) {
        connection.close();
        if (this.connection === connection) {
          this.connection = undefined;
        }
        if (this.isClosed()) {
          throw new KafkaTransportError('Kafka client closed during connection setup', { cause });
        }
        failures.push(cause instanceof Error ? cause : new Error(String(cause)));
        if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
          break;
        }
      } finally {
        if (deadlineTimer !== undefined) {
          clearTimeout(deadlineTimer);
        }
      }
    }
    this.state = 'new';
    throw new AggregateError(failures, 'Unable to connect to any Kafka bootstrap broker');
  }

  protected async connectForDeliveryDeadline(deadlineMs: number): Promise<void> {
    let lastFailure: Error | undefined;
    for (let attempt = 0; Date.now() < deadlineMs; attempt += 1) {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        const deadline = new Promise<void>((_resolve, reject) => {
          deadlineTimer = setTimeout(() => {
            reject(new KafkaTransportError('Kafka Produce delivery deadline expired'));
          }, remainingMs);
        });
        await Promise.race([this.connectInternal(deadlineMs), deadline]);
        if (Date.now() >= deadlineMs) {
          throw new KafkaTransportError('Kafka Produce delivery deadline expired');
        }
        return;
      } catch (cause) {
        if (this.isClosed() || !isRetryableBootstrapConnectionFailure(cause)) {
          throw cause;
        }
        lastFailure = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka bootstrap connection failed', { cause });
        const retryRemainingMs = deadlineMs - Date.now();
        if (retryRemainingMs <= 0) {
          break;
        }
        await new Promise((resolve) => {
          setTimeout(resolve, Math.min(25 * (attempt + 1), 250, retryRemainingMs));
        });
      } finally {
        if (deadlineTimer !== undefined) {
          clearTimeout(deadlineTimer);
        }
      }
    }
    throw lastFailure ?? new KafkaTransportError('Kafka Produce delivery deadline expired');
  }

  async fetchMetadata(
    topics?: readonly KafkaMetadataTopicInput[],
    requestTimeoutMs?: number,
  ): Promise<KafkaMetadata> {
    const timeoutMs = requestTimeoutMs === undefined
      ? undefined
      : positiveInteger(requestTimeoutMs, 'requestTimeoutMs');
    this.metadataRequestsInFlight += 1;
    try {
      let bootstrapError: unknown;
      try {
        await this.connect();
        const connection = this.connection;
        if (!connection) {
          throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
        }
        const version = negotiateApiVersion(
          this.apiVersionList,
          metadataApiKey,
          { minimum: 0, maximum: 13 },
        );
        const response = await connection.request({
          apiKey: metadataApiKey,
          apiVersion: version,
          body: metadataRequestBody(topics, version),
          requestHeaderVersion: requestHeaderVersion(metadataApiKey, version),
          responseHeaderVersion: responseHeaderVersion(metadataApiKey, version),
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
        });
        const metadata = decodeMetadataResponse(version, response.body);
        assertMetadataSuccess(metadata);
        const merged = mergeKafkaMetadata(this.metadataValue, metadata, topics);
        this.metadataValue = merged;
        this.cacheMatchingBrokerConnections(connection, this.apiVersionList, merged);
        return merged;
      } catch (cause) {
        if (this.isClosed() || !canRefreshMetadataFromAnotherBroker(cause)) {
          throw cause;
        }
        bootstrapError = cause;
      }

      const knownBrokers = this.metadataValue?.brokers ?? [];
      if (knownBrokers.length === 0) {
        throw bootstrapError;
      }
      const failures: unknown[] = [bootstrapError];
      for (const broker of knownBrokers) {
        try {
          const { response, apiVersion } = await this.requestToBrokerWithVersion(
            broker,
            metadataApiKey,
            { minimum: 0, maximum: 13 },
            (version) => metadataRequestBody(topics, version),
            true,
            timeoutMs === undefined ? {} : { timeoutMs },
          );
          if (!response) {
            throw new KafkaProtocolError('Kafka broker returned no Metadata response');
          }
          const metadata = decodeMetadataResponse(apiVersion, response.body);
          assertMetadataSuccess(metadata);
          const merged = mergeKafkaMetadata(this.metadataValue, metadata, topics);
          this.metadataValue = merged;
          const brokerConnection = this.nodeConnections.get(broker.nodeId);
          if (brokerConnection) {
            this.cacheMatchingBrokerConnections(
              brokerConnection.connection,
              brokerConnection.apiVersions,
              merged,
            );
          }
          return merged;
        } catch (cause) {
          if (!canRefreshMetadataFromAnotherBroker(cause)) {
            throw cause;
          }
          failures.push(cause);
        }
      }
      throw new AggregateError(failures, 'Kafka Metadata failed on the bootstrap and known brokers');
    } finally {
      this.metadataRequestsInFlight -= 1;
    }
  }

  /** @internal */
  async describeTopicPartitions(
    request: KafkaDescribeTopicPartitionsRequest = {},
  ): Promise<KafkaDescribeTopicPartitionsResponse> {
    const response = await this.requestBootstrapBroker(
      describeTopicPartitionsApiKey,
      { minimum: 0, maximum: 0 },
      encodeDescribeTopicPartitionsRequest(request),
    );
    return decodeDescribeTopicPartitionsResponse(response.body);
  }

  /** @internal */
  async describeProducers(
    request: KafkaDescribeProducersRequest,
  ): Promise<KafkaDescribeProducersResponse> {
    if (request.topics.length === 0) {
      return { throttleTimeMs: 0, topics: [] };
    }
    const metadata = await this.fetchMetadata([...new Set(request.topics.map(({ name }) => name))]);
    const metadataTopics = new Map(metadata.topics
      .filter((topic): topic is typeof topic & { readonly name: string } => topic.name !== null)
      .map((topic) => [topic.name, topic]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const brokerRequests = new Map<number, Map<string, Set<number>>>();
    const bootstrapRequests = new Map<string, Set<number>>();
    for (const topicRequest of request.topics) {
      const topicMetadata = metadataTopics.get(topicRequest.name);
      for (const partitionIndex of topicRequest.partitionIndexes) {
        const partitionMetadata = topicMetadata?.errorCode === 0
          ? topicMetadata.partitions.find((candidate) => candidate.partitionIndex === partitionIndex &&
            candidate.errorCode === 0)
          : undefined;
        const broker = partitionMetadata ? brokers.get(partitionMetadata.leaderId) : undefined;
        const target = broker ? brokerRequests.get(broker.nodeId) ?? new Map<string, Set<number>>() :
          bootstrapRequests;
        if (broker) {
          brokerRequests.set(broker.nodeId, target);
        }
        const partitions = target.get(topicRequest.name) ?? new Set<number>();
        partitions.add(partitionIndex);
        target.set(topicRequest.name, partitions);
      }
    }

    const results = new Map<string, Map<number, KafkaDescribeProducersResponse['topics'][number]['partitions'][number]>>();
    const record = (response: KafkaDescribeProducersResponse): void => {
      for (const topic of response.topics) {
        const partitions = results.get(topic.name) ?? new Map();
        for (const partition of topic.partitions) {
          partitions.set(partition.partitionIndex, partition);
        }
        results.set(topic.name, partitions);
      }
    };
    const encodeTopicRequests = (topics: Map<string, Set<number>>) => [...topics.entries()].map(([name, indexes]) => ({
      name,
      partitionIndexes: [...indexes],
    }));
    const brokerResults = await Promise.all([...brokerRequests.entries()].map(async ([nodeId, topics]) => {
      const broker = brokers.get(nodeId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${nodeId}`);
      }
      const { response } = await this.requestToBrokerWithVersion(
        broker,
        describeProducersApiKey,
        { minimum: 0, maximum: 0 },
        (apiVersion) => encodeDescribeProducersRequest(apiVersion, { topics: encodeTopicRequests(topics) }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return a DescribeProducers response');
      }
      return decodeDescribeProducersResponse(0, response.body);
    }));
    let throttleTimeMs = 0;
    for (const response of brokerResults) {
      record(response);
      throttleTimeMs = Math.max(throttleTimeMs, response.throttleTimeMs);
    }
    if (bootstrapRequests.size > 0) {
      const response = await this.requestBootstrapBroker(
        describeProducersApiKey,
        { minimum: 0, maximum: 0 },
        encodeDescribeProducersRequest(0, { topics: encodeTopicRequests(bootstrapRequests) }),
      );
      const decoded = decodeDescribeProducersResponse(0, response.body);
      record(decoded);
      throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    }
    const topics = request.topics.map((topicRequest) => ({
      name: topicRequest.name,
      partitions: topicRequest.partitionIndexes.map((partitionIndex) =>
        results.get(topicRequest.name)?.get(partitionIndex) ?? {
          partitionIndex,
          errorCode: 3,
          errorMessage: null,
          activeProducers: [],
        }),
    }));
    return { throttleTimeMs, topics };
  }

  /** @internal */
  async describeLogDirs(
    request: KafkaDescribeLogDirsOptions = {},
  ): Promise<readonly KafkaDescribeLogDirsBrokerResponse[]> {
    if (request.brokerIds?.length === 0) {
      return [];
    }
    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const brokerIds = request.brokerIds === undefined
      ? metadata.brokers.map(({ nodeId }) => nodeId)
      : [...new Set(request.brokerIds)];
    const targets = brokerIds.map((brokerId) => {
      const broker = brokers.get(brokerId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${brokerId}`);
      }
      return broker;
    });
    const results = await Promise.all(targets.map(async (broker) => {
      const { response, apiVersion } = await this.requestToBrokerWithVersion(
        broker,
        describeLogDirsApiKey,
        { minimum: describeLogDirsMinVersion, maximum: describeLogDirsMaxVersion },
        (version) => encodeDescribeLogDirsRequest(version, { topics: request.topics ?? null }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return a DescribeLogDirs response');
      }
      const decoded = decodeDescribeLogDirsResponse(apiVersion, response.body);
      if (decoded.errorCode !== 0) {
        const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
        throw new KafkaBrokerError(decoded.errorCode, `Kafka DescribeLogDirs failed: ${errorName}`);
      }
      return { brokerId: broker.nodeId, response: decoded };
    }));
    return results.sort((left, right) => left.brokerId - right.brokerId);
  }

  /** @internal */
  async alterReplicaLogDirs(
    request: KafkaAlterReplicaLogDirsOptions,
  ): Promise<readonly KafkaAlterReplicaLogDirsBrokerResponse[]> {
    if (request.assignments.length === 0) {
      return [];
    }
    const byBroker = new Map<number, Map<string, Map<string, Set<number>>>>();
    const requestedPaths = new Map<string, string>();
    for (const assignment of request.assignments) {
      if (!Number.isSafeInteger(assignment.brokerId) || assignment.brokerId < 0 ||
        assignment.brokerId > 0x7fff_ffff || !Number.isSafeInteger(assignment.partition) ||
        assignment.partition < 0 || assignment.partition > 0x7fff_ffff ||
        assignment.topic.length === 0 || !isAbsolute(assignment.logDir)) {
        throw new KafkaProtocolError(
          'AlterReplicaLogDirs assignments require valid broker, topic, partition, and absolute log directory values',
        );
      }
      const replicaKey = `${assignment.brokerId}\u0000${assignment.topic}\u0000${assignment.partition}`;
      const previousPath = requestedPaths.get(replicaKey);
      if (previousPath !== undefined && previousPath !== assignment.logDir) {
        throw new KafkaProtocolError('A Kafka replica cannot be assigned to multiple log directories in one request');
      }
      requestedPaths.set(replicaKey, assignment.logDir);
      const directories = byBroker.get(assignment.brokerId) ?? new Map<string, Map<string, Set<number>>>();
      byBroker.set(assignment.brokerId, directories);
      const topics = directories.get(assignment.logDir) ?? new Map<string, Set<number>>();
      directories.set(assignment.logDir, topics);
      const partitions = topics.get(assignment.topic) ?? new Set<number>();
      topics.set(assignment.topic, partitions);
      partitions.add(assignment.partition);
    }

    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const requests = [...byBroker.entries()].map(([brokerId, directories]) => {
      const broker = brokers.get(brokerId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${brokerId}`);
      }
      const dirs = [...directories.entries()].map(([path, topics]) => ({
        path,
        topics: [...topics.entries()].map(([name, partitions]) => ({ name, partitions: [...partitions] })),
      }));
      return { broker, dirs };
    });
    const results = await Promise.all(requests.map(async ({ broker, dirs }) => {
      const { response, apiVersion } = await this.requestToBrokerWithVersion(
        broker,
        alterReplicaLogDirsApiKey,
        { minimum: alterReplicaLogDirsMinVersion, maximum: alterReplicaLogDirsMaxVersion },
        (version) => encodeAlterReplicaLogDirsRequest(version, { dirs }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return an AlterReplicaLogDirs response');
      }
      return { brokerId: broker.nodeId, response: decodeAlterReplicaLogDirsResponse(apiVersion, response.body) };
    }));
    return results.sort((left, right) => left.brokerId - right.brokerId);
  }

  /** @internal */
  async electLeaders(request: KafkaElectLeadersOptions = {}): Promise<KafkaElectLeadersResponse> {
    const electionType = request.electionType === 'unclean' ? uncleanLeaderElection : preferredLeaderElection;
    const timeoutMs = request.timeoutMs ?? 60_000;
    const topicPartitions = request.topicPartitions ?? null;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('ElectLeaders timeout must be a non-negative INT32');
    }
    if (topicPartitions !== null) {
      for (const topic of topicPartitions) {
        if (typeof topic.topic !== 'string' || topic.topic.length === 0 ||
          topic.partitions.some((partition) => !Number.isSafeInteger(partition) || partition < 0 ||
            partition > 0x7fff_ffff)) {
          throw new KafkaProtocolError(
            'ElectLeaders topic partitions require a topic name and non-negative INT32 partition indexes',
          );
        }
      }
    }
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      electLeadersApiKey,
      {
        minimum: electionType === uncleanLeaderElection ? 1 : electLeadersMinVersion,
        maximum: electLeadersMaxVersion,
      },
      (version) => encodeElectLeadersRequest(version, { electionType, topicPartitions, timeoutMs }),
    );
    const decoded = decodeElectLeadersResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode, `Kafka ElectLeaders failed: ${errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async alterPartitionReassignments(
    request: KafkaAlterPartitionReassignmentsOptions,
  ): Promise<KafkaAlterPartitionReassignmentsResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      alterPartitionReassignmentsApiKey,
      { minimum: alterPartitionReassignmentsMinVersion, maximum: alterPartitionReassignmentsMaxVersion },
      (version) => encodeAlterPartitionReassignmentsRequest(version, request),
    );
    const decoded = decodeAlterPartitionReassignmentsResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(
        decoded.errorCode,
        `Kafka AlterPartitionReassignments failed: ${errorName}`,
      );
    }
    return decoded;
  }

  /** @internal */
  async listPartitionReassignments(
    request: KafkaListPartitionReassignmentsOptions = {},
  ): Promise<KafkaListPartitionReassignmentsResponse> {
    const { response } = await this.requestAdminBrokerWithVersion(
      listPartitionReassignmentsApiKey,
      { minimum: listPartitionReassignmentsMinVersion, maximum: listPartitionReassignmentsMaxVersion },
      () => encodeListPartitionReassignmentsRequest(request),
    );
    const decoded = decodeListPartitionReassignmentsResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(
        decoded.errorCode,
        `Kafka ListPartitionReassignments failed: ${errorName}`,
      );
    }
    return decoded;
  }

  /** @internal */
  async listTransactions(
    request: KafkaListTransactionsOptions = {},
  ): Promise<KafkaListTransactionsResponse> {
    const metadata = await this.fetchMetadata(['__transaction_state']);
    const stateTopic = metadata.topics.find(({ name }) => name === '__transaction_state');
    const leaders = new Set((stateTopic?.errorCode === 0 ? stateTopic.partitions : [])
      .filter(({ leaderId }) => leaderId >= 0)
      .map(({ leaderId }) => leaderId));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const targets = [...leaders].map((nodeId) => brokers.get(nodeId)).filter((broker) => broker !== undefined);
    const responses = targets.length === 0
      ? [await this.requestAdminBrokerWithVersion(
        listTransactionsApiKey,
        { minimum: listTransactionsMinVersion, maximum: listTransactionsMaxVersion },
        (version) => encodeListTransactionsRequest(version, request),
      ).then(({ response }) => decodeListTransactionsResponse(response.body))]
      : await Promise.all(targets.map(async (broker) => {
        const { response } = await this.requestToBrokerWithVersion(
          broker,
          listTransactionsApiKey,
          { minimum: listTransactionsMinVersion, maximum: listTransactionsMaxVersion },
          (version) => encodeListTransactionsRequest(version, request),
        );
        if (!response) {
          throw new KafkaProtocolError('Kafka broker did not return a ListTransactions response');
        }
        return decodeListTransactionsResponse(response.body);
      }));
    const failed = responses.find(({ errorCode }) => errorCode !== 0);
    if (failed) {
      const errorName = brokerErrorNames.get(failed.errorCode) ?? `Kafka error ${failed.errorCode}`;
      throw new KafkaBrokerError(failed.errorCode, `Kafka ListTransactions failed: ${errorName}`);
    }
    const transactionStates = new Map(responses.flatMap(({ transactionStates: states }) =>
      states.map((state) => [state.transactionalId, state] as const)));
    return {
      throttleTimeMs: responses.reduce((maximum, response) => Math.max(maximum, response.throttleTimeMs), 0),
      errorCode: 0,
      unknownStateFilters: [...new Set(responses.flatMap(({ unknownStateFilters }) => unknownStateFilters))],
      transactionStates: [...transactionStates.values()].sort((left, right) =>
        left.transactionalId.localeCompare(right.transactionalId)),
    };
  }

  /** @internal */
  async describeMetadataQuorum(): Promise<KafkaDescribeQuorumResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      describeQuorumApiKey,
      { minimum: describeQuorumMinVersion, maximum: describeQuorumMaxVersion },
      (version) => encodeDescribeQuorumRequest(version, {
        topics: [{ name: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] }],
      }),
    );
    const decoded = decodeDescribeQuorumResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka DescribeQuorum failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<KafkaAddRaftVoterResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      addRaftVoterApiKey,
      { minimum: 0, maximum: addRaftVoterMaxVersion },
      (version) => encodeAddRaftVoterRequest(version, request),
    );
    const decoded = decodeAddRaftVoterResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka AddRaftVoter failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<KafkaRemoveRaftVoterResponse> {
    const { response } = await this.requestAdminBrokerWithVersion(
      removeRaftVoterApiKey,
      { minimum: 0, maximum: removeRaftVoterMaxVersion },
      () => encodeRemoveRaftVoterRequest(request),
    );
    const decoded = decodeRemoveRaftVoterResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka RemoveRaftVoter failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async unregisterBroker(brokerId: number): Promise<void> {
    const { response } = await this.requestAdminBrokerWithVersion(
      unregisterBrokerApiKey,
      { minimum: 0, maximum: unregisterBrokerMaxVersion },
      (version) => encodeUnregisterBrokerRequest(version, { brokerId }),
    );
    const decoded = decodeUnregisterBrokerResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka UnregisterBroker failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async registerController(request: KafkaControllerRegistrationRequest): Promise<void> {
    const controllerConnection = await this.connectionForControllerBootstrap();
    const apiVersion = negotiateApiVersion(controllerConnection.apiVersions, controllerRegistrationApiKey, {
      minimum: 0,
      maximum: controllerRegistrationMaxVersion,
    });
    const response = await controllerConnection.connection.request({
      apiKey: controllerRegistrationApiKey,
      apiVersion,
      body: encodeControllerRegistrationRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersion(controllerRegistrationApiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(controllerRegistrationApiKey, apiVersion),
    });
    const decoded = decodeControllerLifecycleResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka ControllerRegistration failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async unregisterController(controllerId: number): Promise<void> {
    const { response } = await this.requestAdminBrokerWithVersion(
      unregisterControllerApiKey,
      { minimum: 0, maximum: unregisterControllerMaxVersion },
      (version) => encodeUnregisterControllerRequest(version, { controllerId }),
    );
    const decoded = decodeControllerLifecycleResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka UnregisterController failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async describeCluster(
    request: KafkaDescribeClusterRequest = {},
  ): Promise<KafkaDescribeClusterResponse> {
    const endpointType = request.endpointType ?? describeClusterBrokerEndpoint;
    const useControllerEndpoint = endpointType === describeClusterControllerEndpoint;
    let connection: KafkaConnection;
    let apiVersions: readonly KafkaApiVersion[];
    if (useControllerEndpoint) {
      const controllerConnection = await this.connectionForControllerBootstrap();
      connection = controllerConnection.connection;
      apiVersions = controllerConnection.apiVersions;
    } else {
      await this.connect();
      const brokerConnection = this.connection;
      if (!brokerConnection) {
        throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
      }
      connection = brokerConnection;
      apiVersions = this.apiVersionList;
    }
    const apiVersion = negotiateApiVersion(apiVersions, describeClusterApiKey, {
      minimum: describeClusterMinVersion,
      maximum: describeClusterMaxVersion,
    });
    const response = await connection.request({
      apiKey: describeClusterApiKey,
      apiVersion,
      body: encodeDescribeClusterRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersion(describeClusterApiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(describeClusterApiKey, apiVersion),
    });
    const result = decodeDescribeClusterResponse(apiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode,
        `Kafka DescribeCluster failed: ${result.errorMessage ?? errorName}`);
    }
    return result;
  }

  /** @internal */
  async requestBootstrapBroker(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const connection = this.connection;
    if (!connection) {
      throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    return connection.request({
      apiKey,
      apiVersion,
      body,
      requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      ...(requestOptions.timeoutMs === undefined ? {} : { timeoutMs: requestOptions.timeoutMs }),
      ...(requestOptions.signal === undefined ? {} : { signal: requestOptions.signal }),
    });
  }

  /** @internal */
  async requestBroker(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const response = await this.requestToBroker(broker, apiKey, supportedVersions, body, true, requestOptions);
    if (!response) {
      throw new KafkaProtocolError('Kafka broker did not return a response');
    }
    return response;
  }

  /** @internal */
  async requestBrokerWithVersion(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const brokerConnection = await waitForAbort(this.connectionForBroker(
      broker,
      requestOptions.connectionScope,
      requestOptions.connectionTimeoutMs,
    ), requestOptions.signal);
    const apiVersion = negotiateApiVersion(brokerConnection.apiVersions, apiKey, supportedVersions);
    try {
      const response = await brokerConnection.connection.request({
        apiKey,
        apiVersion,
        body: bodyForVersion(apiVersion),
        requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
        ...(requestOptions.minimumTimeoutMs === undefined
          ? {}
          : { minimumTimeoutMs: requestOptions.minimumTimeoutMs }),
        ...(requestOptions.timeoutMs === undefined ? {} : { timeoutMs: requestOptions.timeoutMs }),
        ...(requestOptions.signal === undefined ? {} : { signal: requestOptions.signal }),
      });
      return { response, apiVersion };
    } catch (cause) {
      if (!brokerConnection.connection.connected) {
        this.removeBrokerConnection(broker.nodeId, requestOptions.connectionScope);
      }
      throw cause;
    }
  }

  protected async requestAdminBroker(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
  ): Promise<KafkaResponse> {
    return (await this.requestAdminBrokerWithVersion(apiKey, supportedVersions, () => body)).response;
  }

  protected async requestAdminBrokerWithVersion(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    const metadataResponse = await this.requestBootstrapBroker(
      metadataApiKey,
      { minimum: 1, maximum: 1 },
      metadataRequestBody([], 1),
    );
    const metadata = decodeMetadataResponseV1(metadataResponse.body);
    const controller = metadata.brokers.find(({ nodeId }) => nodeId === metadata.controllerId);
    if (controller) {
      const brokerConnection = await this.connectionForBroker(controller);
      const apiVersion = negotiateApiVersion(brokerConnection.apiVersions, apiKey, supportedVersions);
      const response = await brokerConnection.connection.request({
        apiKey,
        apiVersion,
        body: bodyForVersion(apiVersion),
        requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      });
      return { response, apiVersion };
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    const response = await this.requestBootstrapBroker(
      apiKey,
      { minimum: apiVersion, maximum: apiVersion },
      bodyForVersion(apiVersion),
    );
    return { response, apiVersion };
  }

  protected async topicMetadata(topic: string, deliveryDeadlineMs?: number) {
    let metadata = this.metadataValue?.topics.find((candidate) => candidate.name === topic);
    if (metadata?.errorCode === 0) {
      return metadata;
    }

    const deadline = Math.min(
      Date.now() + this.requestTimeoutMs,
      deliveryDeadlineMs ?? Number.POSITIVE_INFINITY,
    );
    while (true) {
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        throw this.produceError(unknownTopicOrPartition, topic);
      }
      await this.fetchMetadata([topic], Math.min(this.requestTimeoutMs, remainingMs));
      metadata = this.metadataValue?.topics.find((candidate) => candidate.name === topic);
      if (metadata?.errorCode === 0) {
        return metadata;
      }
      if (metadata && metadata.errorCode !== unknownTopicOrPartition) {
        throw this.produceError(metadata.errorCode, topic);
      }
      const retryWaitMs = deadline - Date.now();
      if (retryWaitMs <= 0) {
        throw this.produceError(unknownTopicOrPartition, topic);
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(topicMetadataRetryIntervalMs, retryWaitMs)));
    }
  }

  protected selectPartition(
    message: KafkaProduceMessage,
    partitions: readonly KafkaMetadata['topics'][number]['partitions'][number][],
    topic: string,
  ): KafkaMetadata['topics'][number]['partitions'][number] {
    let partitionIndex: number;
    if (message.partition !== undefined) {
      if (!Number.isSafeInteger(message.partition) || message.partition < 0) {
        throw new KafkaProtocolError('Kafka record partition must be a non-negative safe integer');
      }
      partitionIndex = message.partition;
    } else {
      const key = typeof message.key === 'string'
        ? new TextEncoder().encode(message.key)
        : message.key;
      if (key !== undefined && key !== null) {
        partitionIndex = positiveMurmur2(key) % partitions.length;
      } else {
        const available = partitions.filter((candidate) =>
          candidate.errorCode === 0 && candidate.leaderId >= 0);
        if (available.length === 0) {
          throw new KafkaBrokerError(5, `Kafka topic ${topic} has no available partition leaders`, {
            topic,
          });
        }
        partitionIndex = available[this.nextPartition % available.length]?.partitionIndex ?? 0;
        this.nextPartition += 1;
      }
    }
    const partition = partitions.find((candidate) => candidate.partitionIndex === partitionIndex);
    if (!partition) {
      throw new KafkaProtocolError(`Kafka topic ${topic} has no partition ${partitionIndex}`);
    }
    if (partition.errorCode !== 0) {
      throw this.produceError(partition.errorCode, topic, partitionIndex);
    }
    return partition;
  }

  protected produceError(errorCode: number, topic: string, partition?: number): KafkaBrokerError {
    const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
    const destination = partition === undefined ? `topic ${topic}` : `${topic} partition ${partition}`;
    const options = partition === undefined ? { topic } : { topic, partition };
    return new KafkaBrokerError(errorCode, `Kafka broker returned ${errorName} for ${destination}`, {
      ...options,
    });
  }

  protected async requestToBrokerWithVersion(
    broker: KafkaMetadata['brokers'][number],
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    expectResponse = true,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<{ readonly response: KafkaResponse | undefined; readonly apiVersion: number }> {
    let brokerConnection: KafkaBrokerConnection;
    try {
      brokerConnection = await waitForAbort(this.connectionForBroker(
        broker,
        requestOptions.connectionScope,
        requestOptions.connectionTimeoutMs,
      ), requestOptions.signal);
    } catch (cause) {
      if (requestOptions.signal?.aborted) {
        throw requestOptions.signal.reason ?? cause;
      }
      if (cause instanceof KafkaTransportError) {
        throw new KafkaBrokerConnectionError(broker.nodeId, cause);
      }
      throw cause;
    }
    const apiVersion = negotiateApiVersion(
      brokerConnection.apiVersions,
      apiKey,
      supportedVersions,
    );
    const request = {
      apiKey,
      apiVersion,
      body: bodyForVersion(apiVersion),
      requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      ...(requestOptions.minimumTimeoutMs === undefined
        ? {}
        : { minimumTimeoutMs: requestOptions.minimumTimeoutMs }),
      ...(requestOptions.timeoutMs === undefined ? {} : { timeoutMs: requestOptions.timeoutMs }),
      ...(requestOptions.signal === undefined ? {} : { signal: requestOptions.signal }),
    };
    try {
      if (!expectResponse) {
        await brokerConnection.connection.send(request);
        return { response: undefined, apiVersion };
      }
      return { response: await brokerConnection.connection.request(request), apiVersion };
    } catch (cause) {
      if (!brokerConnection.connection.connected) {
        this.removeBrokerConnection(broker.nodeId, requestOptions.connectionScope);
      }
      throw cause;
    }
  }

  protected async requestToBroker(
    broker: KafkaMetadata['brokers'][number],
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    expectResponse = true,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse | undefined> {
    return (await this.requestToBrokerWithVersion(
      broker,
      apiKey,
      supportedVersions,
      () => body,
      expectResponse,
      requestOptions,
    )).response;
  }

  protected async connectionForBroker(
    broker: KafkaMetadata['brokers'][number],
    connectionScope?: object,
    connectionTimeoutMs = this.connectionTimeoutMs,
  ): Promise<KafkaBrokerConnection> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    let connections = this.nodeConnections;
    let pendingConnections = this.pendingNodeConnections;
    if (connectionScope !== undefined) {
      connections = this.scopedNodeConnections.get(connectionScope) ?? new Map<number, KafkaBrokerConnection>();
      this.scopedNodeConnections.set(connectionScope, connections);
      pendingConnections = this.pendingScopedNodeConnections.get(connectionScope) ??
        new Map<number, Promise<KafkaBrokerConnection>>();
      this.pendingScopedNodeConnections.set(connectionScope, pendingConnections);
    }
    const cached = connections.get(broker.nodeId);
    if (cached?.connection.connected) {
      return cached;
    }
    if (cached) {
      cached.connection.close();
      connections.delete(broker.nodeId);
    }
    const pending = pendingConnections.get(broker.nodeId);
    if (pending) {
      return pending;
    }
    const opening = (async () => {
      const connection = new KafkaConnection({
        host: broker.host,
        port: broker.port,
        clientId: this.clientId,
        connectionTimeoutMs: positiveInteger(connectionTimeoutMs, 'connectionTimeoutMs'),
        requestTimeoutMs: this.requestTimeoutMs,
        maxFrameBytes: this.maxFrameBytes,
        ...(this.onRequest ? { onRequest: this.onRequest } : {}),
        ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
      });
      this.openingNodeConnections.add(connection);
      try {
        await connection.connect();
        const apiVersions = await requestApiVersions(connection);
        if (this.state === 'closed') {
          throw new KafkaTransportError('Kafka client closed while opening a broker connection');
        }
        await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
        if (this.isClosed()) {
          throw new KafkaTransportError('Kafka client closed while authenticating a broker connection');
        }
        if (connectionScope !== undefined && this.scopedNodeConnections.get(connectionScope) !== connections) {
          throw new KafkaTransportError('Kafka consumer closed while opening a broker connection');
        }
        connections.set(broker.nodeId, { connection, apiVersions });
        return { connection, apiVersions };
      } catch (cause) {
        connection.close();
        throw cause;
      } finally {
        this.openingNodeConnections.delete(connection);
      }
    })();
    pendingConnections.set(broker.nodeId, opening);
    try {
      return await opening;
    } finally {
      if (pendingConnections.get(broker.nodeId) === opening) {
        pendingConnections.delete(broker.nodeId);
      }
      if (connectionScope !== undefined && pendingConnections.size === 0 &&
        this.pendingScopedNodeConnections.get(connectionScope) === pendingConnections) {
        this.pendingScopedNodeConnections.delete(connectionScope);
      }
    }
  }

  protected removeBrokerConnection(brokerId: number, connectionScope?: object): void {
    if (connectionScope === undefined) {
      this.nodeConnections.delete(brokerId);
    } else {
      this.scopedNodeConnections.get(connectionScope)?.delete(brokerId);
    }
  }

  protected async connectionForControllerBootstrap(): Promise<KafkaBrokerConnection> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    if (this.controllers.length === 0) {
      throw new KafkaProtocolError('Controller bootstrap addresses are required for controller APIs');
    }
    const cached = this.controllerBootstrapConnection;
    if (cached?.connection.connected) {
      return cached;
    }
    cached?.connection.close();
    this.controllerBootstrapConnection = undefined;
    if (this.controllerBootstrapTask) {
      return this.controllerBootstrapTask;
    }
    const opening = (async () => {
      const failures: Error[] = [];
      for (const controller of this.controllers) {
        const connection = new KafkaConnection({
          host: controller.host,
          port: controller.port,
          clientId: this.clientId,
          connectionTimeoutMs: this.connectionTimeoutMs,
          requestTimeoutMs: this.requestTimeoutMs,
          maxFrameBytes: this.maxFrameBytes,
          ...(this.onRequest ? { onRequest: this.onRequest } : {}),
          ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
        });
        this.openingNodeConnections.add(connection);
        try {
          await connection.connect();
          const apiVersions = await requestApiVersions(connection);
          negotiateApiVersion(apiVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
          await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
          if (this.isClosed()) {
            throw new KafkaTransportError('Kafka client closed while opening a controller connection');
          }
          const controllerConnection = { connection, apiVersions };
          this.controllerBootstrapConnection = controllerConnection;
          return controllerConnection;
        } catch (cause) {
          connection.close();
          if (this.isClosed()) {
            throw cause instanceof Error ? cause : new KafkaTransportError(String(cause));
          }
          failures.push(cause instanceof Error ? cause : new Error(String(cause)));
        } finally {
          this.openingNodeConnections.delete(connection);
        }
      }
      throw new AggregateError(failures, 'Unable to connect to any Kafka controller bootstrap address');
    })();
    this.controllerBootstrapTask = opening;
    try {
      return await opening;
    } finally {
      if (this.controllerBootstrapTask === opening) {
        this.controllerBootstrapTask = undefined;
      }
    }
  }

  protected cacheMatchingBrokerConnections(
    connection: KafkaConnection,
    apiVersions: readonly KafkaApiVersion[],
    metadata: KafkaMetadata,
    bootstrapAddress?: KafkaBrokerAddress,
  ): void {
    for (const broker of metadata.brokers) {
      const matchesBootstrap = bootstrapAddress && broker.port === bootstrapAddress.port &&
        broker.host.toLowerCase() === bootstrapAddress.host.toLowerCase();
      const matchesCurrent = this.nodeConnections.get(broker.nodeId)?.connection === connection;
      if (matchesBootstrap || matchesCurrent) {
        this.nodeConnections.set(broker.nodeId, { connection, apiVersions });
      }
    }
  }
}
