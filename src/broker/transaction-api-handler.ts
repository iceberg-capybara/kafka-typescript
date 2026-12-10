import { KafkaProtocolError } from '../errors.js';
import { invalidProducerEpoch, producerFenced } from '../protocol/error-codes.js';
import {
  decodeInitProducerIdRequest,
  encodeInitProducerIdResponse,
  initProducerIdApiKey,
  initProducerIdApiMaxVersion,
  initProducerIdApiMinVersion,
} from '../protocol/producer-id.js';
import {
  decodeDescribeTransactionsRequest,
  decodeListTransactionsRequest,
  describeTransactionsApiKey,
  describeTransactionsMaxVersion,
  describeTransactionsMinVersion,
  encodeDescribeTransactionsResponse,
  encodeListTransactionsResponse,
  listTransactionsApiKey,
  listTransactionsMaxVersion,
  listTransactionsMinVersion,
} from '../protocol/transaction-admin.js';
import {
  addOffsetsToTxnApiKey,
  addOffsetsToTxnApiMaxVersion,
  addPartitionsToTxnApiKey,
  addPartitionsToTxnApiMaxVersion,
  decodeAddOffsetsToTxnRequest,
  decodeAddPartitionsToTxnRequest,
  decodeEndTxnRequest,
  decodeTxnOffsetCommitRequest,
  decodeWriteTxnMarkersRequest,
  encodeAddOffsetsToTxnResponse,
  encodeAddPartitionsToTxnResponse,
  encodeEndTxnResponse,
  encodeTxnOffsetCommitResult,
  encodeWriteTxnMarkersResponse,
  endTxnApiKey,
  endTxnApiMaxVersion,
  txnOffsetCommitApiKey,
  txnOffsetCommitApiMaxVersion,
  writeTxnMarkersApiKey,
  writeTxnMarkersApiMaxVersion,
  type KafkaWriteTxnMarkersMarker,
  type KafkaWriteTxnMarkersResultTopic,
} from '../protocol/transaction.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { decodeBrokerRequest } from './protocol.js';
import type { KafkaProducerIdManager } from '../storage/producer-id-manager.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaSaslSession } from './scram-authenticator.js';

export interface KafkaTransactionApiContext {
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly clusterResourceName: string;
    readonly coordinatorNotAvailable: number;
    readonly groupAuthorizationFailed: number;
    readonly leaderNotAvailable: number;
    readonly requestTimedOut: number;
    readonly topicAuthorizationFailed: number;
    readonly transactionalIdAuthorizationFailed: number;
    readonly unknownTopicId: number;
    readonly unknownTopicOrPartition: number;
  };
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly isAuthorizedByResourceType: (
    principal: string,
    clientHost: string,
    resourceType: number,
    operation: number,
  ) => boolean;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireProducerIdManager: () => KafkaProducerIdManager;
  readonly requireTransactionManager: () => KafkaTransactionManager;
  readonly ensureTransactionPartition: (
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
  ) => Promise<number>;
  readonly appendTransactionMarkerPartitions: (
    logManager: KafkaLogManager,
    marker: KafkaWriteTxnMarkersMarker,
    signal: AbortSignal,
  ) => Promise<readonly KafkaWriteTxnMarkersResultTopic[]>;
}

export async function dispatchTransactionApiRequest(
  context: KafkaTransactionApiContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  listener: 'broker' | 'controller',
  clientHost: string,
  saslSession: KafkaSaslSession,
): Promise<Uint8Array | null> {
  switch (request.apiKey) {
    case describeTransactionsApiKey: {
      if (request.apiVersion < describeTransactionsMinVersion ||
        request.apiVersion > describeTransactionsMaxVersion) {
        throw new KafkaProtocolError(`DescribeTransactions API version ${request.apiVersion} is not supported`);
      }
      const describeRequest = decodeDescribeTransactionsRequest(request.body);
      const transactionManager = context.requireTransactionManager();
      const transactionStates = await Promise.all(describeRequest.transactionalIds.map(async (transactionalId) => {
        if (!context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.transactionalId,
          transactionalId,
          kafkaAclOperations.describe,
        )) {
          return {
            errorCode: context.errors.transactionalIdAuthorizationFailed,
            transactionalId,
            transactionState: '',
            transactionTimeoutMs: 0,
            transactionStartTimeMs: -1n,
            producerId: -1n,
            producerEpoch: -1,
            topics: [],
          };
        }
        const state = await transactionManager.describeTransactionAsync(transactionalId);
        return {
          ...state,
          topics: state.topics.filter((topic) => context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topic.name,
            kafkaAclOperations.describe,
          )),
        };
      }));
      return encodeDescribeTransactionsResponse({ throttleTimeMs: 0, transactionStates });
    }
    case listTransactionsApiKey: {
      if (request.apiVersion < listTransactionsMinVersion || request.apiVersion > listTransactionsMaxVersion) {
        throw new KafkaProtocolError(`ListTransactions API version ${request.apiVersion} is not supported`);
      }
      const listRequest = decodeListTransactionsRequest(request.apiVersion, request.body);
      const result = await context.requireTransactionManager().listTransactionsAsync(listRequest);
      if (result.errorCode !== 0) {
        return encodeListTransactionsResponse(result);
      }
      return encodeListTransactionsResponse({
        ...result,
        transactionStates: result.transactionStates.filter((state) => context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.transactionalId,
          state.transactionalId,
          kafkaAclOperations.describe,
        )),
      });
    }
    case initProducerIdApiKey: {
      if (request.apiVersion < initProducerIdApiMinVersion || request.apiVersion > initProducerIdApiMaxVersion) {
        throw new KafkaProtocolError(`InitProducerId API version ${request.apiVersion} is not supported`);
      }
      const initRequest = decodeInitProducerIdRequest(request.apiVersion, request.body);
      const encodeInitResponse = (response: {
        readonly errorCode: number;
        readonly producerId: bigint;
        readonly producerEpoch: number;
      }): Uint8Array => encodeInitProducerIdResponse(request.apiVersion, {
        throttleTimeMs: 0,
        ...response,
      });
      if (initRequest.transactionalId !== null) {
        if (!context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.transactionalId,
          initRequest.transactionalId,
          kafkaAclOperations.write,
        )) {
          return encodeInitResponse({
            errorCode: context.errors.transactionalIdAuthorizationFailed,
            producerId: -1n,
            producerEpoch: -1,
          });
        }
        if (initRequest.enable2Pc && !context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.transactionalId,
          initRequest.transactionalId,
          kafkaAclOperations.twoPhaseCommit,
        )) {
          return encodeInitResponse({
            errorCode: context.errors.transactionalIdAuthorizationFailed,
            producerId: -1n,
            producerEpoch: -1,
          });
        }
        let result: Awaited<ReturnType<KafkaTransactionManager['initProducerId']>>;
        try {
          result = await context.requireTransactionManager().initProducerId(
            initRequest.transactionalId,
            initRequest.transactionTimeoutMs,
            {
              enable2Pc: initRequest.enable2Pc ?? false,
              keepPreparedTxn: initRequest.keepPreparedTxn ?? false,
              ...(initRequest.producerId === -1n ? {} : {
                expectedProducerId: initRequest.producerId,
                expectedProducerEpoch: initRequest.producerEpoch,
              }),
            },
          );
        } catch {
          return encodeInitResponse({
            errorCode: context.errors.requestTimedOut,
            producerId: -1n,
            producerEpoch: -1,
          });
        }
        return encodeInitResponse({
          errorCode: request.apiVersion < 4 && result.errorCode === producerFenced
            ? invalidProducerEpoch
            : result.errorCode,
          producerId: result.producerId,
          producerEpoch: result.producerEpoch,
        });
      }
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.idempotentWrite,
      ) && !context.isAuthorizedByResourceType(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        kafkaAclOperations.write,
      )) {
        return encodeInitResponse({
          errorCode: context.errors.clusterAuthorizationFailed,
          producerId: -1n,
          producerEpoch: -1,
        });
      }
      let producerId: bigint;
      try {
        producerId = await context.requireProducerIdManager().allocate();
      } catch {
        return encodeInitResponse({
          errorCode: context.errors.requestTimedOut,
          producerId: -1n,
          producerEpoch: -1,
        });
      }
      return encodeInitResponse({
        errorCode: 0,
        producerId,
        producerEpoch: 0,
      });
    }
    case addPartitionsToTxnApiKey: {
      if (request.apiVersion < 0 || request.apiVersion > addPartitionsToTxnApiMaxVersion) {
        throw new KafkaProtocolError(`AddPartitionsToTxn API version ${request.apiVersion} is not supported`);
      }
      const addRequest = decodeAddPartitionsToTxnRequest(request.apiVersion, request.body);
      const encodeAddPartitionsResponse = (topics: Parameters<typeof encodeAddPartitionsToTxnResponse>[1]) =>
        encodeAddPartitionsToTxnResponse(request.apiVersion, topics);
      const logManager = context.requireLogManager();
      const transactionalIdAuthorized = context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        addRequest.transactionalId,
        kafkaAclOperations.write,
      );
      if (!transactionalIdAuthorized) {
        return encodeAddPartitionsResponse(addRequest.topics.map((topic) => ({
          name: topic.name,
          partitions: topic.partitions.map((partitionIndex) => ({
            partitionIndex,
            errorCode: context.errors.transactionalIdAuthorizationFailed,
          })),
        })));
      }
      const validPartitions: Array<{ topic: string; partition: number }> = [];
      const responses = addRequest.topics.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.map((partitionIndex) => {
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topic.name,
            kafkaAclOperations.write,
          )) {
            return { partitionIndex, errorCode: context.errors.topicAuthorizationFailed };
          }
          const metadata = logManager.getTopicPartitionMetadata(topic.name)[partitionIndex];
          if (!metadata || metadata.leaderId < 0) {
            return {
              partitionIndex,
              errorCode: !metadata ? context.errors.unknownTopicOrPartition :
                context.errors.leaderNotAvailable,
            };
          }
          validPartitions.push({ topic: topic.name, partition: partitionIndex });
          return { partitionIndex, errorCode: 0 };
        }),
      }));
      const transactionError = await context.requireTransactionManager().addPartitions(
        addRequest.transactionalId,
        addRequest.producerId,
        addRequest.producerEpoch,
        validPartitions,
      );
      if (transactionError !== 0) {
        const mappedTransactionError = request.apiVersion < 2 && transactionError === producerFenced
          ? invalidProducerEpoch
          : transactionError;
        for (const topic of responses) {
          for (const partition of topic.partitions) {
            if (partition.errorCode === 0) {
              (partition as { partitionIndex: number; errorCode: number }).errorCode = mappedTransactionError;
            }
          }
        }
      }
      return encodeAddPartitionsResponse(responses);
    }
    case addOffsetsToTxnApiKey: {
      if (request.apiVersion < 0 || request.apiVersion > addOffsetsToTxnApiMaxVersion) {
        throw new KafkaProtocolError(`AddOffsetsToTxn API version ${request.apiVersion} is not supported`);
      }
      const addRequest = decodeAddOffsetsToTxnRequest(request.apiVersion, request.body);
      const groupCoordinator = context.requireGroupCoordinator();
      const errorCode = !context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        addRequest.transactionalId,
        kafkaAclOperations.write,
      ) ? context.errors.transactionalIdAuthorizationFailed : !context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.group,
        addRequest.groupId,
        kafkaAclOperations.read,
      ) ? context.errors.groupAuthorizationFailed : undefined;
      if (errorCode !== undefined) {
        return encodeAddOffsetsToTxnResponse(request.apiVersion, errorCode);
      }
      const groupOffsetPartition = groupCoordinator.partitionForGroup(addRequest.groupId);
      const groupOffsetMetadata = context.requireLogManager()
        .getTopicPartitionMetadata('__consumer_offsets')[groupOffsetPartition];
      const resultErrorCode = groupOffsetMetadata && groupOffsetMetadata.leaderId >= 0
        ? await context.requireTransactionManager().addOffsetsToTransaction(
          addRequest.transactionalId,
          addRequest.producerId,
          addRequest.producerEpoch,
          groupOffsetPartition,
        )
        : context.errors.coordinatorNotAvailable;
      return encodeAddOffsetsToTxnResponse(
        request.apiVersion,
        request.apiVersion < 2 && resultErrorCode === producerFenced ? invalidProducerEpoch : resultErrorCode,
      );
    }
    case endTxnApiKey: {
      if (request.apiVersion < 0 || request.apiVersion > endTxnApiMaxVersion) {
        throw new KafkaProtocolError(`EndTxn API version ${request.apiVersion} is not supported`);
      }
      const endRequest = decodeEndTxnRequest(request.apiVersion, request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        endRequest.transactionalId,
        kafkaAclOperations.write,
      )) {
        return encodeEndTxnResponse(request.apiVersion, context.errors.transactionalIdAuthorizationFailed);
      }
      const result = await context.requireTransactionManager().endTransaction(
        endRequest.transactionalId,
        endRequest.producerId,
        endRequest.producerEpoch,
        endRequest.committed,
        request.apiVersion,
      );
      return encodeEndTxnResponse(request.apiVersion,
        request.apiVersion < 2 && result.errorCode === producerFenced ? invalidProducerEpoch : result.errorCode,
        0,
        result.producerId,
        result.producerEpoch);
    }
    case writeTxnMarkersApiKey: {
      if (listener !== 'broker') {
        throw new KafkaProtocolError('WriteTxnMarkers is only supported on the broker listener');
      }
      if (request.apiVersion < 1 || request.apiVersion > writeTxnMarkersApiMaxVersion) {
        throw new KafkaProtocolError(`WriteTxnMarkers API version ${request.apiVersion} is not supported`);
      }
      const markerRequest = decodeWriteTxnMarkersRequest(request.apiVersion, request.body);
      const authorized = context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.alter,
      ) || context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      );
      const markers = await Promise.all(markerRequest.markers.map(async (marker) => ({
        producerId: marker.producerId,
        topics: authorized
          ? await context.appendTransactionMarkerPartitions(context.requireLogManager(), marker, signal)
          : marker.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map((partitionIndex) => ({
              partitionIndex,
              errorCode: context.errors.clusterAuthorizationFailed,
            })),
          })),
      })));
      return encodeWriteTxnMarkersResponse(request.apiVersion, { markers });
    }
    case txnOffsetCommitApiKey: {
      if (request.apiVersion < 0 || request.apiVersion > txnOffsetCommitApiMaxVersion) {
        throw new KafkaProtocolError(`TxnOffsetCommit API version ${request.apiVersion} is not supported`);
      }
      const commitRequest = decodeTxnOffsetCommitRequest(request.apiVersion, request.body);
      const responseIdentity = (topic: typeof commitRequest.topics[number]) => {
        if (request.apiVersion >= 6 && 'topicId' in topic) {
          return { topicId: topic.topicId };
        }
        if (request.apiVersion < 6 && 'name' in topic) {
          return { name: topic.name };
        }
        throw new KafkaProtocolError('TxnOffsetCommit topic identity does not match its API version');
      };
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        commitRequest.transactionalId,
        kafkaAclOperations.write,
      )) {
        return encodeTxnOffsetCommitResult(request.apiVersion, commitRequest.topics.map((topic) => ({
          ...responseIdentity(topic),
          partitions: topic.partitions.map(({ partitionIndex }) => ({
            partitionIndex,
            errorCode: context.errors.transactionalIdAuthorizationFailed,
          })),
        })));
      }
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.group,
        commitRequest.groupId,
        kafkaAclOperations.read,
      )) {
        return encodeTxnOffsetCommitResult(request.apiVersion, commitRequest.topics.map((topic) => ({
          ...responseIdentity(topic),
          partitions: topic.partitions.map(({ partitionIndex }) => ({
            partitionIndex,
            errorCode: context.errors.groupAuthorizationFailed,
          })),
        })));
      }
      const logManager = context.requireLogManager();
      const resolvedTopics = commitRequest.topics.map((topic) => ({
        requestTopic: topic,
        topicId: 'topicId' in topic ? topic.topicId : logManager.getTopicId(topic.name),
        name: 'name' in topic ? topic.name : logManager.getTopicName(topic.topicId) ?? null,
      }));
      const topicAuthorization = new Map(resolvedTopics.flatMap(({ name }) => name === null
        ? []
        : [[name, context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          name,
          kafkaAclOperations.read,
        )] as const]));
      const authorizedTopics = resolvedTopics.flatMap(({ requestTopic, name }) =>
        name !== null && topicAuthorization.get(name)
          ? [{ name, partitions: requestTopic.partitions }]
          : []);
      let transactionalPartitionError = 0;
      if (request.apiVersion >= 5 && logManager.getFeatureLevel('transaction.version') >= 2 &&
        authorizedTopics.some((topic) => topic.partitions.length > 0)) {
        const groupOffsetPartition = context.requireGroupCoordinator().partitionForGroup(commitRequest.groupId);
        transactionalPartitionError = await context.ensureTransactionPartition(
          commitRequest.transactionalId,
          commitRequest.producerId,
          commitRequest.producerEpoch,
          '__consumer_offsets',
          groupOffsetPartition,
        );
      }
      const committedTopics = authorizedTopics.length === 0
        ? []
        : transactionalPartitionError !== 0
          ? authorizedTopics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex,
              errorCode: transactionalPartitionError })),
          }))
          : await context.requireGroupCoordinator().commitTransactionalOffsets(
          { ...commitRequest, apiVersion: request.apiVersion, topics: authorizedTopics },
          context.requireTransactionManager(),
        );
      const committedByTopic = new Map(committedTopics.map((topic) => [topic.name, topic]));
      const topics = resolvedTopics.map(({ requestTopic, topicId, name }) => {
        const identity = responseIdentity(requestTopic);
        if (name === null) {
          return {
            ...identity,
            partitions: requestTopic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: context.errors.unknownTopicId,
            })),
          };
        }
        if (!topicAuthorization.get(name)) {
          return {
            ...identity,
            partitions: requestTopic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: context.errors.topicAuthorizationFailed,
            })),
          };
        }
        if (topicId === undefined) {
          return {
            ...identity,
            partitions: requestTopic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: context.errors.unknownTopicOrPartition,
            })),
          };
        }
        const committed = committedByTopic.get(name);
        return committed ? {
          ...identity,
          partitions: committed.partitions,
        } : {
          ...identity,
          partitions: requestTopic.partitions.map(({ partitionIndex }) => ({
            partitionIndex,
            errorCode: context.errors.coordinatorNotAvailable,
          })),
        };
      });
      const versionedTopics = request.apiVersion < 2
        ? topics.map((topic) => ({
          ...topic,
          partitions: topic.partitions.map((partition) => ({
            ...partition,
            errorCode: partition.errorCode === producerFenced ? invalidProducerEpoch : partition.errorCode,
          })),
        }))
        : topics;
      return encodeTxnOffsetCommitResult(request.apiVersion, versionedTopics);
    }
    default:
      throw new KafkaProtocolError('Kafka transaction API handler did not match the request');
  }
}
