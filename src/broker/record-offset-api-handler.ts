import { KafkaProtocolError } from '../errors.js';
import {
  fencedLeaderEpoch,
  kafkaStorageError,
  notLeaderOrFollower,
  topicAuthorizationFailed,
  unknownLeaderEpoch,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { type KafkaRequestQuotaContext } from './connection-manager.js';
import { produceApiKey } from '../protocol/produce.js';
import { listOffsetsApiKey } from '../protocol/list-offsets.js';
import {
  decodeOffsetForLeaderEpochRequest,
  encodeOffsetForLeaderEpochResponse,
  offsetForLeaderEpochApiKey,
  offsetForLeaderEpochApiMaxVersion,
  offsetForLeaderEpochApiMinVersion,
  type KafkaOffsetForLeaderEpochResponseTopic,
} from '../protocol/leader-epoch.js';
import { type KafkaSaslSession } from './scram-authenticator.js';
import { offsetCommitApiKey, offsetFetchApiKey } from '../protocol/consumer.js';
import { decodeRaftFetchRequestV12, encodeRaftFetchResponseV12 } from '../raft/fetch-protocol.js';
import { encodeFetchSnapshotResponse, fetchSnapshotApiKey } from '../raft/fetch-snapshot-protocol.js';
import { fetchApiKey } from '../protocol/fetch.js';
import { decodeBrokerRequest, decodeOffsetFetchRequest, decodeOffsetCommitRequest, encodeOffsetCommitResponse, encodeOffsetFetchResponse } from './protocol.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaRaftController } from '../raft/controller.js';

export interface KafkaRecordOffsetApiHandlerContext {
  readonly clusterResourceName: string;
  readonly defaultEncodedResponseBytes: number;
  readonly maxResponseBytes: number;
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly coordinatorNotAvailable: number;
    readonly groupAuthorizationFailed: number;
    readonly topicAuthorizationFailed: number;
    readonly unknownTopicId: number;
  };
  readonly fetchResponse: (body: Uint8Array, signal: AbortSignal, apiVersion: number, principal: string, clientHost: string, clientId: string | null, quotaContext: KafkaRequestQuotaContext) => Promise<Uint8Array | null>;
  readonly fetchResponseReservationBytes: () => number;
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly listOffsetsResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Promise<Uint8Array>;
  readonly offsetForLeaderEpochResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Uint8Array;
  readonly produceResponse: (apiVersion: number, body: Uint8Array, signal: AbortSignal, principal: string, clientHost: string, clientId: string | null, quotaContext: KafkaRequestQuotaContext) => Promise<Uint8Array | null>;
  readonly requireController: () => KafkaRaftController;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requireLogManager: () => KafkaLogManager;
}

interface KafkaOffsetForLeaderEpochApiContext {
  readonly nodeId: number;
  readonly clusterResourceName: string;
  readonly isAuthorized: KafkaRecordOffsetApiHandlerContext['isAuthorized'];
  readonly requireLogManager: KafkaRecordOffsetApiHandlerContext['requireLogManager'];
}

export async function dispatchRecordAndOffsetApiRequest(
  context: KafkaRecordOffsetApiHandlerContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  listener: 'broker' | 'controller',
  clientHost: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {

  switch (request.apiKey) {
    case produceApiKey:
      if (request.apiVersion < 3 || request.apiVersion > 13) {
        throw new KafkaProtocolError(`Produce API version ${request.apiVersion} is not supported`);
      }
      return context.produceResponse(
        request.apiVersion,
        request.body,
        signal,
        saslSession.principal,
        clientHost,
        request.clientId,
        quotaContext,
      );
    case fetchApiKey:
      if (listener === 'controller') {
        if (request.apiVersion !== 12) {
          throw new KafkaProtocolError(`Controller Fetch API version ${request.apiVersion} is not supported`);
        }
        if (!context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.cluster,
          context.clusterResourceName,
          kafkaAclOperations.clusterAction,
        )) {
          return encodeRaftFetchResponseV12({ errorCode: context.errors.clusterAuthorizationFailed, sessionId: 0, topics: [] });
        }
        const logManager = context.requireLogManager();
        return context.requireController().handleFetchRequestV12(
          decodeRaftFetchRequestV12(request.body),
          logManager,
          signal,
          {
            maxResponseBytes: context.maxResponseBytes,
            reserveBytes: async (bytes) => quotaContext.reserveResponseBytes?.(bytes),
            releaseBytes: (bytes) => quotaContext.releaseResponseBytes?.(bytes),
          },
        );
      }
      if (request.apiVersion < 4 || request.apiVersion > 18) {
        throw new KafkaProtocolError(`Fetch API version ${request.apiVersion} is not supported`);
      }
      return context.fetchResponse(
        request.body,
        signal,
        request.apiVersion,
        saslSession.principal,
        clientHost,
        request.clientId,
        quotaContext,
      );
    case fetchSnapshotApiKey:
      if (listener !== 'controller') {
        throw new KafkaProtocolError('FetchSnapshot is only supported on the controller listener');
      }
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        return encodeFetchSnapshotResponse(request.apiVersion, {
          throttleTimeMs: 0,
          errorCode: context.errors.clusterAuthorizationFailed,
          topics: [],
        });
      }
      await quotaContext.reserveResponseBytes?.(context.fetchResponseReservationBytes());
      return context.requireController().handleFetchSnapshotRequest(
        request.apiVersion,
        request.body,
        context.requireLogManager(),
        Math.min(context.maxResponseBytes, context.defaultEncodedResponseBytes),
      );
    case listOffsetsApiKey:
      if (request.apiVersion < 1 || request.apiVersion > 11) {
        throw new KafkaProtocolError(`ListOffsets API version ${request.apiVersion} is not supported`);
      }
      return context.listOffsetsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
    case offsetForLeaderEpochApiKey:
      if (request.apiVersion < offsetForLeaderEpochApiMinVersion ||
        request.apiVersion > offsetForLeaderEpochApiMaxVersion) {
        throw new KafkaProtocolError(`OffsetForLeaderEpoch API version ${request.apiVersion} is not supported`);
      }
      return context.offsetForLeaderEpochResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
    case offsetCommitApiKey: {
      if (request.apiVersion < 2 || request.apiVersion > 10) {
        throw new KafkaProtocolError(`OffsetCommit API version ${request.apiVersion} is not supported`);
      }
      const groupRequest = decodeOffsetCommitRequest(request.apiVersion, request.body);
      const logManager = context.requireLogManager();
      const routes = groupRequest.topics.map((topic) => {
        const topicId = topic.topicId;
        const name = request.apiVersion >= 10
          ? (topicId === undefined ? undefined : logManager.getTopicName(topicId))
          : topic.name ?? undefined;
        return { topic, topicId, name };
      });
      const groupAuthorized = context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.group,
        groupRequest.groupId,
        kafkaAclOperations.read,
      );
      if (!groupAuthorized) {
        return encodeOffsetCommitResponse(request.apiVersion, routes.map(({ topic, topicId, name }) => ({
          name: name ?? null,
          ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
          partitions: topic.partitions.map(({ partitionIndex }) => ({
            partitionIndex,
            errorCode: context.errors.groupAuthorizationFailed,
          })),
        })));
      }
      const coordinatorTopics = routes.flatMap(({ topic, name }) => name === undefined ? [] : [{
        name,
        ...(request.apiVersion >= 10 && topic.topicId !== undefined ? { topicId: topic.topicId } : {}),
        partitions: topic.partitions.filter(() => context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          name,
          kafkaAclOperations.read,
        )).map((partition) => ({
          ...partition,
          committedMetadata: partition.committedMetadata ?? null,
        })),
      }]);
      const committedTopics = await context.requireGroupCoordinator().commitOffsets({
        groupId: groupRequest.groupId,
        generationId: groupRequest.generationId,
        memberId: groupRequest.memberId,
        apiVersion: request.apiVersion,
        ...(groupRequest.groupInstanceId === undefined ? {} : { groupInstanceId: groupRequest.groupInstanceId }),
        ...(groupRequest.retentionTimeMs === undefined ? {} : { retentionTimeMs: groupRequest.retentionTimeMs }),
        topics: coordinatorTopics,
      });
      let coordinatorIndex = 0;
      const responseTopics = routes.map(({ topic, topicId, name }) => {
        if (name === undefined) {
          return {
            ...(topicId === undefined ? {} : { topicId }),
            name: null,
            partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: context.errors.unknownTopicId })),
          };
        }
        const committed = committedTopics[coordinatorIndex];
        coordinatorIndex += 1;
        return {
          name,
          ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
          partitions: topic.partitions.map(({ partitionIndex }) => {
            if (!context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              name,
              kafkaAclOperations.read,
            )) {
              return { partitionIndex, errorCode: context.errors.topicAuthorizationFailed };
            }
            return committed?.partitions.find((partition) => partition.partitionIndex === partitionIndex) ??
              { partitionIndex, errorCode: context.errors.coordinatorNotAvailable };
          }),
        };
      });
      return encodeOffsetCommitResponse(request.apiVersion, responseTopics);
    }
    case offsetFetchApiKey: {
      if (request.apiVersion < 1 || request.apiVersion > 10) {
        throw new KafkaProtocolError(`OffsetFetch API version ${request.apiVersion} is not supported`);
      }
      const groupRequest = decodeOffsetFetchRequest(request.apiVersion, request.body);
      const logManager = context.requireLogManager();
      const requests = request.apiVersion >= 8
        ? groupRequest.groups ?? []
        : groupRequest.groupId === undefined
          ? []
          : [{ groupId: groupRequest.groupId, topics: groupRequest.topics ?? null }];
      const responseGroups = [];
      for (const group of requests) {
        if (!context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.group,
          group.groupId,
          kafkaAclOperations.describe,
        )) {
          responseGroups.push({
            groupId: group.groupId,
            errorCode: context.errors.groupAuthorizationFailed,
            topics: [],
          });
          continue;
        }
        const topicRoutes = group.topics?.map((topic) => {
          const topicId = topic.topicId;
          const name = request.apiVersion >= 10
            ? (topicId === undefined ? undefined : logManager.getTopicName(topicId))
            : topic.name ?? undefined;
          return { topic, topicId, name };
        }) ?? null;
        const coordinatorTopics = topicRoutes === null
          ? null
          : topicRoutes.flatMap(({ topic, topicId, name }) => name === undefined ? [] : [{
            name,
            ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
            partitions: topic.partitions.filter(() => context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              name,
              kafkaAclOperations.describe,
            )),
          }]);
        const result = await context.requireGroupCoordinator().fetchOffsetsResult(group.groupId, coordinatorTopics, {
          apiVersion: request.apiVersion,
          requireStable: groupRequest.requireStable ?? false,
          ...(group.memberId === undefined ? {} : { memberId: group.memberId }),
          ...(group.memberEpoch === undefined ? {} : { memberEpoch: group.memberEpoch }),
        });
        let coordinatorIndex = 0;
        const responseTopics = topicRoutes === null
          ? result.topics.flatMap((topic) => {
            if (!context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              topic.name,
              kafkaAclOperations.describe,
            )) {
              return [];
            }
            const topicId = request.apiVersion >= 10 ? logManager.getTopicId(topic.name) : undefined;
            if (request.apiVersion >= 10 && topicId === undefined) {
              return [];
            }
            return [{ ...topic, ...(topicId === undefined ? {} : { topicId }) }];
          })
          : topicRoutes.map(({ topic, topicId, name }) => {
            if (name === undefined) {
              return {
                ...(topicId === undefined ? {} : { topicId }),
                name: null,
                partitions: topic.partitions.map((partitionIndex) => ({
                  partitionIndex,
                  committedOffset: -1n,
                  committedLeaderEpoch: -1,
                  metadata: '',
                  errorCode: context.errors.unknownTopicId,
                })),
              };
            }
            const fetched = result.topics[coordinatorIndex];
            coordinatorIndex += 1;
            return {
              name,
              ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
              partitions: topic.partitions.map((partitionIndex) => {
                if (!context.isAuthorized(
                  saslSession.principal,
                  clientHost,
                  kafkaAclResourceTypes.topic,
                  name,
                  kafkaAclOperations.describe,
                )) {
                  return {
                    partitionIndex,
                    committedOffset: -1n,
                    committedLeaderEpoch: -1,
                    metadata: null,
                    errorCode: context.errors.topicAuthorizationFailed,
                  };
                }
                return fetched?.partitions.find((partition) => partition.partitionIndex === partitionIndex) ?? {
                  partitionIndex,
                  committedOffset: -1n,
                  committedLeaderEpoch: -1,
                  metadata: null,
                  errorCode: result.errorCode || context.errors.coordinatorNotAvailable,
                };
              }),
            };
          });
        responseGroups.push({
          groupId: group.groupId,
          errorCode: result.errorCode,
          topics: request.apiVersion >= 2 && result.errorCode !== 0 ? [] : responseTopics,
        });
      }
      if (request.apiVersion < 8) {
        const group = responseGroups[0];
        return encodeOffsetFetchResponse(request.apiVersion, group?.topics ?? [], group?.errorCode ?? 0);
      }
      return encodeOffsetFetchResponse(request.apiVersion, [], 0, 0, responseGroups);
    }
    default:
      throw new KafkaProtocolError('Kafka record and offset API handler did not match the request');
  }
}

export function offsetForLeaderEpochApiResponse(
  context: KafkaOffsetForLeaderEpochApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Uint8Array {
  const logManager = context.requireLogManager();
  const request = decodeOffsetForLeaderEpochRequest(apiVersion, body);
  const clusterAuthorized = context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.clusterAction,
  );
  const topicAuthorization = new Map<string, boolean>();
  if (!clusterAuthorized) {
    for (const topic of request.topics) {
      if (!topicAuthorization.has(topic.name)) {
        topicAuthorization.set(topic.name, context.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          topic.name,
          kafkaAclOperations.describe,
        ));
      }
    }
  }
  const responseTopic = (topicName: string, partitions: KafkaOffsetForLeaderEpochResponseTopic['partitions']):
    KafkaOffsetForLeaderEpochResponseTopic => ({ name: topicName, partitions });
  const topics: KafkaOffsetForLeaderEpochResponseTopic[] = request.topics.map((topic) => {
    const topicLogs = logManager.getTopic(topic.name);
    const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
    const partitions = topic.partitions.map((partition) => {
      const emptyResponse = (errorCode: number) => ({
        partitionIndex: partition.partitionIndex,
        errorCode,
        leaderEpoch: -1,
        endOffset: -1n,
      });
      if (!clusterAuthorized && !topicAuthorization.get(topic.name)) {
        return emptyResponse(topicAuthorizationFailed);
      }
      const metadata = topicMetadata[partition.partitionIndex];
      if (!metadata) {
        return emptyResponse(unknownTopicOrPartition);
      }
      if (!metadata.replicas.includes(context.nodeId)) {
        return emptyResponse(notLeaderOrFollower);
      }
      const log = topicLogs?.[partition.partitionIndex];
      if (!log) {
        return emptyResponse(kafkaStorageError);
      }
      const requestedCurrentLeaderEpoch = partition.currentLeaderEpoch ?? -1;
      if (requestedCurrentLeaderEpoch >= 0 && requestedCurrentLeaderEpoch < metadata.leaderEpoch) {
        return emptyResponse(fencedLeaderEpoch);
      }
      if (requestedCurrentLeaderEpoch > metadata.leaderEpoch) {
        return emptyResponse(unknownLeaderEpoch);
      }
      if (metadata.leaderId !== context.nodeId) {
        return emptyResponse(notLeaderOrFollower);
      }
      const epochEndOffset = log.endOffsetForLeaderEpoch(partition.leaderEpoch, metadata.leaderEpoch);
      return {
        partitionIndex: partition.partitionIndex,
        errorCode: 0,
        leaderEpoch: epochEndOffset?.epoch ?? -1,
        endOffset: epochEndOffset?.endOffset ?? -1n,
      };
    });
    return responseTopic(topic.name, partitions);
  });
  return encodeOffsetForLeaderEpochResponse(apiVersion, { throttleTimeMs: 0, topics });
}
