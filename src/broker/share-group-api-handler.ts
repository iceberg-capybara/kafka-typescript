import { KafkaProtocolError } from '../errors.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaShareStateManager } from './share-state-manager.js';
import type { KafkaShareFetchManager } from './share-fetch-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import {
  alterShareGroupOffsetsApiKey,
  alterShareGroupOffsetsMaxVersion,
  alterShareGroupOffsetsMinVersion,
  decodeDescribeShareGroupOffsetsRequest,
  deleteShareGroupOffsetsApiKey,
  deleteShareGroupOffsetsMaxVersion,
  deleteShareGroupOffsetsMinVersion,
  describeShareGroupOffsetsApiKey,
  describeShareGroupOffsetsMaxVersion,
  describeShareGroupOffsetsMinVersion,
  type KafkaDescribeShareGroupOffsetsRequestGroup,
} from '../protocol/share-offsets.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { KafkaSaslSession } from './scram-authenticator.js';
import {
  decodeShareAcknowledgeRequest,
  decodeShareFetchRequest,
  decodeShareGroupDescribeRequest,
  decodeShareGroupHeartbeatRequest,
  encodeShareAcknowledgeResponse,
  encodeShareFetchResponse,
  encodeShareGroupDescribeResponse,
  encodeShareGroupHeartbeatResponse,
  shareAcknowledgeApiKey,
  shareFetchApiKey,
  shareGroupDescribeApiKey,
  shareGroupHeartbeatApiKey,
} from '../protocol/share.js';
import {
  decodeShareStateDeleteRequest,
  decodeShareStateInitializeRequest,
  decodeShareStateReadRequest,
  decodeShareStateSummaryRequest,
  decodeShareStateWriteRequest,
  deleteShareGroupStateApiKey,
  encodeShareStateDeleteResponse,
  encodeShareStateInitializeResponse,
  encodeShareStateReadResponse,
  encodeShareStateSummaryResponse,
  encodeShareStateWriteResponse,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  readShareGroupStateSummaryMaxVersion,
  readShareGroupStateSummaryMinVersion,
  writeShareGroupStateApiKey,
} from '../protocol/share-state.js';
import type { decodeBrokerRequest } from './protocol.js';

export interface KafkaShareGroupApiContext {
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly clusterResourceName: string;
    readonly groupAuthorizationFailed: number;
    readonly topicAuthorizationFailed: number;
  };
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireShareFetchManager: () => KafkaShareFetchManager;
  readonly requireShareStateManager: () => KafkaShareStateManager;
  readonly fetchResponseDataBytesLimit: () => number;
  readonly fetchResponseReservationBytes: () => number;
  readonly alterShareGroupOffsetsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => Promise<Uint8Array>;
  readonly deleteShareGroupOffsetsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => Promise<Uint8Array>;
  readonly describeShareGroupOffsetsResponse: (
    apiVersion: number,
    groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[],
    principal: string,
    clientHost: string,
  ) => Promise<Uint8Array>;
}

export async function dispatchShareGroupApiRequest(
  context: KafkaShareGroupApiContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  clientHost: string,
  connectionId: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  switch (request.apiKey) {
    case initializeShareGroupStateApiKey: {
      if (request.apiVersion !== 0) {
        throw new KafkaProtocolError(
          'InitializeShareGroupState API version ' + request.apiVersion + ' is not supported',
        );
      }
      const stateRequest = decodeShareStateInitializeRequest(request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        return encodeShareStateInitializeResponse({
          results: stateRequest.topics.map((topic) => ({
            topicId: topic.topicId,
            partitions: topic.partitions.map((partition) => ({
              partition: partition.partition,
              errorCode: context.errors.clusterAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized for share state operations.',
            })),
          })),
        });
      }
      const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
        topicId: topic.topicId,
        partitions: await Promise.all(topic.partitions.map(async (partition) => ({
          partition: partition.partition,
          errorCode: await context.requireShareStateManager().initializeCoordinatorState({
            groupId: stateRequest.groupId,
            topicId: topic.topicId,
            partition: partition.partition,
          }, partition.stateEpoch, partition.startOffset),
          errorMessage: null,
        }))),
      })));
      return encodeShareStateInitializeResponse({ results });
    }
    case readShareGroupStateApiKey: {
      if (request.apiVersion !== 0) {
        throw new KafkaProtocolError(
          'ReadShareGroupState API version ' + request.apiVersion + ' is not supported',
        );
      }
      const stateRequest = decodeShareStateReadRequest(request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        return encodeShareStateReadResponse({
          results: stateRequest.topics.map((topic) => ({
            topicId: topic.topicId,
            partitions: topic.partitions.map((partition) => ({
              partition: partition.partition,
              errorCode: context.errors.clusterAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized for share state operations.',
              stateEpoch: -1,
              startOffset: -1n,
              stateBatches: [],
            })),
          })),
        });
      }
      const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
        topicId: topic.topicId,
        partitions: await Promise.all(topic.partitions.map(async (partition) => {
          const result = await context.requireShareStateManager().readCoordinatorState({
            groupId: stateRequest.groupId,
            topicId: topic.topicId,
            partition: partition.partition,
          }, partition.leaderEpoch);
          return {
            partition: partition.partition,
            errorCode: result.errorCode,
            errorMessage: null,
            stateEpoch: result.state?.stateEpoch ?? -1,
            startOffset: result.state?.startOffset ?? -1n,
            stateBatches: result.state?.stateBatches ?? [],
          };
        })),
      })));
      return encodeShareStateReadResponse({ results });
    }
    case writeShareGroupStateApiKey: {
      if (request.apiVersion < 0 || request.apiVersion > 1) {
        throw new KafkaProtocolError(
          'WriteShareGroupState API version ' + request.apiVersion + ' is not supported',
        );
      }
      const stateRequest = decodeShareStateWriteRequest(request.apiVersion, request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        return encodeShareStateWriteResponse({
          results: stateRequest.topics.map((topic) => ({
            topicId: topic.topicId,
            partitions: topic.partitions.map((partition) => ({
              partition: partition.partition,
              errorCode: context.errors.clusterAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized for share state operations.',
            })),
          })),
        });
      }
      const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
        topicId: topic.topicId,
        partitions: await Promise.all(topic.partitions.map(async (partition) => ({
          partition: partition.partition,
          errorCode: await context.requireShareStateManager().writeCoordinatorState({
            groupId: stateRequest.groupId,
            topicId: topic.topicId,
            partition: partition.partition,
          }, partition),
          errorMessage: null,
        }))),
      })));
      return encodeShareStateWriteResponse({ results });
    }
    case deleteShareGroupStateApiKey: {
      if (request.apiVersion !== 0) {
        throw new KafkaProtocolError(
          'DeleteShareGroupState API version ' + request.apiVersion + ' is not supported',
        );
      }
      const stateRequest = decodeShareStateDeleteRequest(request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        return encodeShareStateDeleteResponse({
          results: stateRequest.topics.map((topic) => ({
            topicId: topic.topicId,
            partitions: topic.partitions.map((partition) => ({
              partition: partition.partition,
              errorCode: context.errors.clusterAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized for share state operations.',
            })),
          })),
        });
      }
      const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
        topicId: topic.topicId,
        partitions: await Promise.all(topic.partitions.map(async (partition) => ({
          partition: partition.partition,
          errorCode: await context.requireShareStateManager().deleteCoordinatorState({
            groupId: stateRequest.groupId,
            topicId: topic.topicId,
            partition: partition.partition,
          }),
          errorMessage: null,
        }))),
      })));
      return encodeShareStateDeleteResponse({ results });
    }
    case readShareGroupStateSummaryApiKey: {
      if (request.apiVersion < readShareGroupStateSummaryMinVersion ||
        request.apiVersion > readShareGroupStateSummaryMaxVersion) {
        throw new KafkaProtocolError(
          'ReadShareGroupStateSummary API version ' + request.apiVersion + ' is not supported',
        );
      }
      const stateRequest = decodeShareStateSummaryRequest(request.apiVersion, request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        return encodeShareStateSummaryResponse(request.apiVersion, {
          results: stateRequest.topics.map((topic) => ({
            topicId: topic.topicId,
            partitions: topic.partitions.map((partition) => ({
              partition: partition.partition,
              errorCode: context.errors.clusterAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized for share state operations.',
              stateEpoch: -1,
              leaderEpoch: -1,
              startOffset: -1n,
              deliveryCompleteCount: -1,
            })),
          })),
        });
      }
      const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
        topicId: topic.topicId,
        partitions: await Promise.all(topic.partitions.map(async (partition) => {
          const result = await context.requireShareStateManager().readCoordinatorState({
            groupId: stateRequest.groupId,
            topicId: topic.topicId,
            partition: partition.partition,
          }, partition.leaderEpoch);
          return {
            partition: partition.partition,
            errorCode: result.errorCode,
            errorMessage: null,
            stateEpoch: result.state?.stateEpoch ?? -1,
            leaderEpoch: result.state?.leaderEpoch ?? -1,
            startOffset: result.state?.startOffset ?? -1n,
            deliveryCompleteCount: result.state?.deliveryCompleteCount ?? -1,
          };
        })),
      })));
      return encodeShareStateSummaryResponse(request.apiVersion, { results });
    }
    case shareGroupHeartbeatApiKey: {
      if (request.apiVersion !== 1) {
        throw new KafkaProtocolError(`ShareGroupHeartbeat API version ${request.apiVersion} is not supported`);
      }
      const groupRequest = decodeShareGroupHeartbeatRequest(request.apiVersion, request.body);
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.group,
        groupRequest.groupId,
        kafkaAclOperations.read,
      )) {
        return encodeShareGroupHeartbeatResponse(request.apiVersion, {
          throttleTimeMs: 0,
          errorCode: context.errors.groupAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to access this share group.',
          memberId: null,
          memberEpoch: -1,
          heartbeatIntervalMs: 0,
          assignment: null,
        });
      }
      if ((groupRequest.subscribedTopicNames ?? []).some((topicName) => !context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topicName,
        kafkaAclOperations.describe,
      ))) {
        return encodeShareGroupHeartbeatResponse(request.apiVersion, {
          throttleTimeMs: 0,
          errorCode: context.errors.topicAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to describe one or more subscribed topics.',
          memberId: null,
          memberEpoch: -1,
          heartbeatIntervalMs: 0,
          assignment: null,
        });
      }
      const response = await context.requireGroupCoordinator().shareGroupHeartbeat(
        request.apiVersion,
        groupRequest,
        request.clientId ?? '',
        clientHost,
      );
      return encodeShareGroupHeartbeatResponse(request.apiVersion, response);
    }
    case describeShareGroupOffsetsApiKey: {
      if (request.apiVersion < describeShareGroupOffsetsMinVersion ||
        request.apiVersion > describeShareGroupOffsetsMaxVersion) {
        throw new KafkaProtocolError(
          'DescribeShareGroupOffsets API version ' + request.apiVersion + ' is not supported',
        );
      }
      const offsetsRequest = decodeDescribeShareGroupOffsetsRequest(request.apiVersion, request.body);
      return context.describeShareGroupOffsetsResponse(
        request.apiVersion,
        offsetsRequest.groups,
        saslSession.principal,
        clientHost,
      );
    }
    case alterShareGroupOffsetsApiKey: {
      if (request.apiVersion < alterShareGroupOffsetsMinVersion ||
        request.apiVersion > alterShareGroupOffsetsMaxVersion) {
        throw new KafkaProtocolError(
          'AlterShareGroupOffsets API version ' + request.apiVersion + ' is not supported',
        );
      }
      return context.alterShareGroupOffsetsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
    }
    case deleteShareGroupOffsetsApiKey: {
      if (request.apiVersion < deleteShareGroupOffsetsMinVersion ||
        request.apiVersion > deleteShareGroupOffsetsMaxVersion) {
        throw new KafkaProtocolError(
          'DeleteShareGroupOffsets API version ' + request.apiVersion + ' is not supported',
        );
      }
      return context.deleteShareGroupOffsetsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
    }
    case shareGroupDescribeApiKey: {
      if (request.apiVersion !== 1) {
        throw new KafkaProtocolError(`ShareGroupDescribe API version ${request.apiVersion} is not supported`);
      }
      const groupRequest = decodeShareGroupDescribeRequest(request.apiVersion, request.body);
      const response = context.requireGroupCoordinator().describeShareGroups(
        groupRequest.groupIds,
        groupRequest.includeAuthorizedOperations,
      );
      const groups = response.groups.map((group) => {
        const groupAuthorized = context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.group,
          group.groupId,
          kafkaAclOperations.describe,
        );
        const topicAuthorized = group.errorCode !== 0 || group.members.every((member) =>
          member.assignment.topicPartitions.every((topic) => context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topic.topicName,
            kafkaAclOperations.describe,
          )));
        if (groupAuthorized && topicAuthorized) {
          return group;
        }
        return {
          ...group,
          errorCode: groupAuthorized ? context.errors.topicAuthorizationFailed : context.errors.groupAuthorizationFailed,
          errorMessage: groupAuthorized
            ? 'The authenticated principal is not authorized to describe one or more topics in this share group.'
            : 'The authenticated principal is not authorized to describe this share group.',
          groupState: '',
          groupEpoch: 0,
          assignmentEpoch: 0,
          assignorName: '',
          members: [],
          authorizedOperations: -0x8000_0000,
        };
      });
      return encodeShareGroupDescribeResponse(request.apiVersion, { ...response, groups });
    }
    case shareFetchApiKey: {
      if (request.apiVersion < 1 || request.apiVersion > 2) {
        throw new KafkaProtocolError('ShareFetch API version ' + request.apiVersion + ' is not supported');
      }
      const shareRequest = decodeShareFetchRequest(request.apiVersion, request.body);
      if (shareRequest.groupId !== null && !context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.group,
        shareRequest.groupId,
        kafkaAclOperations.read,
      )) {
        return encodeShareFetchResponse(request.apiVersion, {
          throttleTimeMs: 0,
          errorCode: context.errors.groupAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to access this share group.',
          acquisitionLockTimeoutMs: 0,
          responses: [],
          nodeEndpoints: [],
        });
      }
      const logManager = context.requireLogManager();
      const responseDataBytesLimit = context.fetchResponseDataBytesLimit();
      const responseReservationBytes = context.fetchResponseReservationBytes();
      const response = await context.requireShareFetchManager().fetch(
        request.apiVersion,
        { ...shareRequest, maxBytes: Math.min(shareRequest.maxBytes, responseDataBytesLimit) },
        connectionId,
        signal,
        (topicId) => {
          const name = logManager.getTopicName(topicId);
          return name === undefined || context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            name,
            kafkaAclOperations.read,
          );
        },
        {
          maxFirstBatchBytes: responseDataBytesLimit,
          reserve: async () => quotaContext.reserveResponseBytes?.(responseReservationBytes),
          release: () => quotaContext.releaseResponseBytes?.(responseReservationBytes),
        },
      );
      return response === null ? null : encodeShareFetchResponse(request.apiVersion, response);
    }
    case shareAcknowledgeApiKey: {
      if (request.apiVersion < 1 || request.apiVersion > 2) {
        throw new KafkaProtocolError(
          'ShareAcknowledge API version ' + request.apiVersion + ' is not supported',
        );
      }
      const shareRequest = decodeShareAcknowledgeRequest(request.apiVersion, request.body);
      if (shareRequest.groupId !== null && !context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.group,
        shareRequest.groupId,
        kafkaAclOperations.read,
      )) {
        return encodeShareAcknowledgeResponse(request.apiVersion, {
          throttleTimeMs: 0,
          errorCode: context.errors.groupAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to access this share group.',
          acquisitionLockTimeoutMs: 0,
          responses: [],
          nodeEndpoints: [],
        });
      }
      const logManager = context.requireLogManager();
      const response = await context.requireShareFetchManager().acknowledge(
        request.apiVersion,
        shareRequest,
        (topicId) => {
          const name = logManager.getTopicName(topicId);
          return name === undefined || context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            name,
            kafkaAclOperations.read,
          );
        },
      );
      return encodeShareAcknowledgeResponse(request.apiVersion, response);
    }
    default:
      throw new KafkaProtocolError('Kafka share group API handler did not match the request');
  }
}
