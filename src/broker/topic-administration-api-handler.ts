import { KafkaProtocolError } from '../errors.js';
import {
  createPartitionsApiKey,
  createTopicsApiKey,
  deleteRecordsApiKey,
  deleteTopicsApiKey,
} from '../protocol/admin.js';
import {
  alterConfigsApiKey,
  alterConfigsMaxVersion,
  alterConfigsMinVersion,
  describeConfigsApiKey,
  describeConfigsMaxVersion,
  describeConfigsMinVersion,
  incrementalAlterConfigsApiKey,
  incrementalAlterConfigsMaxVersion,
  incrementalAlterConfigsMinVersion,
} from '../protocol/configs.js';
import {
  listConfigResourcesApiKey,
  listConfigResourcesMaxVersion,
  listConfigResourcesMinVersion,
} from '../protocol/config-resources.js';
import { metadataApiKey } from '../protocol/metadata.js';
import { describeTopicPartitionsApiKey } from '../protocol/topic-partitions.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import type { KafkaSaslSession } from './scram-authenticator.js';
import { type decodeBrokerRequest } from './protocol.js';

type MaybePromise<Value> = Value | Promise<Value>;

export interface KafkaTopicAdministrationApiHandlerContext {
  readonly createTopicsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ) => MaybePromise<Uint8Array>;
  readonly deleteTopicsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ) => MaybePromise<Uint8Array>;
  readonly deleteRecordsResponse: (
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
  ) => MaybePromise<Uint8Array | null>;
  readonly describeConfigsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => MaybePromise<Uint8Array>;
  readonly listConfigResourcesResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => MaybePromise<Uint8Array>;
  readonly alterConfigsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => MaybePromise<Uint8Array>;
  readonly incrementalAlterConfigsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => MaybePromise<Uint8Array>;
  readonly createPartitionsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ) => MaybePromise<Uint8Array>;
  readonly metadataResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ) => MaybePromise<Uint8Array>;
  readonly describeTopicPartitionsResponse: (
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ) => MaybePromise<Uint8Array>;
}

type TopicAdministrationRequest = ReturnType<typeof decodeBrokerRequest>;
type TopicAdministrationRequestHandler = (
  context: KafkaTopicAdministrationApiHandlerContext,
  request: TopicAdministrationRequest,
  signal: AbortSignal,
  clientHost: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
) => MaybePromise<Uint8Array | null>;

interface TopicAdministrationApiRoute {
  readonly name: string;
  readonly minimumVersion: number;
  readonly maximumVersion: number;
  readonly handle: TopicAdministrationRequestHandler;
}

const topicAdministrationApiRoutes: ReadonlyMap<number, TopicAdministrationApiRoute> = new Map([
  [createTopicsApiKey, {
    name: 'CreateTopics', minimumVersion: 2, maximumVersion: 7,
    handle: (context, request, _signal, clientHost, saslSession, quotaContext) => context.createTopicsResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost, request.clientId, quotaContext,
    ),
  }],
  [deleteTopicsApiKey, {
    name: 'DeleteTopics', minimumVersion: 1, maximumVersion: 6,
    handle: (context, request, _signal, clientHost, saslSession, _quotaContext) => context.deleteTopicsResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost, request.clientId,
      _quotaContext,
    ),
  }],
  [deleteRecordsApiKey, {
    name: 'DeleteRecords', minimumVersion: 0, maximumVersion: 2,
    handle: (context, request, signal, clientHost, saslSession) => context.deleteRecordsResponse(
      request.apiVersion, request.body, signal, saslSession.principal, clientHost,
    ),
  }],
  [describeConfigsApiKey, {
    name: 'DescribeConfigs', minimumVersion: describeConfigsMinVersion, maximumVersion: describeConfigsMaxVersion,
    handle: (context, request, _signal, clientHost, saslSession) => context.describeConfigsResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost,
    ),
  }],
  [listConfigResourcesApiKey, {
    name: 'ListConfigResources', minimumVersion: listConfigResourcesMinVersion,
    maximumVersion: listConfigResourcesMaxVersion,
    handle: (context, request, _signal, clientHost, saslSession) => context.listConfigResourcesResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost,
    ),
  }],
  [alterConfigsApiKey, {
    name: 'AlterConfigs', minimumVersion: alterConfigsMinVersion, maximumVersion: alterConfigsMaxVersion,
    handle: (context, request, _signal, clientHost, saslSession) => context.alterConfigsResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost,
    ),
  }],
  [incrementalAlterConfigsApiKey, {
    name: 'IncrementalAlterConfigs', minimumVersion: incrementalAlterConfigsMinVersion,
    maximumVersion: incrementalAlterConfigsMaxVersion,
    handle: (context, request, _signal, clientHost, saslSession) => context.incrementalAlterConfigsResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost,
    ),
  }],
  [createPartitionsApiKey, {
    name: 'CreatePartitions', minimumVersion: 0, maximumVersion: 3,
    handle: (context, request, _signal, clientHost, saslSession, quotaContext) => context.createPartitionsResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost, request.clientId, quotaContext,
    ),
  }],
  [metadataApiKey, {
    name: 'Metadata', minimumVersion: 0, maximumVersion: 13,
    handle: (context, request, _signal, clientHost, saslSession, quotaContext) => context.metadataResponse(
      request.apiVersion, request.body, saslSession.principal, clientHost, request.clientId, quotaContext,
    ),
  }],
  [describeTopicPartitionsApiKey, {
    name: 'DescribeTopicPartitions', minimumVersion: 0, maximumVersion: 0,
    handle: (context, request, _signal, clientHost, saslSession) => context.describeTopicPartitionsResponse(
      request.body, saslSession.principal, clientHost,
    ),
  }],
]);

export async function dispatchTopicAdministrationApiRequest(
  context: KafkaTopicAdministrationApiHandlerContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  clientHost: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  const route = topicAdministrationApiRoutes.get(request.apiKey);
  if (!route) {
    throw new KafkaProtocolError('Kafka topic administration API handler did not match the request');
  }
  if (request.apiVersion < route.minimumVersion || request.apiVersion > route.maximumVersion) {
    throw new KafkaProtocolError(`${route.name} API version ${request.apiVersion} is not supported`);
  }
  return route.handle(context, request, signal, clientHost, saslSession, quotaContext);
}
