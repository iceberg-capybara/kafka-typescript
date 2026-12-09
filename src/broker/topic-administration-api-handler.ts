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
import { decodeBrokerRequest } from './protocol.js';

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

export async function dispatchTopicAdministrationApiRequest(
  context: KafkaTopicAdministrationApiHandlerContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  clientHost: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  switch (request.apiKey) {
    case createTopicsApiKey:
      if (request.apiVersion < 2 || request.apiVersion > 7) {
        throw new KafkaProtocolError(`CreateTopics API version ${request.apiVersion} is not supported`);
      }
      return context.createTopicsResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
        request.clientId,
        quotaContext,
      );
    case deleteTopicsApiKey:
      if (request.apiVersion < 1 || request.apiVersion > 6) {
        throw new KafkaProtocolError(`DeleteTopics API version ${request.apiVersion} is not supported`);
      }
      return context.deleteTopicsResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
        request.clientId,
        quotaContext,
      );
    case deleteRecordsApiKey:
      if (request.apiVersion < 0 || request.apiVersion > 2) {
        throw new KafkaProtocolError(`DeleteRecords API version ${request.apiVersion} is not supported`);
      }
      return context.deleteRecordsResponse(
        request.apiVersion,
        request.body,
        signal,
        saslSession.principal,
        clientHost,
      );
    case describeConfigsApiKey:
      if (request.apiVersion < describeConfigsMinVersion || request.apiVersion > describeConfigsMaxVersion) {
        throw new KafkaProtocolError(`DescribeConfigs API version ${request.apiVersion} is not supported`);
      }
      return context.describeConfigsResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
      );
    case listConfigResourcesApiKey:
      if (request.apiVersion < listConfigResourcesMinVersion ||
        request.apiVersion > listConfigResourcesMaxVersion) {
        throw new KafkaProtocolError(`ListConfigResources API version ${request.apiVersion} is not supported`);
      }
      return context.listConfigResourcesResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
      );
    case alterConfigsApiKey:
      if (request.apiVersion < alterConfigsMinVersion || request.apiVersion > alterConfigsMaxVersion) {
        throw new KafkaProtocolError(`AlterConfigs API version ${request.apiVersion} is not supported`);
      }
      return context.alterConfigsResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
      );
    case incrementalAlterConfigsApiKey:
      if (request.apiVersion < incrementalAlterConfigsMinVersion ||
        request.apiVersion > incrementalAlterConfigsMaxVersion) {
        throw new KafkaProtocolError(`IncrementalAlterConfigs API version ${request.apiVersion} is not supported`);
      }
      return context.incrementalAlterConfigsResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
      );
    case createPartitionsApiKey:
      if (request.apiVersion < 0 || request.apiVersion > 3) {
        throw new KafkaProtocolError(`CreatePartitions API version ${request.apiVersion} is not supported`);
      }
      return context.createPartitionsResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
        request.clientId,
        quotaContext,
      );
    case metadataApiKey:
      if (request.apiVersion < 0 || request.apiVersion > 13) {
        throw new KafkaProtocolError(`Metadata API version ${request.apiVersion} is not supported`);
      }
      return context.metadataResponse(
        request.apiVersion,
        request.body,
        saslSession.principal,
        clientHost,
        request.clientId,
        quotaContext,
      );
    case describeTopicPartitionsApiKey:
      if (request.apiVersion !== 0) {
        throw new KafkaProtocolError(`DescribeTopicPartitions API version ${request.apiVersion} is not supported`);
      }
      return context.describeTopicPartitionsResponse(request.body, saslSession.principal, clientHost);
    default:
      throw new KafkaProtocolError('Kafka topic administration API handler did not match the request');
  }
}
