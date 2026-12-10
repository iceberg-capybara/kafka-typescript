import { KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import {
  leaderNotAvailable,
  topicAuthorizationFailed,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import { decodeMetadataRequest, encodeMetadataResponse } from './protocol.js';
import type { KafkaRaftController } from '../raft/controller.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

interface KafkaMetadataApiHandlerContext {
  readonly autoCreateTopics: boolean;
  readonly clusterResourceName: string;
  readonly defaultPartitions: number;
  readonly internalTopicNames: ReadonlySet<string>;
  readonly zeroTopicId: string;
  readonly brokerMetadata: () => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
    readonly rack?: string | null;
  }[];
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly recordControllerMutation: (
    principal: string,
    clientId: string | null,
    partitionMutations: number,
  ) => { readonly throttleTimeMs: number };
  readonly requireController: () => KafkaRaftController;
  readonly requireLogManager: () => KafkaLogManager;
}

export async function metadataApiResponse(
  context: KafkaMetadataApiHandlerContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array> {
  const logManager = context.requireLogManager();
  const { topics: requestedTopics, allowAutoTopicCreation } = decodeMetadataRequest(apiVersion, body);
  const nameQueries = requestedTopics ??
    logManager.listTopics().map(({ name }) => ({ name, topicId: undefined }));
  const requestedTopicIds = apiVersion >= 10
    ? [...new Set(nameQueries
      .map(({ topicId }) => topicId)
      .filter((topicId): topicId is string => topicId !== undefined && topicId !== context.zeroTopicId))]
    : [];
  const idLookups = requestedTopicIds.length > 0;
  if (apiVersion < 12 && idLookups) {
    throw new KafkaProtocolError(`Metadata API version ${apiVersion} does not support topic ID lookups`);
  }
  if (requestedTopics !== null && nameQueries.some(({ name }) => name === null) && !idLookups) {
    throw new KafkaProtocolError(`Metadata API version ${apiVersion} requires a topic name for name lookups`);
  }
  const topicQueries = idLookups
    ? requestedTopicIds.map((topicId) => ({ topicId, name: logManager.getTopicName(topicId) ?? null }))
    : (() => {
      const seenNames = new Set<string>();
      return nameQueries.filter((topic): topic is { readonly name: string; readonly topicId?: string } => {
        if (topic.name === null || seenNames.has(topic.name)) {
          return false;
        }
        seenNames.add(topic.name);
        return true;
      });
    })();
  const topics = [];
  for (const query of topicQueries) {
    if (query.topicId !== undefined && query.name === null) {
      topics.push({
        name: null,
        topicId: query.topicId,
        errorCode: unknownTopicId,
        partitions: [],
      });
      continue;
    }
    const name = query.name;
    if (name === null) {
      continue;
    }
    if (!context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      name,
      kafkaAclOperations.describe,
    )) {
      if (requestedTopics !== null) {
        topics.push({
          name,
          ...(query.topicId === undefined ? {} : { topicId: query.topicId }),
          errorCode: topicAuthorizationFailed,
          partitions: [],
        });
      }
      continue;
    }
    let topicExists = logManager.getTopicId(name) !== undefined;
    const shouldAutoCreate = !idLookups && requestedTopics !== null && allowAutoTopicCreation &&
      context.autoCreateTopics && context.requireController().isLeader;
    const canCreateTopic = context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      context.clusterResourceName,
      kafkaAclOperations.create,
    ) || context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      name,
      kafkaAclOperations.create,
    );
    if (shouldAutoCreate && !topicExists && !canCreateTopic) {
      topics.push({
        name,
        ...(apiVersion >= 10 ? { topicId: context.zeroTopicId } : {}),
        errorCode: topicAuthorizationFailed,
        partitions: [],
      });
      continue;
    }
    if (shouldAutoCreate) {
      if (!topicExists) {
        const quotaResult = context.recordControllerMutation(principal, clientId, context.defaultPartitions);
        quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
      }
      try {
        await logManager.ensureTopic(name, context.defaultPartitions);
        topicExists = logManager.getTopicId(name) !== undefined;
      } catch (cause) {
        if (!(cause instanceof KafkaMetadataCommitTimeoutError)) {
          throw cause;
        }
      }
    }
    topics.push({
      name,
      ...(apiVersion >= 10 ? { topicId: logManager.getTopicId(name) ?? context.zeroTopicId } : {}),
      errorCode: topicExists ? 0 : unknownTopicOrPartition,
      isInternal: context.internalTopicNames.has(name),
      partitions: logManager.getTopicPartitionMetadata(name).map((partition) => ({
        ...partition,
        errorCode: partition.leaderId < 0 ? leaderNotAvailable : 0,
      })),
    });
  }
  return encodeMetadataResponse(
    apiVersion,
    context.brokerMetadata(),
    topics,
    context.requireController().leaderId,
    logManager.clusterId,
    -0x8000_0000,
    quotaContext.throttleTimeMs,
  );
}
