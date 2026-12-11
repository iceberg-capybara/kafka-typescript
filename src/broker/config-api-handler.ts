import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import {
  decodeAlterConfigsRequest,
  decodeDescribeConfigsRequest,
  decodeIncrementalAlterConfigsRequest,
  encodeAlterConfigsResponse,
  encodeDescribeConfigsResponse,
  encodeIncrementalAlterConfigsResponse,
} from '../protocol/configs.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { validateKafkaClientMetricsSubscription } from './client-telemetry-manager.js';

interface KafkaDescribeConfigsBrokerOptions {
  readonly nodeId?: number;
  readonly autoCreateTopics?: boolean;
  readonly defaultPartitions?: number;
  readonly defaultReplicationFactor?: number;
  readonly minInSyncReplicas?: number;
  readonly replicaLagTimeMaxMs?: number;
  readonly maxRequestBytes?: number;
  readonly maxBatchBytes?: number;
  readonly producerIdExpirationMs?: number;
  readonly logSegmentBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logRetentionMs?: bigint;
  readonly logRetentionBytes?: bigint;
  readonly logRetentionCheckIntervalMs?: number;
  readonly logAppendSyncIntervalMs?: number;
}

export interface KafkaDescribeConfigsApiContext {
  readonly clusterResourceName: string;
  readonly errors: {
    readonly invalidRequest: number;
    readonly resourceNotFound: number;
    readonly clusterAuthorizationFailed: number;
    readonly brokerNotAvailable: number;
    readonly invalidTopic: number;
    readonly unknownTopicOrPartition: number;
    readonly topicAuthorizationFailed: number;
  };
  readonly logManager: KafkaLogManager;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly isValidTopicName: (name: string) => boolean;
  readonly broker: {
    readonly nodeId: number;
    readonly logDirectories: readonly string[];
    readonly autoCreateTopics: boolean;
    readonly defaultPartitions: number;
    readonly defaultReplicationFactor: number;
    readonly minInSyncReplicas: number;
    readonly replicaLagTimeMaxMs: number;
    readonly maxRequestBytes: number;
    readonly maxBatchBytes: number;
    readonly producerIdExpirationMs: number;
    readonly logSegmentBytes: number;
    readonly logSegmentMs: bigint;
    readonly logRetentionMs: bigint;
    readonly logRetentionBytes: bigint;
    readonly logRetentionCheckIntervalMs: number;
    readonly logAppendSyncIntervalMs: number;
    readonly options: KafkaDescribeConfigsBrokerOptions;
  };
}

type KafkaDescribeConfigsRequest = ReturnType<typeof decodeDescribeConfigsRequest>;
type KafkaDescribeConfigResource = KafkaDescribeConfigsRequest['resources'][number];

function failedDescribeConfigResource(
  resource: KafkaDescribeConfigResource,
  errorCode: number,
  errorMessage: string,
) {
  return {
    errorCode,
    errorMessage,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs: [],
  };
}

function clientMetricsConfigDocumentation(name: string): string {
  if (name === 'interval.ms') {
    return 'The interval in milliseconds between client telemetry pushes.';
  }
  if (name === 'metrics') {
    return 'Comma-separated metric prefixes requested from matching clients.';
  }
  return 'Comma-separated client matching patterns for this subscription.';
}

function describeClientMetricsConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  const logManager = context.logManager;
  if (resource.resourceName.length === 0) {
    return failedDescribeConfigResource(resource, context.errors.invalidRequest,
      'Client metrics subscription name must not be empty.');
  }
  if (!logManager.listClientMetricsConfigResources().includes(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.resourceNotFound,
      `Client metrics subscription '${resource.resourceName}' does not exist.`);
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.clientMetrics,
    resource.resourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedDescribeConfigResource(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to describe this client metrics subscription.');
  }
  const explicitConfigs = logManager.getClientMetricsConfigs(resource.resourceName);
  const defaults = new Map([
    ['metrics', ''],
    ['interval.ms', '300000'],
    ['match', ''],
  ]);
  const requestedNames = resource.configurationKeys ?? [...defaults.keys()];
  const configs = requestedNames.flatMap((name) => {
    const defaultValue = defaults.get(name);
    if (defaultValue === undefined) {
      return [];
    }
    const isExplicit = explicitConfigs.has(name);
    const value = explicitConfigs.get(name) ?? defaultValue;
    const source = isExplicit ? 7 : 5;
    let documentation: string | null = null;
    if (apiVersion >= 3 && request.includeDocumentation) {
      documentation = clientMetricsConfigDocumentation(name);
    }
    return [{
      name,
      value,
      readOnly: false,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
      configType: name === 'interval.ms' ? 3 : 7,
      documentation,
    }];
  });
  return {
    errorCode: 0,
    errorMessage: null,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs,
  };
}

function describeBrokerConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  if (!/^\d+$/.test(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.invalidRequest,
      `Broker ID '${resource.resourceName}' is invalid.`);
  }
  const brokerId = Number(resource.resourceName);
  if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff) {
    return failedDescribeConfigResource(resource, context.errors.invalidRequest,
      `Broker ID '${resource.resourceName}' is invalid.`);
  }
  if (brokerId !== context.broker.nodeId) {
    return failedDescribeConfigResource(resource, context.errors.brokerNotAvailable,
      `Broker ${resource.resourceName} is not available on this node.`);
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedDescribeConfigResource(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to describe broker configuration.');
  }
  const brokerConfigs = createBrokerDescribeConfigValues(context);
  const requestedNames = resource.configurationKeys ?? [...brokerConfigs.keys()];
  const configs = requestedNames.flatMap((name) => {
    const config = brokerConfigs.get(name);
    if (!config) {
      return [];
    }
    const source = config.isExplicit ? 4 : 5;
    return [{
      name,
      value: config.value,
      readOnly: true,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value: config.value, source }] : [],
      configType: config.configType,
      documentation: apiVersion >= 3 && request.includeDocumentation ? config.documentation : null,
    }];
  });
  return {
    errorCode: 0,
    errorMessage: null,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs,
  };
}

function createBrokerDescribeConfigValues(context: KafkaDescribeConfigsApiContext) {
  return new Map<string, {
    readonly value: string;
    readonly configType: number;
    readonly documentation: string;
    readonly isExplicit: boolean;
  }>([
    ['node.id', {
      value: String(context.broker.nodeId), configType: 3, documentation: 'The unique broker identifier.',
      isExplicit: context.broker.options.nodeId !== undefined,
    }],
    ['log.dirs', {
      value: context.broker.logDirectories.join(','), configType: 7,
      documentation: 'The directories where this broker stores log data.', isExplicit: true,
    }],
    ['auto.create.topics.enable', {
      value: String(context.broker.autoCreateTopics), configType: 1,
      documentation: 'Whether the broker creates topics when they are first used.',
      isExplicit: context.broker.options.autoCreateTopics !== undefined,
    }],
    ['num.partitions', {
      value: String(context.broker.defaultPartitions), configType: 3,
      documentation: 'The default number of partitions for automatically created topics.',
      isExplicit: context.broker.options.defaultPartitions !== undefined,
    }],
    ['default.replication.factor', {
      value: String(context.broker.defaultReplicationFactor), configType: 3,
      documentation: 'The default replication factor for automatically created topics.',
      isExplicit: context.broker.options.defaultReplicationFactor !== undefined,
    }],
    ['min.insync.replicas', {
      value: String(context.broker.minInSyncReplicas), configType: 3,
      documentation: 'The minimum number of in-sync replicas required for a successful all-replica write.',
      isExplicit: context.broker.options.minInSyncReplicas !== undefined,
    }],
    ['replica.lag.time.max.ms', {
      value: String(context.broker.replicaLagTimeMaxMs), configType: 5,
      documentation: 'The time in milliseconds before a lagging follower is removed from the ISR.',
      isExplicit: context.broker.options.replicaLagTimeMaxMs !== undefined,
    }],
    ['socket.request.max.bytes', {
      value: String(context.broker.maxRequestBytes), configType: 3,
      documentation: 'The maximum size of a request the broker accepts.',
      isExplicit: context.broker.options.maxRequestBytes !== undefined,
    }],
    ['message.max.bytes', {
      value: String(context.broker.maxBatchBytes), configType: 3,
      documentation: 'The maximum size of a record batch the broker accepts.',
      isExplicit: context.broker.options.maxBatchBytes !== undefined,
    }],
    ['producer.id.expiration.ms', {
      value: String(context.broker.producerIdExpirationMs), configType: 3,
      documentation: 'The time in milliseconds before an inactive producer ID expires.',
      isExplicit: context.broker.options.producerIdExpirationMs !== undefined,
    }],
    ['log.segment.bytes', {
      value: String(context.broker.logSegmentBytes), configType: 3,
      documentation: 'The maximum size of a log segment file in bytes.',
      isExplicit: context.broker.options.logSegmentBytes !== undefined,
    }],
    ['log.roll.ms', {
      value: String(context.broker.logSegmentMs), configType: 5,
      documentation: 'The maximum time in milliseconds before a log segment is rolled.',
      isExplicit: context.broker.options.logSegmentMs !== undefined,
    }],
    ['log.retention.ms', {
      value: String(context.broker.logRetentionMs), configType: 5,
      documentation: 'The maximum time in milliseconds to retain log segments.',
      isExplicit: context.broker.options.logRetentionMs !== undefined,
    }],
    ['log.retention.bytes', {
      value: String(context.broker.logRetentionBytes), configType: 5,
      documentation: 'The maximum retained log size in bytes per partition.',
      isExplicit: context.broker.options.logRetentionBytes !== undefined,
    }],
    ['log.retention.check.interval.ms', {
      value: String(context.broker.logRetentionCheckIntervalMs), configType: 5,
      documentation: 'The interval in milliseconds between log retention checks.',
      isExplicit: context.broker.options.logRetentionCheckIntervalMs !== undefined,
    }],
    ['log.append.sync.interval.ms', {
      value: String(context.broker.logAppendSyncIntervalMs), configType: 5,
      documentation: 'The maximum delay in milliseconds for grouping concurrent appends into a durable sync.',
      isExplicit: context.broker.options.logAppendSyncIntervalMs !== undefined,
    }],
  ]);
}

function describeTopicConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  const logManager = context.logManager;
  if (resource.resourceType !== 2) {
    return failedDescribeConfigResource(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  if (!context.isValidTopicName(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.invalidTopic,
      `Topic name '${resource.resourceName}' is invalid.`);
  }
  if (!logManager.getTopic(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.unknownTopicOrPartition,
      `Topic '${resource.resourceName}' does not exist.`);
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    resource.resourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedDescribeConfigResource(resource, context.errors.topicAuthorizationFailed,
      'The authenticated principal is not authorized to describe configuration for this topic.');
  }
  const configValues = logManager.getTopicConfigValues(resource.resourceName);
  const requestedNames = resource.configurationKeys ?? [...configValues.keys()];
  const configTypes: Readonly<Record<string, number>> = {
    'cleanup.policy': 7, 'segment.bytes': 3, 'segment.ms': 5, 'retention.ms': 5, 'retention.bytes': 5,
    'delete.retention.ms': 5, 'min.insync.replicas': 3, 'min.cleanable.dirty.ratio': 6,
    'min.compaction.lag.ms': 5, 'max.compaction.lag.ms': 5,
  };
  const configDocumentation: Readonly<Record<string, string>> = {
    'cleanup.policy': 'The topic cleanup policy: delete, compact, both policies, or empty.',
    'segment.bytes': 'The maximum size of a log segment file in bytes.',
    'segment.ms': 'The maximum time in milliseconds before a log segment is rolled.',
    'retention.ms': 'The maximum time in milliseconds to retain log segments.',
    'retention.bytes': 'The maximum retained log size in bytes per partition.',
    'delete.retention.ms': 'The time to retain tombstone records before compaction removes them.',
    'min.insync.replicas': 'The minimum number of in-sync replicas required for a successful all-replica write.',
    'min.cleanable.dirty.ratio': 'The minimum dirty log ratio for compaction eligibility.',
    'min.compaction.lag.ms': 'The minimum message age before compaction eligibility.',
    'max.compaction.lag.ms': 'The maximum message age before compaction eligibility.',
  };
  const configs = requestedNames.flatMap((name) => {
    const value = configValues.get(name);
    const configType = configTypes[name];
    if (value === undefined || configType === undefined) {
      return [];
    }
    const source = logManager.getTopicConfigSource(resource.resourceName, name);
    let documentation: string | null = null;
    if (apiVersion >= 3 && request.includeDocumentation) {
      documentation = configDocumentation[name] ?? null;
    }
    return [{
      name,
      value,
      readOnly: false,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
      configType,
      documentation,
    }];
  });
  return {
    errorCode: 0,
    errorMessage: null,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs,
  };
}

function describeConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
    return describeClientMetricsConfigResource(context, request, resource, apiVersion, principal, clientHost);
  }
  if (resource.resourceType === 4) {
    return describeBrokerConfigResource(context, request, resource, apiVersion, principal, clientHost);
  }
  return describeTopicConfigResource(context, request, resource, apiVersion, principal, clientHost);
}

export function describeConfigsApiResponse(
  context: KafkaDescribeConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Uint8Array {
  const request = decodeDescribeConfigsRequest(apiVersion, body);
  const seenResources = new Set<string>();
  const results = request.resources.map((resource) => {
    const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
    if (seenResources.has(resourceKey)) {
      return failedDescribeConfigResource(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
    }
    seenResources.add(resourceKey);
    return describeConfigResource(context, request, resource, apiVersion, principal, clientHost);
  });
  return encodeDescribeConfigsResponse(apiVersion, { throttleTimeMs: 0, results });
}

export interface KafkaAlterConfigsApiContext {
  readonly errors: {
    readonly invalidRequest: number;
    readonly invalidTopic: number;
    readonly unknownTopicOrPartition: number;
    readonly notController: number;
    readonly invalidConfig: number;
    readonly kafkaStorageError: number;
    readonly requestTimedOut: number;
    readonly clusterAuthorizationFailed: number;
    readonly topicAuthorizationFailed: number;
  };
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireControllerIsLeader: () => boolean;
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly isValidTopicName: (name: string) => boolean;
}

type KafkaAlterConfigsRequest = ReturnType<typeof decodeAlterConfigsRequest>;
type KafkaAlterConfigsResource = KafkaAlterConfigsRequest['resources'][number];

function validateAlterClientMetricsResource(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceName.length === 0) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      'Client metrics subscription name must not be empty.');
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.clientMetrics,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to alter this client metrics subscription.');
  }
  return null;
}

function buildClientMetricsAlterReplacement(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
): { readonly replacement: Map<string, string>; readonly error: KafkaAlterConfigResourceResult | null } {
  const replacement = new Map<string, string>();
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    names.add(config.name);
    if (config.value === null) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value.`),
      };
    }
    replacement.set(config.name, config.value);
  }
  try {
    validateKafkaClientMetricsSubscription({ name: resource.resourceName, configs: replacement });
  } catch (cause) {
    return {
      replacement,
      error: alterConfigResourceResult(resource, context.errors.invalidConfig,
        cause instanceof Error ? cause.message : 'Client metrics configuration is invalid.'),
    };
  }
  return { replacement, error: null };
}

async function alterClientMetricsConfigResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaAlterConfigsRequest,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const validationError = validateAlterClientMetricsResource(
    context, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (validationError) {
    return validationError;
  }
  const { replacement, error } = buildClientMetricsAlterReplacement(context, resource);
  if (error) {
    return error;
  }
  const current = logManager.getClientMetricsConfigs(resource.resourceName);
  try {
    const result = await logManager.alterClientMetricsConfigs(
      resource.resourceName,
      createClientMetricsConfigUpdates(current, replacement),
      request.validateOnly,
    );
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for client metrics subscription '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Client metrics configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

function validateAlterTopicResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceType !== 2) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  if (!context.isValidTopicName(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.invalidTopic,
      `Topic name '${resource.resourceName}' is invalid.`);
  }
  if (!logManager.getTopic(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
      `Topic '${resource.resourceName}' does not exist.`);
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  return null;
}

function buildAlterTopicConfigValues(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
): { readonly validation: ReturnType<typeof validateTopicConfigs> | null; readonly error: KafkaAlterConfigResourceResult | null } {
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return {
        validation: null,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    names.add(config.name);
    if (config.value === null) {
      return {
        validation: null,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value.`),
      };
    }
  }
  const validation = validateTopicConfigs(resource.configs);
  if (validation.error) {
    return {
      validation,
      error: alterConfigResourceResult(resource, context.errors.invalidConfig, validation.error),
    };
  }
  return { validation, error: null };
}

async function alterTopicConfigResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaAlterConfigsRequest,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const resourceError = validateAlterTopicResource(context, logManager, resource, counts, controllerIsLeader);
  if (resourceError) {
    return resourceError;
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.topicAuthorizationFailed,
      'The authenticated principal is not authorized to alter configuration for this topic.');
  }
  const { validation, error } = buildAlterTopicConfigValues(context, resource);
  if (error || !validation) {
    return error ?? alterConfigResourceResult(resource, context.errors.invalidConfig, 'Topic configuration is invalid.');
  }
  const updates = new Map<string, string | null>();
  for (const name of logManager.getTopicConfigs(resource.resourceName).keys()) {
    if (!validation.values.has(name)) {
      updates.set(name, null);
    }
  }
  for (const [name, value] of validation.values) {
    updates.set(name, value);
  }
  try {
    const result = await logManager.alterTopicConfigs(resource.resourceName, updates, request.validateOnly);
    if (result === 'missing') {
      return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
        `Topic '${resource.resourceName}' does not exist.`);
    }
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for configuration for topic '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Kafka topic configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

export async function alterConfigsApiResponse(
  context: KafkaAlterConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeAlterConfigsRequest(apiVersion, body);
  const logManager = context.requireLogManager();
  const controllerIsLeader = context.requireControllerIsLeader();
  const resourceCounts = countAlterConfigResources(request.resources);
  const responses: KafkaAlterConfigResourceResult[] = [];
  for (const resource of request.resources) {
    const response = resource.resourceType === kafkaConfigResourceTypes.clientMetrics
      ? await alterClientMetricsConfigResource(
        context, logManager, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      )
      : await alterTopicConfigResource(
        context, logManager, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    responses.push(response);
  }
  return encodeAlterConfigsResponse(apiVersion, { throttleTimeMs: 0, responses });
}

interface KafkaConfigResourceIdentity {
  readonly resourceType: number;
  readonly resourceName: string;
}

type KafkaIncrementalConfigsRequest = ReturnType<typeof decodeIncrementalAlterConfigsRequest>;
type KafkaIncrementalConfigResource = KafkaIncrementalConfigsRequest['resources'][number];

interface KafkaAlterConfigResourceResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly resourceType: number;
  readonly resourceName: string;
}

function alterConfigResourceResult(
  resource: KafkaConfigResourceIdentity,
  errorCode = 0,
  errorMessage: string | null = null,
): KafkaAlterConfigResourceResult {
  return {
    errorCode,
    errorMessage,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
  };
}

function countAlterConfigResources(resources: readonly KafkaConfigResourceIdentity[]): Map<string, number> {
  const counts = new Map<string, number>();
  for (const resource of resources) {
    const key = `${resource.resourceType}:${resource.resourceName}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  return counts;
}

function validateIncrementalClientMetricsResource(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceName.length === 0) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      'Client metrics subscription name must not be empty.');
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.clientMetrics,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to alter this client metrics subscription.');
  }
  return null;
}

function applyIncrementalClientMetricsOperations(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
  current: ReadonlyMap<string, string>,
  replacement: Map<string, string>,
): KafkaAlterConfigResourceResult | null {
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return alterConfigResourceResult(resource, context.errors.invalidRequest,
        `Config '${config.name}' appears more than once.`);
    }
    names.add(config.name);
    if (![0, 1, 2, 3].includes(config.operation)) {
      return alterConfigResourceResult(resource, context.errors.invalidRequest,
        `Config '${config.name}' has an unknown operation.`);
    }
    if (config.operation === 0) {
      if (config.value === null) {
        return alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value for SET.`);
      }
      replacement.set(config.name, config.value);
      continue;
    }
    if (config.operation === 1) {
      replacement.delete(config.name);
      continue;
    }
    if (config.name !== 'metrics' && config.name !== 'match') {
      return alterConfigResourceResult(resource, context.errors.invalidConfig,
        `Config '${config.name}' supports only SET and DELETE operations.`);
    }
    if (config.value === null) {
      return alterConfigResourceResult(resource, context.errors.invalidRequest,
        `Config '${config.name}' requires a value for APPEND or SUBTRACT.`);
    }
    const isMetricsConfig = config.name === 'metrics';
    const existing = clientMetricsList(current.get(config.name), isMetricsConfig);
    const requested = clientMetricsList(config.value, isMetricsConfig);
    const values = config.operation === 2
      ? [...new Set([...existing, ...requested])]
      : existing.filter((value) => !requested.includes(value));
    if (values.length === 0) {
      replacement.delete(config.name);
    } else {
      replacement.set(config.name, values.join(','));
    }
  }
  try {
    validateKafkaClientMetricsSubscription({ name: resource.resourceName, configs: replacement });
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.invalidConfig,
      cause instanceof Error ? cause.message : 'Client metrics configuration is invalid.');
  }
  return null;
}

function createClientMetricsConfigUpdates(
  current: ReadonlyMap<string, string>,
  replacement: ReadonlyMap<string, string>,
): Map<string, string | null> {
  const updates = new Map<string, string | null>();
  for (const name of current.keys()) {
    if (!replacement.has(name)) {
      updates.set(name, null);
    }
  }
  for (const [name, value] of replacement) {
    if (current.get(name) !== value) {
      updates.set(name, value);
    }
  }
  return updates;
}

async function alterIncrementalClientMetricsResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaIncrementalConfigsRequest,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const validationError = validateIncrementalClientMetricsResource(
    context, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (validationError) {
    return validationError;
  }
  const current = new Map(logManager.getClientMetricsConfigs(resource.resourceName));
  const replacement = new Map(current);
  const operationError = applyIncrementalClientMetricsOperations(context, resource, current, replacement);
  if (operationError) {
    return operationError;
  }
  try {
    const result = await logManager.alterClientMetricsConfigs(
      resource.resourceName,
      createClientMetricsConfigUpdates(current, replacement),
      request.validateOnly,
    );
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for client metrics subscription '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Client metrics configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

function validateIncrementalTopicResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceType !== 2) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  if (!context.isValidTopicName(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.invalidTopic,
      `Topic name '${resource.resourceName}' is invalid.`);
  }
  if (!logManager.getTopic(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
      `Topic '${resource.resourceName}' does not exist.`);
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.topicAuthorizationFailed,
      'The authenticated principal is not authorized to alter configuration for this topic.');
  }
  return null;
}

function buildIncrementalTopicConfigUpdates(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
): { readonly updates: Map<string, string | null>; readonly error: KafkaAlterConfigResourceResult | null } {
  const seenConfigNames = new Set<string>();
  const updates = new Map<string, string | null>();
  for (const config of resource.configs) {
    if (seenConfigNames.has(config.name)) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    seenConfigNames.add(config.name);
    if (config.operation !== 0 && config.operation !== 1 && config.operation !== 2 && config.operation !== 3) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' has an unknown operation.`),
      };
    }
    if (config.operation === 2 || config.operation === 3) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig,
          `Config '${config.name}' only supports SET and DELETE operations.`),
      };
    }
    if (config.operation === 0 && config.value === null) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value for SET.`),
      };
    }
    const validation = validateTopicConfigs([{
      name: config.name,
      value: config.operation === 1 ? null : config.value,
    }]);
    if (validation.error) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig, validation.error),
      };
    }
    updates.set(config.name, config.operation === 1 ? null : config.value);
  }
  return { updates, error: null };
}

async function alterIncrementalTopicResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaIncrementalConfigsRequest,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const validationError = validateIncrementalTopicResource(
    context, logManager, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (validationError) {
    return validationError;
  }
  const { updates, error } = buildIncrementalTopicConfigUpdates(context, resource);
  if (error) {
    return error;
  }
  try {
    const result = await logManager.alterTopicConfigs(
      resource.resourceName,
      updates,
      request.validateOnly,
    );
    if (result === 'missing') {
      return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
        `Topic '${resource.resourceName}' does not exist.`);
    }
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for configuration for topic '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Kafka topic configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

export async function incrementalAlterConfigsApiResponse(
  context: KafkaAlterConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeIncrementalAlterConfigsRequest(apiVersion, body);
  const logManager = context.requireLogManager();
  const controllerIsLeader = context.requireControllerIsLeader();
  const resourceCounts = countAlterConfigResources(request.resources);
  const responses: KafkaAlterConfigResourceResult[] = [];
  for (const resource of request.resources) {
    const response = resource.resourceType === kafkaConfigResourceTypes.clientMetrics
      ? await alterIncrementalClientMetricsResource(
        context, logManager, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      )
      : await alterIncrementalTopicResource(
        context, logManager, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    responses.push(response);
  }
  return encodeIncrementalAlterConfigsResponse(apiVersion, { throttleTimeMs: 0, responses });
}

const supportedTopicConfigs = new Set([
  'cleanup.policy',
  'segment.bytes',
  'segment.ms',
  'retention.ms',
  'retention.bytes',
  'delete.retention.ms',
  'min.insync.replicas',
  'min.cleanable.dirty.ratio',
  'min.compaction.lag.ms',
  'max.compaction.lag.ms',
]);

function validateCleanupPolicy(value: string): string | null {
  const policies = value.split(',').map((policy) => policy.trim());
  const invalidPolicy = policies.some((policy) => policy !== 'delete' && policy !== 'compact');
  if (value !== '' && (invalidPolicy || new Set(policies).size !== policies.length || policies.length === 0)) {
    return "Topic config 'cleanup.policy' must be empty, 'delete', 'compact', or 'delete,compact'.";
  }
  return null;
}

function validatePositiveTopicInt32(name: string, value: string, minimum: number, message: string): string | null {
  if (!/^\d+$/u.test(value)) {
    return name === 'segment.bytes'
      ? "Topic config 'segment.bytes' must be a positive INT32."
      : "Topic config 'min.insync.replicas' must be a positive INT32.";
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > 0x7fff_ffff) {
    return message;
  }
  return null;
}

function isTopicInt64Config(name: string): boolean {
  return name === 'segment.ms' || name === 'retention.ms' || name === 'retention.bytes' ||
    name === 'delete.retention.ms' || name === 'min.compaction.lag.ms' || name === 'max.compaction.lag.ms';
}

function minimumTopicInt64(name: string): bigint {
  if (name === 'segment.ms' || name === 'max.compaction.lag.ms') {
    return 1n;
  }
  if (name === 'delete.retention.ms' || name === 'min.compaction.lag.ms') {
    return 0n;
  }
  return -1n;
}

function validateTopicInt64(name: string, value: string): string | null {
  if (!/^-?\d+$/u.test(value)) {
    return `Topic config '${name}' must be an INT64.`;
  }
  let parsed: bigint;
  try {
    parsed = BigInt(value);
  } catch {
    return `Topic config '${name}' must be an INT64.`;
  }
  if (parsed < minimumTopicInt64(name) || parsed > 0x7fff_ffff_ffff_ffffn) {
    return `Topic config '${name}' is outside its valid range.`;
  }
  return null;
}

function validateTopicConfigValue(name: string, value: string | null): string | null {
  if (value === null) {
    return null;
  }
  if (name === 'cleanup.policy') {
    return validateCleanupPolicy(value);
  }
  if (name === 'segment.bytes') {
    return validatePositiveTopicInt32(name, value, 1024 * 1024,
      "Topic config 'segment.bytes' must be at least 1 MiB and fit an INT32.");
  }
  if (name === 'min.insync.replicas') {
    return validatePositiveTopicInt32(name, value, 1,
      "Topic config 'min.insync.replicas' must be a positive INT32.");
  }
  if (isTopicInt64Config(name)) {
    return validateTopicInt64(name, value);
  }
  if (name === 'min.cleanable.dirty.ratio') {
    const parsed = Number(value);
    if (value.trim().length === 0 || !Number.isFinite(parsed) || parsed < 0 || parsed > 1) {
      return "Topic config 'min.cleanable.dirty.ratio' must be between 0 and 1.";
    }
  }
  return null;
}

export function validateTopicConfigs(
  configs: readonly { readonly name: string; readonly value: string | null }[],
): { readonly values: Map<string, string>; readonly error: string | null } {
  const values = new Map<string, string>();
  const seen = new Set<string>();
  for (const config of configs) {
    if (config.name.length === 0 || seen.has(config.name)) {
      return { values, error: `Topic config '${config.name}' is empty or appears more than once.` };
    }
    if (!supportedTopicConfigs.has(config.name)) {
      return { values, error: `Topic config '${config.name}' is not supported by this broker.` };
    }
    seen.add(config.name);
    const error = validateTopicConfigValue(config.name, config.value);
    if (error) {
      return { values, error };
    }
    if (config.value !== null) {
      values.set(config.name, config.value);
    }
  }
  return { values, error: null };
}

function clientMetricsList(value: string | undefined, emptyMeansAll = false): string[] {
  if (value === undefined || value.trim() === '') {
    return emptyMeansAll && value !== undefined ? ['*'] : [];
  }
  return value.split(',').map((entry) => entry.trim()).filter(Boolean);
}
