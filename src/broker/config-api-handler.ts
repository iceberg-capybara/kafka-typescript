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

export function describeConfigsApiResponse(
  context: KafkaDescribeConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Uint8Array {
    const request = decodeDescribeConfigsRequest(apiVersion, body);
    const logManager = context.logManager;
    const seenResources = new Set<string>();
    const results = request.resources.map((resource) => {
      const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
      const fail = (errorCode: number, errorMessage: string) => ({
        errorCode,
        errorMessage,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configs: [],
      });
      if (seenResources.has(resourceKey)) {
        return fail(context.errors.invalidRequest, 'Each resource must appear at most once.');
      }
      seenResources.add(resourceKey);
      if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
        if (resource.resourceName.length === 0) {
          return fail(context.errors.invalidRequest, 'Client metrics subscription name must not be empty.');
        }
        if (!logManager.listClientMetricsConfigResources().includes(resource.resourceName)) {
          return fail(context.errors.resourceNotFound, `Client metrics subscription '${resource.resourceName}' does not exist.`);
        }
        if (!context.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.clientMetrics,
          resource.resourceName,
          kafkaAclOperations.describeConfigs,
        )) {
          return fail(context.errors.clusterAuthorizationFailed,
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
          return [{
            name,
            value,
            readOnly: false,
            configSource: source,
            isSensitive: false,
            synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
            configType: name === 'interval.ms' ? 3 : 7,
            documentation: apiVersion >= 3 && request.includeDocumentation
              ? name === 'interval.ms'
                ? 'The interval in milliseconds between client telemetry pushes.'
                : name === 'metrics'
                  ? 'Comma-separated metric prefixes requested from matching clients.'
                  : 'Comma-separated client matching patterns for this subscription.'
              : null,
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
      if (resource.resourceType === 4) {
        if (!/^\d+$/.test(resource.resourceName)) {
          return fail(context.errors.invalidRequest, `Broker ID '${resource.resourceName}' is invalid.`);
        }
        const brokerId = Number(resource.resourceName);
        if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff) {
          return fail(context.errors.invalidRequest, `Broker ID '${resource.resourceName}' is invalid.`);
        }
        if (brokerId !== context.broker.nodeId) {
          return fail(context.errors.brokerNotAvailable, `Broker ${resource.resourceName} is not available on this node.`);
        }
        if (!context.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.cluster,
          context.clusterResourceName,
          kafkaAclOperations.describeConfigs,
        )) {
          return fail(context.errors.clusterAuthorizationFailed,
            'The authenticated principal is not authorized to describe broker configuration.');
        }

        const brokerConfigs = new Map<string, {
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
      if (resource.resourceType !== 2) {
        return fail(context.errors.invalidRequest, `Resource type ${resource.resourceType} is not supported.`);
      }
      if (!context.isValidTopicName(resource.resourceName)) {
        return fail(context.errors.invalidTopic, `Topic name '${resource.resourceName}' is invalid.`);
      }
      if (!logManager.getTopic(resource.resourceName)) {
        return fail(context.errors.unknownTopicOrPartition, `Topic '${resource.resourceName}' does not exist.`);
      }

      if (!context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        resource.resourceName,
        kafkaAclOperations.describeConfigs,
      )) {
        return fail(context.errors.topicAuthorizationFailed, 'The authenticated principal is not authorized to describe ' +
          'configuration for this topic.');
      }
      const configValues = logManager.getTopicConfigValues(resource.resourceName);
      const requestedNames = resource.configurationKeys ?? [...configValues.keys()];
      const configTypes: Readonly<Record<string, number>> = {
        'cleanup.policy': 7,
        'segment.bytes': 3,
        'segment.ms': 5,
        'retention.ms': 5,
        'retention.bytes': 5,
        'delete.retention.ms': 5,
        'min.insync.replicas': 3,
        'min.cleanable.dirty.ratio': 6,
        'min.compaction.lag.ms': 5,
        'max.compaction.lag.ms': 5,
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
        if (value === undefined || configTypes[name] === undefined) {
          return [];
        }
        const source = logManager.getTopicConfigSource(resource.resourceName, name);
        return [{
          name,
          value,
          readOnly: false,
          configSource: source,
          isSensitive: false,
          synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
          configType: configTypes[name] as number,
          documentation: apiVersion >= 3 && request.includeDocumentation
            ? configDocumentation[name] ?? null
            : null,
        }];
      });
      return {
        errorCode: 0,
        errorMessage: null,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configs,
      };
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
  const resourceCounts = new Map<string, number>();
  for (const resource of request.resources) {
    const key = `${resource.resourceType}:${resource.resourceName}`;
    resourceCounts.set(key, (resourceCounts.get(key) ?? 0) + 1);
  }
  const responses = [];
  for (const resource of request.resources) {
    if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
      let errorCode = 0;
      let errorMessage: string | null = null;
      const fail = (code: number, message: string): void => {
        errorCode = code;
        errorMessage = message;
      };
      const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
      if ((resourceCounts.get(resourceKey) ?? 0) > 1) {
        fail(context.errors.invalidRequest, 'Each resource must appear at most once.');
      } else if (resource.resourceName.length === 0) {
        fail(context.errors.invalidRequest, 'Client metrics subscription name must not be empty.');
      } else if (!controllerIsLeader) {
        fail(context.errors.notController, 'This node is not the active Kafka controller.');
      } else if (!context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.clientMetrics,
        resource.resourceName,
        kafkaAclOperations.alterConfigs,
      )) {
        fail(context.errors.clusterAuthorizationFailed,
          'The authenticated principal is not authorized to alter this client metrics subscription.');
      }

      const replacement = new Map<string, string>();
      if (errorCode === 0) {
        const names = new Set<string>();
        for (const config of resource.configs) {
          if (names.has(config.name)) {
            fail(context.errors.invalidRequest, `Config '${config.name}' appears more than once.`);
            break;
          }
          names.add(config.name);
          if (config.value === null) {
            fail(context.errors.invalidRequest, `Config '${config.name}' requires a value.`);
            break;
          }
          replacement.set(config.name, config.value);
        }
        if (errorCode === 0) {
          try {
            validateKafkaClientMetricsSubscription({ name: resource.resourceName, configs: replacement });
          } catch (cause) {
            fail(context.errors.invalidConfig, cause instanceof Error ? cause.message : 'Client metrics configuration is invalid.');
          }
        }
      }
      if (errorCode === 0) {
        try {
          const updates = new Map<string, string | null>();
          const current = logManager.getClientMetricsConfigs(resource.resourceName);
          for (const name of current.keys()) {
            if (!replacement.has(name)) {
              updates.set(name, null);
            }
          }
          for (const [name, value] of replacement) {
            updates.set(name, value);
          }
          const result = await logManager.alterClientMetricsConfigs(
            resource.resourceName,
            updates,
            request.validateOnly,
          );
          if (result === 'timeout') {
            fail(context.errors.requestTimedOut,
              `Timed out waiting for client metrics subscription '${resource.resourceName}' to commit.`);
          }
        } catch (cause) {
          fail(context.errors.kafkaStorageError,
            cause instanceof Error ? cause.message : 'Client metrics configuration update failed.');
        }
      }
      responses.push({
        errorCode,
        errorMessage,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
      });
      continue;
    }
    let errorCode = 0;
    let errorMessage: string | null = null;
    const fail = (code: number, message: string): void => {
      errorCode = code;
      errorMessage = message;
    };
    const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
    if ((resourceCounts.get(resourceKey) ?? 0) > 1) {
      fail(context.errors.invalidRequest, 'Each resource must appear at most once.');
    } else if (resource.resourceType !== 2) {
      fail(context.errors.invalidRequest, `Resource type ${resource.resourceType} is not supported.`);
    } else if (!context.isValidTopicName(resource.resourceName)) {
      fail(context.errors.invalidTopic, `Topic name '${resource.resourceName}' is invalid.`);
    } else if (!logManager.getTopic(resource.resourceName)) {
      fail(context.errors.unknownTopicOrPartition, `Topic '${resource.resourceName}' does not exist.`);
    } else if (!controllerIsLeader) {
      fail(context.errors.notController, 'This node is not the active Kafka controller.');
    }

    if (errorCode === 0 && !context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      resource.resourceName,
      kafkaAclOperations.alterConfigs,
    )) {
      fail(context.errors.topicAuthorizationFailed, 'The authenticated principal is not authorized to alter ' +
        'configuration for this topic.');
    }

    const configNames = new Set<string>();
    if (errorCode === 0) {
      for (const config of resource.configs) {
        if (configNames.has(config.name)) {
          fail(context.errors.invalidRequest, `Config '${config.name}' appears more than once.`);
          break;
        }
        configNames.add(config.name);
        if (config.value === null) {
          fail(context.errors.invalidRequest, `Config '${config.name}' requires a value.`);
          break;
        }
      }
    }
    const validation = errorCode === 0 ? validateTopicConfigs(resource.configs) : null;
    if (errorCode === 0 && validation?.error) {
      fail(context.errors.invalidConfig, validation.error);
    }

    if (errorCode === 0 && validation) {
      try {
        const updates = new Map<string, string | null>();
        for (const name of logManager.getTopicConfigs(resource.resourceName).keys()) {
          if (!validation.values.has(name)) {
            updates.set(name, null);
          }
        }
        for (const [name, value] of validation.values) {
          updates.set(name, value);
        }
        const result = await logManager.alterTopicConfigs(resource.resourceName, updates, request.validateOnly);
        if (result === 'missing') {
          fail(context.errors.unknownTopicOrPartition, `Topic '${resource.resourceName}' does not exist.`);
        } else if (result === 'timeout') {
          fail(context.errors.requestTimedOut, `Timed out waiting for configuration for topic '${resource.resourceName}' to commit.`);
        }
      } catch (cause) {
        fail(context.errors.kafkaStorageError, cause instanceof Error ? cause.message : 'Kafka topic configuration update failed.');
      }
    }
    responses.push({
      errorCode,
      errorMessage,
      resourceType: resource.resourceType,
      resourceName: resource.resourceName,
    });
  }
  return encodeAlterConfigsResponse(apiVersion, { throttleTimeMs: 0, responses });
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
  const resourceCounts = new Map<string, number>();
  for (const resource of request.resources) {
    const key = `${resource.resourceType}:${resource.resourceName}`;
    resourceCounts.set(key, (resourceCounts.get(key) ?? 0) + 1);
  }
  const responses = [];
  for (const resource of request.resources) {
    if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
      let errorCode = 0;
      let errorMessage: string | null = null;
      const fail = (code: number, message: string): void => {
        errorCode = code;
        errorMessage = message;
      };
      const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
      if ((resourceCounts.get(resourceKey) ?? 0) > 1) {
        fail(context.errors.invalidRequest, 'Each resource must appear at most once.');
      } else if (resource.resourceName.length === 0) {
        fail(context.errors.invalidRequest, 'Client metrics subscription name must not be empty.');
      } else if (!controllerIsLeader) {
        fail(context.errors.notController, 'This node is not the active Kafka controller.');
      } else if (!context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.clientMetrics,
        resource.resourceName,
        kafkaAclOperations.alterConfigs,
      )) {
        fail(context.errors.clusterAuthorizationFailed,
          'The authenticated principal is not authorized to alter this client metrics subscription.');
      }

      const current = new Map(logManager.getClientMetricsConfigs(resource.resourceName));
      const replacement = new Map(current);
      if (errorCode === 0) {
        const names = new Set<string>();
        for (const config of resource.configs) {
          if (names.has(config.name)) {
            fail(context.errors.invalidRequest, `Config '${config.name}' appears more than once.`);
            break;
          }
          names.add(config.name);
          if (![0, 1, 2, 3].includes(config.operation)) {
            fail(context.errors.invalidRequest, `Config '${config.name}' has an unknown operation.`);
            break;
          }
          if (config.operation === 0) {
            if (config.value === null) {
              fail(context.errors.invalidRequest, `Config '${config.name}' requires a value for SET.`);
              break;
            }
            replacement.set(config.name, config.value);
          } else if (config.operation === 1) {
            replacement.delete(config.name);
          } else if (config.name === 'metrics' || config.name === 'match') {
            if (config.value === null) {
              fail(context.errors.invalidRequest, `Config '${config.name}' requires a value for APPEND or SUBTRACT.`);
              break;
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
          } else {
            fail(context.errors.invalidConfig, `Config '${config.name}' supports only SET and DELETE operations.`);
            break;
          }
        }
        if (errorCode === 0) {
          try {
            validateKafkaClientMetricsSubscription({ name: resource.resourceName, configs: replacement });
          } catch (cause) {
            fail(context.errors.invalidConfig, cause instanceof Error ? cause.message : 'Client metrics configuration is invalid.');
          }
        }
      }
      if (errorCode === 0) {
        try {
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
          const result = await logManager.alterClientMetricsConfigs(
            resource.resourceName,
            updates,
            request.validateOnly,
          );
          if (result === 'timeout') {
            fail(context.errors.requestTimedOut,
              `Timed out waiting for client metrics subscription '${resource.resourceName}' to commit.`);
          }
        } catch (cause) {
          fail(context.errors.kafkaStorageError,
            cause instanceof Error ? cause.message : 'Client metrics configuration update failed.');
        }
      }
      responses.push({
        errorCode,
        errorMessage,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
      });
      continue;
    }
    let errorCode = 0;
    let errorMessage: string | null = null;
    const fail = (code: number, message: string): void => {
      errorCode = code;
      errorMessage = message;
    };
    const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
    if ((resourceCounts.get(resourceKey) ?? 0) > 1) {
      fail(context.errors.invalidRequest, 'Each resource must appear at most once.');
    } else if (resource.resourceType !== 2) {
      fail(context.errors.invalidRequest, `Resource type ${resource.resourceType} is not supported.`);
    } else if (!context.isValidTopicName(resource.resourceName)) {
      fail(context.errors.invalidTopic, `Topic name '${resource.resourceName}' is invalid.`);
    } else if (!logManager.getTopic(resource.resourceName)) {
      fail(context.errors.unknownTopicOrPartition, `Topic '${resource.resourceName}' does not exist.`);
    } else if (!controllerIsLeader) {
      fail(context.errors.notController, 'This node is not the active Kafka controller.');
    }

    if (errorCode === 0 && !context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      resource.resourceName,
      kafkaAclOperations.alterConfigs,
    )) {
      fail(context.errors.topicAuthorizationFailed, 'The authenticated principal is not authorized to alter ' +
        'configuration for this topic.');
    }

    const seenConfigNames = new Set<string>();
    const updates = new Map<string, string | null>();
    if (errorCode === 0) {
      for (const config of resource.configs) {
        if (seenConfigNames.has(config.name)) {
          fail(context.errors.invalidRequest, `Config '${config.name}' appears more than once.`);
          break;
        }
        seenConfigNames.add(config.name);
        if (config.operation !== 0 && config.operation !== 1 && config.operation !== 2 && config.operation !== 3) {
          fail(context.errors.invalidRequest, `Config '${config.name}' has an unknown operation.`);
          break;
        }
        if (config.operation === 2 || config.operation === 3) {
          fail(context.errors.invalidConfig, `Config '${config.name}' only supports SET and DELETE operations.`);
          break;
        }
        if (config.operation === 0 && config.value === null) {
          fail(context.errors.invalidRequest, `Config '${config.name}' requires a value for SET.`);
          break;
        }
        const validation = validateTopicConfigs([{
          name: config.name,
          value: config.operation === 1 ? null : config.value,
        }]);
        if (validation.error) {
          fail(context.errors.invalidConfig, validation.error);
          break;
        }
        updates.set(config.name, config.operation === 1 ? null : config.value);
      }
    }

    if (errorCode === 0) {
      try {
        const result = await logManager.alterTopicConfigs(resource.resourceName, updates, request.validateOnly);
        if (result === 'missing') {
          fail(context.errors.unknownTopicOrPartition, `Topic '${resource.resourceName}' does not exist.`);
        } else if (result === 'timeout') {
          fail(context.errors.requestTimedOut, `Timed out waiting for configuration for topic '${resource.resourceName}' to commit.`);
        }
      } catch (cause) {
        fail(context.errors.kafkaStorageError, cause instanceof Error ? cause.message : 'Kafka topic configuration update failed.');
      }
    }
    responses.push({
      errorCode,
      errorMessage,
      resourceType: resource.resourceType,
      resourceName: resource.resourceName,
    });
  }
  return encodeIncrementalAlterConfigsResponse(apiVersion, { throttleTimeMs: 0, responses });
}

export function validateTopicConfigs(
  configs: readonly { readonly name: string; readonly value: string | null }[],
): { readonly values: Map<string, string>; readonly error: string | null } {
  const values = new Map<string, string>();
  const seen = new Set<string>();
  const supported = new Set([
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
  for (const config of configs) {
    if (config.name.length === 0 || seen.has(config.name)) {
      return { values, error: `Topic config '${config.name}' is empty or appears more than once.` };
    }
    if (!supported.has(config.name)) {
      return { values, error: `Topic config '${config.name}' is not supported by this broker.` };
    }
    seen.add(config.name);
    if (config.value === null) {
      continue;
    }
    if (config.name === 'cleanup.policy') {
      const policies = config.value.split(',').map((policy) => policy.trim());
      if (config.value !== '' && (policies.some((policy) => policy !== 'delete' && policy !== 'compact') ||
        new Set(policies).size !== policies.length || policies.length === 0)) {
        return { values, error: "Topic config 'cleanup.policy' must be empty, 'delete', 'compact', or 'delete,compact'." };
      }
    } else if (config.name === 'segment.bytes') {
      if (!/^\d+$/u.test(config.value)) {
        return { values, error: "Topic config 'segment.bytes' must be a positive INT32." };
      }
      const parsed = Number(config.value);
      if (!Number.isSafeInteger(parsed) || parsed < 1024 * 1024 || parsed > 0x7fff_ffff) {
        return { values, error: "Topic config 'segment.bytes' must be at least 1 MiB and fit an INT32." };
      }
    } else if (config.name === 'min.insync.replicas') {
      if (!/^\d+$/u.test(config.value)) {
        return { values, error: "Topic config 'min.insync.replicas' must be a positive INT32." };
      }
      const parsed = Number(config.value);
      if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > 0x7fff_ffff) {
        return { values, error: "Topic config 'min.insync.replicas' must be a positive INT32." };
      }
    } else if (config.name === 'segment.ms' || config.name === 'retention.ms' ||
      config.name === 'retention.bytes' || config.name === 'delete.retention.ms' ||
      config.name === 'min.compaction.lag.ms' || config.name === 'max.compaction.lag.ms') {
      if (!/^-?\d+$/u.test(config.value)) {
        return { values, error: `Topic config '${config.name}' must be an INT64.` };
      }
      let parsed: bigint;
      try {
        parsed = BigInt(config.value);
      } catch {
        return { values, error: `Topic config '${config.name}' must be an INT64.` };
      }
      const minimum = config.name === 'segment.ms' || config.name === 'max.compaction.lag.ms'
        ? 1n
        : config.name === 'delete.retention.ms' || config.name === 'min.compaction.lag.ms' ? 0n : -1n;
      if (parsed < minimum || parsed > 0x7fff_ffff_ffff_ffffn) {
        return { values, error: `Topic config '${config.name}' is outside its valid range.` };
      }
    } else if (config.name === 'min.cleanable.dirty.ratio') {
      const parsed = Number(config.value);
      if (config.value.trim().length === 0 || !Number.isFinite(parsed) || parsed < 0 || parsed > 1) {
        return { values, error: "Topic config 'min.cleanable.dirty.ratio' must be between 0 and 1." };
      }
    }
    values.set(config.name, config.value);
  }
  return { values, error: null };
}

function clientMetricsList(value: string | undefined, emptyMeansAll = false): string[] {
  if (value === undefined || value.trim() === '') {
    return emptyMeansAll && value !== undefined ? ['*'] : [];
  }
  return value.split(',').map((entry) => entry.trim()).filter(Boolean);
}
