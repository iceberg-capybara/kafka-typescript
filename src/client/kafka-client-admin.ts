import { type KafkaUpdateFeaturesOptions, type KafkaUpdateFeaturesResponse } from '../protocol/update-features.js';
import { type KafkaCreateDelegationTokenRequest, type KafkaCreateDelegationTokenResponse, type KafkaDescribeDelegationTokenRequest, type KafkaDescribeDelegationTokenResponse, type KafkaExpireDelegationTokenRequest, type KafkaExpireDelegationTokenResponse, type KafkaRenewDelegationTokenRequest, type KafkaRenewDelegationTokenResponse } from '../protocol/delegation-token.js';
import { type KafkaConsumerGroupHeartbeatRequest, type KafkaConsumerGroupHeartbeatResponse } from '../protocol/consumer-group.js';
import { type KafkaDescribedConsumerGroup } from '../protocol/consumer-group-admin.js';
import { type KafkaShareGroupDescribeRequest, type KafkaShareGroupHeartbeatRequest, type KafkaShareGroupHeartbeatResponse, type KafkaDescribedShareGroup } from '../protocol/share.js';
import { type KafkaStreamsGroupHeartbeatRequest, type KafkaStreamsGroupHeartbeatResponse, type KafkaStreamsGroupDescribedGroup, type KafkaStreamsGroupTopologyDescriptionUpdateRequest, type KafkaStreamsGroupTopologyDescriptionUpdateResponse } from '../protocol/streams-group.js';
import { type KafkaAlterShareGroupOffsetsRequest, type KafkaAlterShareGroupOffsetsResponse, type KafkaDeleteShareGroupOffsetsRequest, type KafkaDeleteShareGroupOffsetsResponse } from '../protocol/share-offsets.js';
import { type KafkaCreatePartitionsResponse, type KafkaCreateTopicsResponse, type KafkaDeleteTopicsResponse } from '../protocol/admin.js';
import { type KafkaDescribeConfigsResponse, type KafkaAlterConfigsResponse, type KafkaIncrementalAlterConfigsResponse } from '../protocol/configs.js';
import { type KafkaListConfigResourcesRequest, type KafkaListConfigResourcesResponse } from '../protocol/config-resources.js';
import { type KafkaGetTelemetrySubscriptionsRequest, type KafkaGetTelemetrySubscriptionsResponse, type KafkaPushTelemetryRequest, type KafkaPushTelemetryResponse } from '../protocol/telemetry.js';
import { type KafkaAlterUserScramCredentialsResponse, type KafkaDescribeUserScramCredentialsResponse } from '../protocol/scram-admin.js';
import { type KafkaAclFilter, type KafkaCreateAclsResponse, type KafkaDeleteAclsResponse, type KafkaDescribeAclsResponse } from '../protocol/acl.js';
import { type KafkaAlterClientQuotasRequest, type KafkaAlterClientQuotasResponse, type KafkaDescribeClientQuotasRequest, type KafkaDescribeClientQuotasResponse } from '../protocol/client-quotas.js';
import { type KafkaDeletedGroup, type KafkaDescribedGroup, type KafkaListedGroup } from '../protocol/group-admin.js';
import { type KafkaOffsetDeleteResponse } from '../protocol/offset-admin.js';
import type { KafkaAlterConfigsOptions, KafkaAlterUserScramCredentialsOptions, KafkaCreateAclsOptions, KafkaCreatePartitionsOptions, KafkaCreateTopicsOptions, KafkaDeleteAclsOptions, KafkaDeleteGroupsOptions, KafkaDeleteOffsetsOptions, KafkaDeleteRecordsOptions, KafkaDeleteRecordsResult, KafkaDeleteTopicsOptions, KafkaDescribeConfigsOptions, KafkaDescribeConsumerGroupsOptions, KafkaDescribeGroupsOptions, KafkaDescribeStreamsGroupsOptions, KafkaIncrementalAlterConfigsOptions, KafkaListGroupsOptions, KafkaOffsetBounds } from './kafka-client-shared.js';
import { KafkaClientProducer } from './kafka-client-producer.js';

export abstract class KafkaClientAdmin extends KafkaClientProducer {
  /** @internal */
  async deleteRecords(options: KafkaDeleteRecordsOptions): Promise<readonly KafkaDeleteRecordsResult[]> {
    return this.adminApi.deleteRecords(options);
  }

  /** @internal */
  async fetchOffsetBounds(topic: string): Promise<readonly KafkaOffsetBounds[]> {
    return this.adminApi.fetchOffsetBounds(topic);
  }

  /** @internal */
  async createTopics(options: KafkaCreateTopicsOptions): Promise<KafkaCreateTopicsResponse> {
    return this.adminApi.createTopics(options);
  }

  /** @internal */
  async createPartitions(
    options: KafkaCreatePartitionsOptions,
  ): Promise<KafkaCreatePartitionsResponse> {
    return this.adminApi.createPartitions(options);
  }

  /** @internal */
  async deleteTopics(options: KafkaDeleteTopicsOptions): Promise<KafkaDeleteTopicsResponse> {
    return this.adminApi.deleteTopics(options);
  }

  /** @internal */
  async describeAcls(filter: KafkaAclFilter): Promise<KafkaDescribeAclsResponse> {
    return this.adminApi.describeAcls(filter);
  }

  /** @internal */
  async describeClientQuotas(
    request: KafkaDescribeClientQuotasRequest,
  ): Promise<KafkaDescribeClientQuotasResponse> {
    return this.adminApi.describeClientQuotas(request);
  }

  /** @internal */
  async alterClientQuotas(request: KafkaAlterClientQuotasRequest): Promise<KafkaAlterClientQuotasResponse> {
    return this.adminApi.alterClientQuotas(request);
  }

  /** @internal */
  async createAcls(options: KafkaCreateAclsOptions): Promise<KafkaCreateAclsResponse> {
    return this.adminApi.createAcls(options);
  }

  /** @internal */
  async deleteAcls(options: KafkaDeleteAclsOptions): Promise<KafkaDeleteAclsResponse> {
    return this.adminApi.deleteAcls(options);
  }

  /** @internal */
  async updateFeatures(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse> {
    return this.adminApi.updateFeatures(options);
  }

  /** @internal */
  async describeUserScramCredentials(
    users?: readonly string[],
  ): Promise<KafkaDescribeUserScramCredentialsResponse> {
    return this.adminApi.describeUserScramCredentials(users);
  }

  /** @internal */
  async alterUserScramCredentials(
    options: KafkaAlterUserScramCredentialsOptions,
  ): Promise<KafkaAlterUserScramCredentialsResponse> {
    return this.adminApi.alterUserScramCredentials(options);
  }

  /** @internal */
  async createDelegationToken(
    request: KafkaCreateDelegationTokenRequest,
  ): Promise<KafkaCreateDelegationTokenResponse> {
    return this.adminApi.createDelegationToken(request);
  }

  /** @internal */
  async renewDelegationToken(
    request: KafkaRenewDelegationTokenRequest,
  ): Promise<KafkaRenewDelegationTokenResponse> {
    return this.adminApi.renewDelegationToken(request);
  }

  /** @internal */
  async expireDelegationToken(
    request: KafkaExpireDelegationTokenRequest,
  ): Promise<KafkaExpireDelegationTokenResponse> {
    return this.adminApi.expireDelegationToken(request);
  }

  /** @internal */
  async describeDelegationTokens(
    request: KafkaDescribeDelegationTokenRequest = { owners: null },
  ): Promise<KafkaDescribeDelegationTokenResponse> {
    return this.adminApi.describeDelegationTokens(request);
  }

  /** @internal */
  async listGroups(options: KafkaListGroupsOptions = {}): Promise<readonly KafkaListedGroup[]> {
    return this.adminApi.listGroups(options);
  }

  /** @internal */
  async consumerGroupHeartbeat(
    request: KafkaConsumerGroupHeartbeatRequest,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.adminApi.consumerGroupHeartbeat(request);
  }

  /** @internal */
  async shareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    return this.adminApi.shareGroupHeartbeat(request);
  }

  /** @internal */
  async streamsGroupHeartbeat(
    request: KafkaStreamsGroupHeartbeatRequest,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.adminApi.streamsGroupHeartbeat(request);
  }

  /** @internal */
  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    return this.adminApi.streamsGroupTopologyDescriptionUpdate(request);
  }

  /** @internal */
  async describeShareGroups(
    options: KafkaShareGroupDescribeRequest,
  ): Promise<readonly KafkaDescribedShareGroup[]> {
    return this.adminApi.describeShareGroups(options);
  }

  /** @internal */
  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    return this.adminApi.alterShareGroupOffsets(request);
  }

  /** @internal */
  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    return this.adminApi.deleteShareGroupOffsets(request);
  }

  /** @internal */
  async describeGroups(options: KafkaDescribeGroupsOptions): Promise<readonly KafkaDescribedGroup[]> {
    return this.adminApi.describeGroups(options);
  }

  /** @internal */
  async describeConsumerGroups(
    options: KafkaDescribeConsumerGroupsOptions,
  ): Promise<readonly KafkaDescribedConsumerGroup[]> {
    return this.adminApi.describeConsumerGroups(options);
  }

  /** @internal */
  async describeStreamsGroups(
    options: KafkaDescribeStreamsGroupsOptions,
  ): Promise<readonly KafkaStreamsGroupDescribedGroup[]> {
    return this.adminApi.describeStreamsGroups(options);
  }

  /** @internal */
  async deleteGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]> {
    return this.adminApi.deleteGroups(options);
  }

  /** @internal */
  async deleteOffsets(options: KafkaDeleteOffsetsOptions): Promise<KafkaOffsetDeleteResponse> {
    return this.adminApi.deleteOffsets(options);
  }

  /** @internal */
  async listConfigResources(
    request: KafkaListConfigResourcesRequest = {},
  ): Promise<KafkaListConfigResourcesResponse> {
    return this.adminApi.listConfigResources(request);
  }

  /** @internal */
  async getTelemetrySubscriptions(
    request: KafkaGetTelemetrySubscriptionsRequest,
  ): Promise<KafkaGetTelemetrySubscriptionsResponse> {
    return this.adminApi.getTelemetrySubscriptions(request);
  }

  /** @internal */
  async pushTelemetry(request: KafkaPushTelemetryRequest): Promise<KafkaPushTelemetryResponse> {
    return this.adminApi.pushTelemetry(request);
  }

  /** @internal */
  async describeConfigs(options: KafkaDescribeConfigsOptions): Promise<KafkaDescribeConfigsResponse> {
    return this.adminApi.describeConfigs(options);
  }

  /** @internal */
  async incrementalAlterConfigs(
    options: KafkaIncrementalAlterConfigsOptions,
  ): Promise<KafkaIncrementalAlterConfigsResponse> {
    return this.adminApi.incrementalAlterConfigs(options);
  }

  /** @internal */
  async alterConfigs(options: KafkaAlterConfigsOptions): Promise<KafkaAlterConfigsResponse> {
    return this.adminApi.alterConfigs(options);
  }
}
