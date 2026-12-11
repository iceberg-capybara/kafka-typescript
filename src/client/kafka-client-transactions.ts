import { concurrentTransactions, kafkaErrorNames as brokerErrorNames } from '../protocol/error-codes.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { negotiateApiVersion } from '../protocol/api-versions.js';
import { decodeDescribeTransactionsResponse, describeTransactionsApiKey, describeTransactionsMaxVersion, describeTransactionsMinVersion, encodeDescribeTransactionsRequest, type KafkaDescribeTransactionsResponse } from '../protocol/transaction-admin.js';
import { decodeAddOffsetsToTxnResponse, decodeAddPartitionsToTxnResponse, decodeEndTxnResponse, decodeTxnOffsetCommitResponse, encodeAddOffsetsToTxnRequest, encodeAddPartitionsToTxnRequest, encodeEndTxnRequest, encodeTxnOffsetCommitRequest, addOffsetsToTxnApiKey, addOffsetsToTxnApiMaxVersion, addPartitionsToTxnApiKey, addPartitionsToTxnApiMaxVersion, endTxnApiKey, endTxnApiMaxVersion, txnOffsetCommitApiKey, txnOffsetCommitApiMaxVersion, type KafkaTxnOffsetCommitTopic, type KafkaTxnOffsetCommitTopicV0 } from '../protocol/transaction.js';
import { decodeFindCoordinatorResponseV1, encodeFindCoordinatorRequestV1, findCoordinatorApiKey, type KafkaCoordinator } from '../protocol/consumer.js';
import { type KafkaResponse } from '../network/kafka-connection.js';
import { emptyTransactionDescription, groupTransactionalOffsetTopics, initialCoordinatorRetryBackoffMs, maxCoordinatorRetryBackoffMs, minimumTxnOffsetCommitVersion, throwOnTransactionalOffsetError, validateTransactionalGroupMetadata } from './kafka-client-shared.js';
import type { KafkaDescribeTransactionsOptions, KafkaTransactionalGroupMetadata, KafkaTransactionalOffset } from './kafka-client-shared.js';
import { KafkaClientAdmin } from './kafka-client-admin.js';

export abstract class KafkaClientTransactions extends KafkaClientAdmin {
  /** @internal */
  async describeTransactions(
    request: KafkaDescribeTransactionsOptions,
  ): Promise<KafkaDescribeTransactionsResponse> {
    const results = await Promise.all(request.transactionalIds.map(async (transactionalId) => {
      if (transactionalId.length === 0) {
        return {
          throttleTimeMs: 0,
          state: emptyTransactionDescription(transactionalId, 42),
        };
      }
      try {
        const { response } = await this.requestTransactionCoordinator(
          transactionalId,
          describeTransactionsApiKey,
          { minimum: describeTransactionsMinVersion, maximum: describeTransactionsMaxVersion },
          () => encodeDescribeTransactionsRequest({ transactionalIds: [transactionalId] }),
          (body) => decodeDescribeTransactionsResponse(body).transactionStates[0]?.errorCode ?? 0,
        );
        const decoded = decodeDescribeTransactionsResponse(response.body);
        const state = decoded.transactionStates.find((candidate) => candidate.transactionalId === transactionalId);
        if (!state) {
          throw new KafkaProtocolError(`DescribeTransactions response omitted ${transactionalId}`);
        }
        return { throttleTimeMs: decoded.throttleTimeMs, state };
      } catch (cause) {
        if (!(cause instanceof KafkaBrokerError)) {
          throw cause;
        }
        return {
          throttleTimeMs: 0,
          state: emptyTransactionDescription(transactionalId, cause.errorCode),
        };
      }
    }));
    return {
      throttleTimeMs: results.reduce((maximum, result) => Math.max(maximum, result.throttleTimeMs), 0),
      transactionStates: results.map(({ state }) => state),
    };
  }

  beginTransaction(): void {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    if (this.transactionActive) {
      throw new KafkaProtocolError('A Kafka transaction is already active');
    }
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionActive = true;
    this.transactionProducerIdentity = this.producerId === undefined
      ? undefined
      : { producerId: this.producerId, producerEpoch: this.producerEpoch };
  }

  sendOffsetsToTransaction(
    groupId: string,
    offsets: readonly KafkaTransactionalOffset[],
    groupMetadata?: KafkaTransactionalGroupMetadata,
  ): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    if (!this.transactionActive) {
      throw new KafkaProtocolError('Begin a Kafka transaction before sending offsets');
    }
    if (!groupId || offsets.length === 0) {
      throw new KafkaProtocolError('Transactional offset commit requires a group ID and at least one offset');
    }
    validateTransactionalGroupMetadata(groupMetadata);
    const topics = groupTransactionalOffsetTopics(offsets);
    void this.flushPendingBufferedProduceBatch().catch(() => undefined);
    const operation = this.idempotentSendTail.then(() =>
      this.sendTransactionalOffsetsInQueue(groupId, topics, groupMetadata, offsets));
    this.idempotentSendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  protected async sendTransactionalOffsetsInQueue(
    groupId: string,
    topics: readonly KafkaTxnOffsetCommitTopicV0[],
    groupMetadata: KafkaTransactionalGroupMetadata | undefined,
    offsets: readonly KafkaTransactionalOffset[],
  ): Promise<void> {
    if (!this.transactionActive) {
      throw new KafkaProtocolError('No Kafka transaction is active');
    }
    if (this.transactionFailure) {
      throw this.transactionFailure;
    }
    try {
      await this.ensureProducerIdentity();
      const transactionalId = this.transactionalId;
      if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
        throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
      }
      const producerId = this.producerId;
      const producerEpoch = this.producerEpoch;
      await this.addOffsetsToTransaction(transactionalId, groupId, producerId, producerEpoch);
      const groupCoordinator = await this.findBootstrapGroupCoordinator(groupId);
      const minimumVersion = minimumTxnOffsetCommitVersion(groupMetadata, offsets);
      const apiVersion = negotiateApiVersion(this.apiVersionList, txnOffsetCommitApiKey, {
        minimum: minimumVersion,
        maximum: txnOffsetCommitApiMaxVersion,
      });
      const { topics: commitTopics, topicNamesById } = await this.transactionOffsetCommitTopics(topics, apiVersion);
      await this.commitTransactionalOffsets(
        groupCoordinator,
        transactionalId,
        groupId,
        groupMetadata,
        apiVersion,
        commitTopics,
        topicNamesById,
        producerId,
        producerEpoch,
      );
    } catch (cause) {
      this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
      throw cause;
    }
  }

  protected async addOffsetsToTransaction(
    transactionalId: string,
    groupId: string,
    producerId: bigint,
    producerEpoch: number,
  ): Promise<void> {
    const apiVersion = negotiateApiVersion(this.apiVersionList, addOffsetsToTxnApiKey, {
      minimum: 0,
      maximum: addOffsetsToTxnApiMaxVersion,
    });
    const { response } = await this.requestTransactionCoordinator(
      transactionalId,
      addOffsetsToTxnApiKey,
      { minimum: apiVersion, maximum: apiVersion },
      (version) => encodeAddOffsetsToTxnRequest(version, {
        transactionalId,
        producerId,
        producerEpoch,
        groupId,
      }),
      (body, version) => decodeAddOffsetsToTxnResponse(version, body).errorCode,
    );
    const result = decodeAddOffsetsToTxnResponse(apiVersion, response.body);
    throwOnTransactionalOffsetError(result.errorCode, 'Kafka AddOffsetsToTxn failed');
  }

  protected async findBootstrapGroupCoordinator(groupId: string): Promise<KafkaCoordinator> {
    const response = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(groupId, 0),
    );
    const result = decodeFindCoordinatorResponseV1(response.body);
    throwOnTransactionalOffsetError(result.errorCode, 'Kafka group coordinator lookup failed');
    return result.coordinator;
  }

  protected async transactionOffsetCommitTopics(
    topics: readonly KafkaTxnOffsetCommitTopicV0[],
    apiVersion: number,
  ): Promise<{
    readonly topics: readonly KafkaTxnOffsetCommitTopic[];
    readonly topicNamesById: ReadonlyMap<string, string>;
  }> {
    const topicNamesById = new Map<string, string>();
    if (apiVersion < 6) {
      return { topics, topicNamesById };
    }
    const metadata = await this.fetchMetadata(topics.map(({ name }) => name));
    const metadataByName = new Map(metadata.topics
      .filter((topic) => topic.name !== null)
      .map((topic) => [topic.name!, topic]));
    const transactionTopics = topics.map(({ name, partitions }) => {
      const topicMetadata = metadataByName.get(name);
      if (topicMetadata?.errorCode) {
        throwOnTransactionalOffsetError(
          topicMetadata.errorCode,
          `Kafka Metadata failed for transactional offset topic ${name}`,
        );
      }
      const topicId = topicMetadata?.topicId;
      if (!topicId || topicId === 'AAAAAAAAAAAAAAAAAAAAAA') {
        throw new KafkaProtocolError(`Kafka Metadata omitted a valid topic ID for transactional offset topic ${name}`);
      }
      topicNamesById.set(topicId, name);
      return { topicId, partitions };
    });
    return { topics: transactionTopics, topicNamesById };
  }

  protected async commitTransactionalOffsets(
    coordinator: KafkaCoordinator,
    transactionalId: string,
    groupId: string,
    groupMetadata: KafkaTransactionalGroupMetadata | undefined,
    apiVersion: number,
    topics: readonly KafkaTxnOffsetCommitTopic[],
    topicNamesById: ReadonlyMap<string, string>,
    producerId: bigint,
    producerEpoch: number,
  ): Promise<void> {
    const response = await this.requestBroker(
      coordinator,
      txnOffsetCommitApiKey,
      { minimum: apiVersion, maximum: apiVersion },
      encodeTxnOffsetCommitRequest(apiVersion, {
        transactionalId,
        groupId,
        producerId,
        producerEpoch,
        ...(groupMetadata === undefined ? {} : {
          generationIdOrMemberEpoch: groupMetadata.generationIdOrMemberEpoch,
          memberId: groupMetadata.memberId,
          groupInstanceId: groupMetadata.groupInstanceId ?? null,
        }),
        topics,
      }),
    );
    const result = decodeTxnOffsetCommitResponse(apiVersion, response.body);
    for (const topic of result.topics) {
      const failed = topic.partitions.find((partition) => partition.errorCode !== 0);
      if (failed) {
        const topicName = 'name' in topic ? topic.name : topicNamesById.get(topic.topicId) ?? topic.topicId;
        const errorName = brokerErrorNames.get(failed.errorCode) ?? `Kafka error ${failed.errorCode}`;
        throw new KafkaBrokerError(
          failed.errorCode,
          `Kafka TxnOffsetCommit failed for ${topicName} partition ${failed.partitionIndex}: ${errorName}`,
          { topic: topicName, partition: failed.partitionIndex },
        );
      }
    }
  }

  commitTransaction(): Promise<void> {
    return this.endTransaction(true);
  }

  abortTransaction(): Promise<void> {
    return this.endTransaction(false);
  }

  protected async endTransaction(committed: boolean): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    const transactionalId = this.transactionalId;
    if (!this.transactionActive) {
      throw new KafkaProtocolError('No Kafka transaction is active');
    }
    await this.flushPendingBufferedProduceBatch().catch(() => undefined);
    await this.idempotentSendTail;
    if (committed && this.transactionFailure) {
      throw this.transactionFailure;
    }
    if (committed && this.producerId === undefined && this.transactionProducerIdentity !== undefined) {
      throw this.transactionFailure ?? new KafkaProtocolError(
        'Cannot commit a Kafka transaction after its producer identity was reset; abort the transaction',
      );
    }
    let transactionProducerIdentity = this.transactionProducerIdentity;
    if (transactionProducerIdentity === undefined) {
      await this.ensureProducerIdentity();
      if (this.producerId === undefined) {
        throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
      }
      transactionProducerIdentity = { producerId: this.producerId, producerEpoch: this.producerEpoch };
      this.transactionProducerIdentity = transactionProducerIdentity;
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, endTxnApiKey, {
      minimum: 0,
      maximum: endTxnApiMaxVersion,
    });
    const { response } = await this.requestTransactionCoordinator(
      transactionalId,
      endTxnApiKey,
      { minimum: apiVersion, maximum: apiVersion },
      (requestApiVersion) => encodeEndTxnRequest(requestApiVersion, {
        transactionalId,
        producerId: transactionProducerIdentity.producerId,
        producerEpoch: transactionProducerIdentity.producerEpoch,
        committed,
      }),
      (body, responseApiVersion) => decodeEndTxnResponse(responseApiVersion, body).errorCode,
    );
    const result = decodeEndTxnResponse(apiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka EndTxn failed: ${errorName}`);
    }
    if (apiVersion >= 5) {
      const identityChanged = this.producerId !== result.producerId || this.producerEpoch !== result.producerEpoch;
      this.producerId = result.producerId;
      this.producerEpoch = result.producerEpoch;
      if (identityChanged) {
        this.producerSequences.clear();
      }
    }
    this.transactionActive = false;
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionProducerIdentity = undefined;
  }

  protected async findTransactionCoordinator(forceRefresh = false): Promise<KafkaCoordinator> {
    return this.lookupTransactionCoordinator(this.transactionalId, forceRefresh);
  }

  protected async lookupTransactionCoordinator(
    transactionalId: string | undefined,
    forceRefresh = false,
    timeoutMs = this.requestTimeoutMs,
  ): Promise<KafkaCoordinator> {
    const canUseCache = transactionalId !== undefined && transactionalId === this.transactionalId;
    if (forceRefresh && canUseCache) {
      this.refreshTransactionCoordinator(transactionalId);
    }
    if (canUseCache && this.transactionCoordinator) {
      return this.transactionCoordinator;
    }
    if (transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    const response = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(transactionalId, 1),
      { timeoutMs },
    );
    const result = decodeFindCoordinatorResponseV1(response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka transaction coordinator lookup failed: ${errorName}`);
    }
    if (canUseCache) {
      this.transactionCoordinator = result.coordinator;
    }
    return result.coordinator;
  }

  protected override async requestTransactionCoordinator(
    transactionalId: string,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    coordinatorErrorCode: (body: Uint8Array, apiVersion: number) => number,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
    retryableResponseError?: (errorCode: number) => boolean,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    let lastRetryableError: KafkaBrokerError | undefined;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      const remainingTimeoutMs = Math.max(1, Math.floor(deliveryDeadlineMs - Date.now()));
      let coordinator: KafkaCoordinator;
      try {
        coordinator = await this.lookupTransactionCoordinator(
          transactionalId,
          false,
          Math.min(this.requestTimeoutMs, remainingTimeoutMs),
        );
      } catch (cause) {
        if (!(cause instanceof KafkaBrokerError) || !this.isTransactionCoordinatorError(cause.errorCode)) {
          throw cause;
        }
        lastRetryableError = cause;
        await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
        continue;
      }
      const response = await this.requestBroker(
        coordinator,
        apiKey,
        { minimum: apiVersion, maximum: apiVersion },
        bodyForVersion(apiVersion),
        { timeoutMs: Math.min(this.requestTimeoutMs, remainingTimeoutMs) },
      );
      const errorCode = coordinatorErrorCode(response.body, apiVersion);
      const isCoordinatorError = this.isTransactionCoordinatorError(errorCode);
      if (!isCoordinatorError && retryableResponseError?.(errorCode) !== true) {
        return { response, apiVersion };
      }
      lastRetryableError = new KafkaBrokerError(errorCode,
        `Kafka transaction coordinator returned ${brokerErrorNames.get(errorCode) ?? `error ${errorCode}`}`);
      if (isCoordinatorError) {
        this.refreshTransactionCoordinator(transactionalId);
      }
      await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
    }
    throw lastRetryableError ?? new KafkaTransportError('Kafka transaction coordinator delivery deadline expired');
  }

  protected async waitForCoordinatorRetry(attempt: number, deliveryDeadlineMs: number): Promise<void> {
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      return;
    }
    const backoffMs = Math.min(
      maxCoordinatorRetryBackoffMs,
      initialCoordinatorRetryBackoffMs * 2 ** Math.min(attempt, 6),
    );
    await new Promise((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs)));
  }

  protected isTransactionCoordinatorError(errorCode: number): boolean {
    return errorCode === 14 || errorCode === 15 || errorCode === 16;
  }

  protected refreshTransactionCoordinator(transactionalId?: string): void {
    if (transactionalId === undefined || transactionalId === this.transactionalId) {
      this.transactionCoordinator = undefined;
    }
  }

  protected override async addTransactionalPartition(
    topic: string,
    partition: number,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
  ): Promise<void> {
    const key = JSON.stringify([topic, partition]);
    if (this.transactionPartitions.has(key)) {
      return;
    }
    const transactionalId = this.transactionalId;
    if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
      throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
    }
    const producerId = this.producerId;
    const producerEpoch = this.producerEpoch;
    const apiVersion = negotiateApiVersion(this.apiVersionList, addPartitionsToTxnApiKey, {
      minimum: 0,
      maximum: addPartitionsToTxnApiMaxVersion,
    });
    const { response } = await this.requestTransactionCoordinator(
      transactionalId,
      addPartitionsToTxnApiKey,
      { minimum: apiVersion, maximum: apiVersion },
      (requestApiVersion) => encodeAddPartitionsToTxnRequest(requestApiVersion, {
        transactionalId,
        producerId,
        producerEpoch,
        topics: [{ name: topic, partitions: [partition] }],
      }),
      (body, responseApiVersion) => decodeAddPartitionsToTxnResponse(responseApiVersion, body).topics
        .find((entry) => entry.name === topic)?.partitions
        .find((entry) => entry.partitionIndex === partition)?.errorCode ?? 0,
      deliveryDeadlineMs,
      (errorCode) => errorCode === concurrentTransactions,
    );
    const result = decodeAddPartitionsToTxnResponse(apiVersion, response.body);
    const partitionResult = result.topics
      .find((entry) => entry.name === topic)?.partitions
      .find((entry) => entry.partitionIndex === partition);
    if (!partitionResult) {
      throw new KafkaProtocolError(`AddPartitionsToTxn response omitted ${topic} partition ${partition}`);
    }
    if (partitionResult.errorCode !== 0) {
      throw this.produceError(partitionResult.errorCode, topic, partition);
    }
    this.transactionPartitions.add(key);
  }
}
