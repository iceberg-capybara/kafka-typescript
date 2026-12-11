import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaAdminApi } from '../dist/client/kafka-admin-api.js';
import {
  decodeListOffsetsRequest,
  encodeListOffsetsResponse,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTimestamp,
} from '../dist/protocol/list-offsets.js';

test('admin fetches low and high offsets for every topic partition', async () => {
  const timestamps = [];
  const metadata = {
    brokers: [{ nodeId: 1, host: 'broker-a', port: 9092 }],
    topics: [{
      name: 'orders',
      errorCode: 0,
      partitions: [0, 1].map((partitionIndex) => ({
        partitionIndex,
        errorCode: 0,
        leaderId: 1,
        leaderEpoch: 4,
      })),
    }],
  };
  const admin = new KafkaAdminApi({
    requestTimeoutMs: 1_000,
    async fetchMetadata(topics) {
      assert.deepEqual(topics, ['orders']);
      return metadata;
    },
    produceError(code, topic, partition) {
      return new Error(`Kafka error ${code} for ${topic}/${partition ?? ''}`);
    },
    async requestBrokerWithVersion(_broker, apiKey, _versions, bodyForVersion) {
      assert.equal(apiKey, 2);
      const apiVersion = 1;
      const request = decodeListOffsetsRequest(apiVersion, bodyForVersion(apiVersion));
      const partitions = request.topics[0].partitions;
      const timestamp = partitions[0].timestamp;
      assert.ok(partitions.every((partition) => partition.timestamp === timestamp));
      timestamps.push(timestamp);
      const offsets = timestamp === listOffsetsEarliestTimestamp
        ? new Map([[0, 5n], [1, 8n]])
        : new Map([[0, 20n], [1, 31n]]);
      return {
        apiVersion,
        response: {
          body: encodeListOffsetsResponse(apiVersion, {
            throttleTimeMs: 0,
            topics: [{
              name: 'orders',
              partitions: partitions.map(({ partitionIndex }) => ({
                partitionIndex,
                errorCode: 0,
                timestamp: 0n,
                offset: offsets.get(partitionIndex),
              })),
            }],
          }),
        },
      };
    },
  });

  assert.deepEqual(await admin.fetchOffsetBounds('orders'), [
    { partition: 0, low: 5n, high: 20n },
    { partition: 1, low: 8n, high: 31n },
  ]);
  assert.deepEqual(timestamps.sort((left, right) => left < right ? -1 : 1), [
    listOffsetsEarliestTimestamp,
    listOffsetsLatestTimestamp,
  ]);
});
