import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProduceError } from '../dist/errors.js';
import { KafkaShareStateClient } from '../dist/broker/share-state-client.js';
import {
  decodeShareStateInitializeRequest,
  decodeShareStateSummaryRequest,
  encodeShareStateDeleteResponse,
  encodeShareStateInitializeResponse,
  encodeShareStateReadResponse,
  encodeShareStateSummaryResponse,
  encodeShareStateWriteResponse,
  deleteShareGroupStateApiKey,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  readShareGroupStateSummaryMaxVersion,
  writeShareGroupStateApiKey,
} from '../dist/protocol/share-state.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const secondTopicId = 'AgICAgICAgICAgICAgICAg';
const identity = { groupId: 'state-group', topicId, partition: 0 };
const localBroker = { nodeId: 1, host: '127.0.0.1', port: 9092 };
const remoteBroker = { nodeId: 2, host: '127.0.0.1', port: 9093 };

function makeClient(stateManager, resolve = () => ({ errorCode: 0, broker: localBroker })) {
  return new KafkaShareStateClient(
    1,
    { ...stateManager, findCoordinator: resolve },
    () => [localBroker, remoteBroker],
    () => remoteBroker,
    undefined,
    undefined,
  );
}

function shareStateSnapshot(overrides = {}) {
  return {
    stateEpoch: 3,
    leaderEpoch: 2,
    startOffset: 8n,
    deliveryCompleteCount: 1,
    stateBatches: [],
    ...overrides,
  };
}

test('share state client returns coordinator errors and performs local operations', async () => {
  const unavailable = makeClient({}, () => ({ errorCode: 15, broker: remoteBroker }));
  assert.equal((await unavailable.initializeState(identity, 1, 0n)).errorCode, 15);
  assert.deepEqual(await unavailable.initializeStates('state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]), [{ topicId, partition: 0, errorCode: 15 }]);
  assert.deepEqual(await unavailable.alterStates('state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]), [{ topicId, partition: 0, errorCode: 15 }]);
  assert.deepEqual(await unavailable.deleteStates('state-group', [{ topicId, partition: 0 }]), [
    { topicId, partition: 0, errorCode: 15 },
  ]);
  assert.equal((await unavailable.readStateSummary('state-group', [
    { topicId, partitions: [{ partition: 0, leaderEpoch: 1 }] },
  ])).results[0]?.partitions[0]?.errorCode, 15);
  assert.equal((await unavailable.readState(identity, 1)).errorCode, 15);
  assert.equal((await unavailable.writeState(identity, {
    partition: 0, stateEpoch: 1, leaderEpoch: 1, startOffset: 0n, deliveryCompleteCount: 0, stateBatches: [],
  })).errorCode, 15);
  assert.equal((await unavailable.deleteState(identity)).errorCode, 15);

  const state = shareStateSnapshot();
  const local = makeClient({
    initializeCoordinatorState: async () => 0,
    readCoordinatorState: async () => ({ errorCode: 0, state }),
    writeCoordinatorState: async () => 0,
    deleteCoordinatorState: async () => 0,
  });
  assert.equal((await local.initializeState(identity, 1, 0n)).errorCode, 0);
  assert.deepEqual(await local.readState(identity, 2), {
    partition: 0, errorCode: 0, errorMessage: null, stateEpoch: 3, startOffset: 8n, stateBatches: [],
  });
  assert.equal((await local.writeState(identity, {
    partition: 0, stateEpoch: 3, leaderEpoch: 2, startOffset: 8n, deliveryCompleteCount: 1, stateBatches: [],
  })).errorCode, 0);
  assert.equal((await local.deleteState(identity)).errorCode, 0);
  const summary = await local.readStateSummary('state-group', [
    { topicId, partitions: [{ partition: 0, leaderEpoch: 2 }] },
  ]);
  assert.deepEqual(summary.results[0]?.partitions[0], {
    partition: 0,
    errorCode: 0,
    errorMessage: null,
    stateEpoch: 3,
    leaderEpoch: 2,
    startOffset: 8n,
    deliveryCompleteCount: 1,
  });
});

test('share state client distinguishes existing, absent, and failed local coordinator state', async () => {
  const calls = new Map();
  const resolve = ({ partition }) => {
    const count = (calls.get(partition) ?? 0) + 1;
    calls.set(partition, count);
    if (partition === 0 && count === 2) {return { errorCode: 15, broker: remoteBroker };}
    return { errorCode: 0, broker: localBroker };
  };
  const client = makeClient({
    readCoordinatorState: async ({ partition }) => {
      if (partition === 0) {return { errorCode: 42 };}
      if (partition === 2) {return { errorCode: 19 };}
      if (partition === 9) {throw new Error('local state read failed');}
      return { errorCode: 0, state: shareStateSnapshot() };
    },
    initializeCoordinatorState: async () => 0,
  }, resolve);

  assert.deepEqual(await client.initializeStates('state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
    { topicId, partition: 1, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
    { topicId, partition: 2, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]), [
    { topicId, partition: 0, errorCode: 15 },
    { topicId, partition: 1, errorCode: 0 },
    { topicId, partition: 2, errorCode: 19 },
  ]);
  const failedSummary = await client.readStateSummary('state-group', [
    { topicId, partitions: [{ partition: 9, leaderEpoch: 1 }] },
  ]);
  assert.equal(failedSummary.results[0]?.partitions[0]?.errorCode, 15);
});

test('share state client maps local alter and delete exceptions to partition results', async () => {
  const stateManager = {
    initializeCoordinatorState: async ({ partition }) => {
      if (partition === 0) {throw new KafkaProduceError(73, 'fenced');}
      if (partition === 1) {throw new Error('local write failed');}
      return 0;
    },
    deleteCoordinatorState: async ({ partition }) => {
      if (partition === 0) {throw new KafkaProduceError(74, 'fenced');}
      if (partition === 1) {throw new Error('local delete failed');}
      return 0;
    },
  };
  const client = makeClient(stateManager);
  const partitions = [0, 1, 2].map((partition) => ({
    topicId,
    partition,
    leaderEpoch: 1,
    stateEpoch: 1,
    startOffset: 0n,
  }));

  assert.deepEqual(await client.alterStates('state-group', partitions), [
    { topicId, partition: 0, errorCode: 73 },
    { topicId, partition: 1, errorCode: 15 },
    { topicId, partition: 2, errorCode: 0 },
  ]);
  assert.deepEqual(await client.deleteStates('state-group', partitions.map(({ topicId: id, partition }) => ({
    topicId: id,
    partition,
  }))), [
    { topicId, partition: 0, errorCode: 74 },
    { topicId, partition: 1, errorCode: 15 },
    { topicId, partition: 2, errorCode: 0 },
  ]);
});

test('share state client fills omitted results from remote batch coordinator responses', async () => {
  const client = makeClient({}, () => ({ errorCode: 0, broker: remoteBroker }));
  let summaryCall = 0;
  const initializeCalls = [];
  client.request = async (_broker, apiKey, apiVersion, body) => {
    if (apiKey === readShareGroupStateSummaryApiKey) {
      const request = decodeShareStateSummaryRequest(apiVersion, body);
      summaryCall += 1;
      const partitions = request.topics.flatMap((topic) => topic.partitions.map((partition) => ({
        topicId: topic.topicId,
        partitions: [{
          partition: partition.partition,
          errorCode: summaryCall === 1 ? 42 : 0,
          errorMessage: null,
          stateEpoch: 2,
          leaderEpoch: partition.leaderEpoch,
          startOffset: 0n,
          deliveryCompleteCount: 0,
        }],
      })));
      return encodeShareStateSummaryResponse(readShareGroupStateSummaryMaxVersion, {
        results: summaryCall === 1 ? partitions : partitions.slice(0, 1),
      });
    }
    if (apiKey === deleteShareGroupStateApiKey) {
      return encodeShareStateDeleteResponse({
        results: [{ topicId, partitions: [{ partition: 0, errorCode: 0, errorMessage: null }] }],
      });
    }
    assert.equal(apiKey, initializeShareGroupStateApiKey);
    initializeCalls.push(decodeShareStateInitializeRequest(body));
    const request = initializeCalls.at(-1);
    return encodeShareStateInitializeResponse({
      results: request.topics.slice(0, 1).map((topic) => ({
        topicId: topic.topicId,
        partitions: [{ partition: topic.partitions[0].partition, errorCode: 0, errorMessage: null }],
      })),
    });
  };
  const partitions = [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 2, startOffset: 0n },
    { topicId, partition: 1, leaderEpoch: 1, stateEpoch: 2, startOffset: 0n },
    { topicId: secondTopicId, partition: 0, leaderEpoch: 1, stateEpoch: 2, startOffset: 0n },
  ];

  assert.deepEqual(await client.initializeStates('state-group', partitions), [
    { topicId, partition: 0, errorCode: 0 },
    { topicId, partition: 1, errorCode: 15 },
    { topicId: secondTopicId, partition: 0, errorCode: 15 },
  ]);
  assert.equal(initializeCalls[0]?.topics.length, 2);
  const summary = await client.readStateSummary('state-group', [{
    topicId,
    partitions: [{ partition: 0, leaderEpoch: 1 }, { partition: 1, leaderEpoch: 1 }],
  }]);
  assert.deepEqual(summary.results[0]?.partitions.map(({ errorCode }) => errorCode), [0, 15]);
  assert.deepEqual(await client.alterStates('state-group', partitions), [
    { topicId, partition: 0, errorCode: 0 },
    { topicId, partition: 1, errorCode: 15 },
    { topicId: secondTopicId, partition: 0, errorCode: 15 },
  ]);
  assert.deepEqual(await client.deleteStates('state-group', partitions), [
    { topicId, partition: 0, errorCode: 0 },
    { topicId, partition: 1, errorCode: 15 },
    { topicId: secondTopicId, partition: 0, errorCode: 15 },
  ]);
});

test('share state client maps remote batch failures and rejects omitted single partition results', async () => {
  const client = makeClient({}, () => ({ errorCode: 0, broker: remoteBroker }));
  let summaryRequests = 0;
  client.request = async (_broker, apiKey, apiVersion, body) => {
    if (apiKey === readShareGroupStateSummaryApiKey) {
      summaryRequests += 1;
      if (summaryRequests > 1) {throw new Error('remote summary coordinator unavailable');}
      const request = decodeShareStateSummaryRequest(apiVersion, body);
      return encodeShareStateSummaryResponse(readShareGroupStateSummaryMaxVersion, {
        results: request.topics.map((topic) => ({
          topicId: topic.topicId,
          partitions: topic.partitions.map(({ partition, leaderEpoch }) => ({
            partition,
            errorCode: 42,
            errorMessage: null,
            stateEpoch: -1,
            leaderEpoch,
            startOffset: -1n,
            deliveryCompleteCount: -1,
          })),
        })),
      });
    }
    throw new Error(`remote coordinator failed for API ${apiKey}`);
  };

  const initialization = await client.initializeStates('state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]);
  assert.deepEqual(initialization, [{ topicId, partition: 0, errorCode: 15 }]);
  assert.deepEqual(await client.alterStates('state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]), [{ topicId, partition: 0, errorCode: 15 }]);
  assert.deepEqual(await client.deleteStates('state-group', [{ topicId, partition: 0 }]), [
    { topicId, partition: 0, errorCode: 15 },
  ]);
  const summary = await client.readStateSummary('state-group', [
    { topicId, partitions: [{ partition: 0, leaderEpoch: 1 }] },
  ]);
  assert.equal(summary.results[0]?.partitions[0]?.errorCode, 15);

  client.request = async (_broker, apiKey) => {
    if (apiKey === readShareGroupStateApiKey) {return encodeShareStateReadResponse({ results: [] });}
    if (apiKey === writeShareGroupStateApiKey) {return encodeShareStateWriteResponse({ results: [] });}
    if (apiKey === deleteShareGroupStateApiKey) {return encodeShareStateDeleteResponse({ results: [] });}
    return encodeShareStateInitializeResponse({ results: [] });
  };
  await assert.rejects(client.initializeState(identity, 1, 0n), /omitted partition/u);
  await assert.rejects(client.readState(identity, 1), /omitted partition/u);
  await assert.rejects(client.writeState(identity, {
    partition: 0,
    stateEpoch: 1,
    leaderEpoch: 1,
    startOffset: 0n,
    deliveryCompleteCount: 0,
    stateBatches: [],
  }), /omitted partition/u);
  await assert.rejects(client.deleteState(identity), /omitted partition/u);
});
