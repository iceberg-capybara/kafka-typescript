import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

async function reservePorts(count) {
  const listeners = Array.from({ length: count }, () => createServer());
  try {
    const ports = await Promise.all(listeners.map(async (listener) => {
      await new Promise((resolve, reject) => {
        listener.once('error', reject);
        listener.listen(0, '127.0.0.1', resolve);
      });
      const address = listener.address();
      assert.ok(address && typeof address !== 'string');
      return address.port;
    }));
    return ports;
  } finally {
    await Promise.all(listeners.map(async (listener) => {
      if (listener.listening) {
        await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
      }
    }));
  }
}

async function waitForValue(read, description, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = read();
    if (value !== undefined && value !== null) {
      return value;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('three brokers replicate acks=all writes and reassign a stopped leader', {
  timeout: 180_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-multi-broker-'));
  const ports = await reservePorts(6);
  const nodes = [1, 2, 3].map((nodeId, index) => ({
    nodeId,
    directory: join(root, String(nodeId)),
    brokerPort: ports[index * 2],
    controllerPort: ports[index * 2 + 1],
    directoryId: generateKafkaUuid(),
  }));
  const voters = nodes.map(({ nodeId, controllerPort, directoryId }) => ({
    nodeId,
    directoryId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  }));
  const brokerAddresses = nodes.map(({ nodeId, brokerPort }) => ({
    nodeId,
    host: '127.0.0.1',
    port: brokerPort,
  }));
  const clusterId = generateKafkaUuid();
  const servers = [];
  const client = new KafkaClient({
    brokers: nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
  });
  const transactionalClient = new KafkaClient({
    brokers: nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
    transactionalId: `multi-broker-${randomUUID().replaceAll('-', '')}`,
  });

  t.after(async () => {
    client.disconnect();
    transactionalClient.disconnect();
    await Promise.all(servers.map((server) => server.close().catch(() => undefined)));
    await rm(root, { recursive: true, force: true });
  });

  for (const node of nodes) {
    await formatKafkaStorage({
      logDirectory: node.directory,
      clusterId,
      nodeId: node.nodeId,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: node.controllerPort },
      controllerVoters: voters,
    });
    servers.push(new KafkaBrokerServer({
      nodeId: node.nodeId,
      host: '127.0.0.1',
      controllerBindHost: '127.0.0.1',
      port: node.brokerPort,
      logDirectory: node.directory,
      brokers: brokerAddresses,
      minInSyncReplicas: 2,
    }));
  }

  await Promise.all(servers.slice(0, 2).map((server) => server.start()));
  await servers[2].start();

  const topic = `replicated-${randomUUID().replaceAll('-', '')}`;
  const created = await client.createTopics({
    topics: [{ name: topic, numPartitions: 1, replicationFactor: 3 }],
    timeoutMs: 30_000,
  });
  assert.equal(created.topics[0]?.errorCode, 0);

  const initialPartition = await waitForValue(() => {
    const states = servers.map((server) => ({
      metadata: server.logManager?.getTopicPartitionMetadata(topic)[0],
      localLog: server.logManager?.getTopic(topic)?.[0],
    }));
    const leaderId = states[0]?.metadata?.leaderId;
    return leaderId !== undefined && leaderId >= 0 && states.every(({ metadata, localLog }) =>
      metadata?.leaderId === leaderId && metadata.isr.length === 3 && localLog !== undefined)
      ? states[0]?.metadata
      : undefined;
  }, 'all three replicas to open', 60_000).catch((cause) => {
    const state = servers.map((server, index) => ({
      nodeId: nodes[index]?.nodeId,
      controllerLeaderId: server.controller?.leaderId,
      controllerEpoch: server.controller?.epoch,
      hasCurrentMetadataLeader: server.controller?.hasCurrentMetadataLeader,
      metadataLogHighWatermark: server.logManager?.metadataLogHighWatermark.toString(),
      metadataLogEndOffset: server.logManager?.metadataLogEndOffset.toString(),
      partition: server.logManager?.getTopicPartitionMetadata(topic)[0],
      hasLocalLog: server.logManager?.getTopic(topic)?.[0] !== undefined,
    }));
    throw new Error(`${cause.message}; broker state=${JSON.stringify(state)}`, { cause });
  });

  const produced = await client.send({
    topic,
    messages: [{ key: 'replication-check', value: 'present-on-all-three-brokers' }],
    acks: -1,
    timeoutMs: 30_000,
  });
  assert.deepEqual(produced.map(({ partition, baseOffset }) => [partition, baseOffset]), [[0, 0n]]);

  const replicas = servers.map((server, index) => {
    const log = server.logManager?.getTopic(topic)?.[0];
    return {
      nodeId: nodes[index].nodeId,
      leaderId: server.logManager?.getTopicPartitionMetadata(topic)?.[0]?.leaderId,
      logEndOffset: log?.logEndOffset,
      highWatermark: log?.highWatermark,
    };
  });
  assert.deepEqual(replicas.map(({ nodeId, logEndOffset }) => [nodeId, logEndOffset]), [
    [1, 1n], [2, 1n], [3, 1n],
  ]);
  const partitionLeader = replicas.find(({ nodeId, leaderId }) => nodeId === leaderId);
  assert.ok(partitionLeader);
  const partitionLeaderId = partitionLeader.nodeId;
  assert.equal(partitionLeaderId, initialPartition.leaderId);
  assert.equal(partitionLeader.highWatermark, 1n);

  const transactionTopic = `transactional-${randomUUID().replaceAll('-', '')}`;
  const transactionTopicCreated = await client.createTopics({
    topics: [{ name: transactionTopic, numPartitions: 3, replicationFactor: 3 }],
    timeoutMs: 30_000,
  });
  assert.equal(transactionTopicCreated.topics[0]?.errorCode, 0);
  await client.fetchMetadata([transactionTopic]);
  await waitForValue(() => {
    const metadata = servers[0]?.logManager?.getTopicPartitionMetadata(transactionTopic);
    const everyReplicaReady = servers.every((server) => {
      const localLogs = server.logManager?.getTopic(transactionTopic);
      return localLogs?.length === 3 && localLogs.every((log) => log !== undefined);
    });
    return metadata?.length === 3 && new Set(metadata.map(({ leaderId }) => leaderId)).size === 3 &&
      metadata.every(({ isr }) => isr.length === 3) && everyReplicaReady
      ? metadata
      : undefined;
  }, 'transaction partitions to have leaders on three brokers and open replicas', 60_000);
  const transactionProgressCoordinator = servers[0].findGroupCoordinator('transactional-progress');
  const visibilityCoordinator = servers[0].findGroupCoordinator('transactional-visibility');
  assert.equal(transactionProgressCoordinator.errorCode, 0);
  assert.equal(visibilityCoordinator.errorCode, 0);
  assert.notEqual(transactionProgressCoordinator.broker.nodeId, visibilityCoordinator.broker.nodeId);

  await transactionalClient.connect();
  transactionalClient.beginTransaction();
  await transactionalClient.send({
    topic: transactionTopic,
    messages: [
      { key: 'committed-zero', value: 'visible-zero', partition: 0 },
      { key: 'committed-one', value: 'visible-one', partition: 1 },
    ],
    acks: -1,
    timeoutMs: 30_000,
  });
  await transactionalClient.sendOffsetsToTransaction('transactional-progress', [{
    topic: transactionTopic,
    partition: 0,
    offset: 1n,
  }]);
  await transactionalClient.commitTransaction();

  transactionalClient.beginTransaction();
  await transactionalClient.send({
    topic: transactionTopic,
    messages: [{ key: 'aborted-two', value: 'hidden-two', partition: 2 }],
    acks: -1,
    timeoutMs: 30_000,
  });
  await transactionalClient.abortTransaction();

  await waitForValue(() => {
    const replicas = servers.map((server) => server.logManager?.getTopic(transactionTopic));
    return replicas.every((partitions) => partitions?.length === 3 &&
      partitions.every((log) => log?.logEndOffset === 2n && log.highWatermark === 2n))
      ? replicas
      : undefined;
  }, 'committed and aborted transaction markers to reach all replicas', 60_000);

  const offsetConsumer = client.consumer({
    groupId: 'transactional-progress',
    groupProtocol: 'consumer',
    autoOffsetReset: 'earliest',
    isolationLevel: 'read_committed',
  });
  offsetConsumer.subscribe([transactionTopic]);
  const afterTransactionalOffset = await offsetConsumer.poll();
  assert.deepEqual(afterTransactionalOffset.map(({ partition, value }) => ({
    partition,
    value: Buffer.from(value ?? []).toString('utf8'),
  })).sort((left, right) => left.partition - right.partition), [
    { partition: 1, value: 'visible-one' },
  ]);
  await offsetConsumer.close();

  const committedConsumer = client.consumer({
    groupId: 'transactional-visibility',
    groupProtocol: 'consumer',
    autoOffsetReset: 'earliest',
    isolationLevel: 'read_committed',
  });
  committedConsumer.subscribe([transactionTopic]);
  const committedRecords = await committedConsumer.poll();
  assert.deepEqual(committedRecords.map(({ partition, value }) => ({
    partition,
    value: Buffer.from(value ?? []).toString('utf8'),
  })).sort((left, right) => left.partition - right.partition), [
    { partition: 0, value: 'visible-zero' },
    { partition: 1, value: 'visible-one' },
  ]);
  await committedConsumer.close();

  const stoppedServerIndex = nodes.findIndex(({ nodeId }) => nodeId === partitionLeaderId);
  const stoppedServer = servers[stoppedServerIndex];
  assert.ok(stoppedServer);
  await stoppedServer.close();

  const activeNodes = nodes.filter(({ nodeId }) => nodeId !== partitionLeaderId);
  const activeServers = servers.filter((_server, index) => index !== stoppedServerIndex);
  const movedMetadata = await waitForValue(() => {
    for (const server of activeServers) {
      const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
      if (partition && partition.leaderId >= 0 && partition.leaderId !== partitionLeaderId &&
        partition.isr.length === 2 && !partition.isr.includes(partitionLeaderId)) {
        return partition;
      }
    }
    return undefined;
  }, 'partition leadership to move to a surviving broker').catch((cause) => {
    const diagnostic = servers.map((server, index) => {
      const controller = server.controller;
      const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
      const registration = server.logManager?.getBrokerRegistration(partitionLeaderId);
      return {
        nodeId: nodes[index]?.nodeId,
        controllerLeaderId: controller?.leaderId,
        controllerStopped: controller?.stopped,
        hasCurrentMetadataLeader: controller?.hasCurrentMetadataLeader,
        partitionLeadershipTask: Boolean(controller?.partitionLeadershipTask),
        partitionLeadershipTimer: Boolean(controller?.partitionLeadershipTimer),
        voterContactAgesMs: controller?.voterLastContactAt
          ? [...controller.voterLastContactAt].map(([nodeId, at]) => [nodeId, Date.now() - at])
          : [],
        replicaFetchOffsets: controller?.replicaFetchOffsets
          ? [...controller.replicaFetchOffsets].map(([nodeId, offset]) => [nodeId, offset.toString()])
          : [],
        metadataLogEndOffset: server.logManager?.metadataLogEndOffset.toString(),
        metadataLogHighWatermark: server.logManager?.metadataLogHighWatermark.toString(),
        partition,
        stoppedBroker: registration && {
          fenced: registration.fenced,
          inControlledShutdown: registration.inControlledShutdown,
        },
      };
    });
    throw new Error(`${cause.message}; diagnostic=${JSON.stringify(diagnostic)}`, { cause });
  });
  assert.ok(activeNodes.some(({ nodeId }) => nodeId === movedMetadata.leaderId));

  const failedOverProduce = await client.send({
    topic,
    messages: [{ key: 'failover-check', value: 'written-after-leader-shutdown' }],
    acks: -1,
    timeoutMs: 30_000,
  });
  assert.deepEqual(failedOverProduce.map(({ partition, baseOffset }) => [partition, baseOffset]), [[0, 1n]]);

  const recoveredReplicas = await waitForValue(() => {
    const current = activeServers.map((server, index) => {
      const nodeId = activeNodes[index]?.nodeId;
      const log = server.logManager?.getTopic(topic)?.[0];
      const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
      return { nodeId, logEndOffset: log?.logEndOffset, highWatermark: log?.highWatermark, partition };
    });
    return current.every(({ logEndOffset, highWatermark, partition }) =>
      logEndOffset === 2n && highWatermark === 2n && partition?.leaderId === movedMetadata.leaderId &&
      partition.isr.length === 2 && !partition.isr.includes(partitionLeaderId))
      ? current
      : undefined;
  }, 'the failover write to reach both surviving replicas');
  assert.deepEqual(recoveredReplicas.map(({ nodeId, logEndOffset, highWatermark }) => [
    nodeId, logEndOffset, highWatermark,
  ]), activeNodes.map(({ nodeId }) => [nodeId, 2n, 2n]));
});
