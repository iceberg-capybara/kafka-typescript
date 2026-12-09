import assert from 'node:assert/strict';
import test from 'node:test';
import { randomUUID } from 'node:crypto';
import { KafkaClient } from '../../dist/client/kafka-client.js';

const brokerAddress = process.env.KAFKA_TEST_BROKER ?? '127.0.0.1:9092';

async function waitForBroker(client) {
  const deadline = Date.now() + 60_000;
  let lastError;
  while (Date.now() < deadline) {
    try {
      await client.connect();
      return;
    } catch (cause) {
      lastError = cause;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }
  throw new Error(`Apache Kafka at ${brokerAddress} did not become ready`, { cause: lastError });
}

test('client produces and consumes through Apache Kafka 4.0', { timeout: 90_000 }, async () => {
  const id = randomUUID().replaceAll('-', '');
  const topic = `kafka4-interop-${id}`;
  const expectedValues = [`value-${id}-1`, `value-${id}-2`];
  const client = new KafkaClient({
    brokers: [brokerAddress],
    clientId: 'kafka-typescript-kafka4-test',
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 5_000,
    compression: 'lz4',
    lingerMs: 100,
  });
  const consumer = client.consumer({
    groupId: `kafka4-interop-${id}`,
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 250,
  });

  try {
    await waitForBroker(client);
    consumer.subscribe([topic]);
    const created = await client.createTopics({ topics: [{
      name: topic,
      numPartitions: 1,
      replicationFactor: 1,
    }] });
    assert.equal(created.topics[0]?.errorCode, 0);
    const sends = expectedValues.map((value) => client.send({
      topic,
      messages: [{ key: 'compatibility', value }],
    }));
    await client.flush();
    const metadata = await Promise.all(sends);
    assert.equal(metadata.length, 2);
    assert.equal(metadata[1]?.[0]?.baseOffset, (metadata[0]?.[0]?.baseOffset ?? -1n) + 1n);

    const deadline = Date.now() + 30_000;
    let received = [];
    while (received.length < expectedValues.length && Date.now() < deadline) {
      received = [...received, ...await consumer.poll()];
    }
    assert.deepEqual(received.map(({ value }) => Buffer.from(value ?? []).toString('utf8')), expectedValues);
    await consumer.commit();
  } finally {
    await consumer.close().catch(() => undefined);
    client.disconnect();
  }
});
