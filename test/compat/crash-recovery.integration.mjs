import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { controllerTestTls } from '../fixtures/controller-tls.mjs';

const serverEntrypoint = fileURLToPath(new URL('../../dist/bin/kafka-server.js', import.meta.url));

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function startBrokerProcess({ logDirectory, tlsFiles }) {
  const child = spawn(process.execPath, [
    serverEntrypoint,
    '--log-dir', logDirectory,
    '--host', '127.0.0.1',
    '--port', '0',
    '--controller-bind-host', '127.0.0.1',
    '--controller-tls-cert-file', tlsFiles.cert,
    '--controller-tls-key-file', tlsFiles.key,
    '--controller-tls-ca-file', tlsFiles.ca,
  ], { stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => { stdout += chunk; });
  child.stderr.on('data', (chunk) => { stderr += chunk; });

  const ready = new Promise((resolve, reject) => {
    let settled = false;
    const timeout = setTimeout(() => {
      if (settled) {return;}
      settled = true;
      reject(new Error(`Kafka broker did not start before the timeout\n${stderr}`));
    }, 20_000);
    const finish = (operation) => {
      if (settled) {return;}
      settled = true;
      clearTimeout(timeout);
      operation();
    };
    child.stdout.on('data', () => {
      const match = stdout.match(/Kafka broker listening on 127\.0\.0\.1:(\d+)/u);
      if (match?.[1]) {
        finish(() => resolve({ host: '127.0.0.1', port: Number(match[1]) }));
      }
    });
    child.once('error', (cause) => finish(() => reject(cause)));
    child.once('close', (code, signal) => finish(() => reject(new Error(
      `Kafka broker exited before startup (${code ?? signal})\n${stderr || stdout}`,
    ))));
  });
  return { child, ready };
}

function waitForExit(child, timeoutMs = 10_000) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Promise.resolve({ code: child.exitCode, signal: child.signalCode });
  }
  return new Promise((resolve, reject) => {
    const onClose = (code, signal) => {
      clearTimeout(timeout);
      resolve({ code, signal });
    };
    const timeout = setTimeout(() => {
      child.off('close', onClose);
      reject(new Error(`Kafka broker process did not exit within ${timeoutMs} ms`));
    }, timeoutMs);
    child.once('close', onClose);
    if (child.exitCode !== null || child.signalCode !== null) {
      child.off('close', onClose);
      clearTimeout(timeout);
      resolve({ code: child.exitCode, signal: child.signalCode });
    }
  });
}

async function stopBrokerProcess(child) {
  if (child.exitCode !== null || child.signalCode !== null) {return;}
  child.kill('SIGTERM');
  try {
    await waitForExit(child);
  } catch {
    child.kill('SIGKILL');
    await waitForExit(child);
  }
}

async function waitForValue(read, description, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = read();
    if (value !== undefined && value !== null) {return value;}
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail(`Timed out waiting for ${description}`);
}

function makeClient(brokerAddress, clientId) {
  return new KafkaClient({
    brokers: [`${brokerAddress.host}:${brokerAddress.port}`],
    clientId,
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 1_000,
    deliveryTimeoutMs: 2_000,
    lingerMs: 1,
  });
}

test('a SIGKILL during Produce preserves every acknowledged record after restart', {
  timeout: 90_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-crash-recovery-'));
  let logDirectory;
  const tlsFiles = {
    cert: join(root, 'controller.crt'),
    key: join(root, 'controller.key'),
    ca: join(root, 'controller-ca.crt'),
  };
  await Promise.all([
    writeFile(tlsFiles.cert, controllerTestTls.cert),
    writeFile(tlsFiles.key, controllerTestTls.key),
    writeFile(tlsFiles.ca, controllerTestTls.ca),
  ]);

  const brokerProcesses = [];
  const clients = [];
  let consumer;
  t.after(async () => {
    await consumer?.close().catch(() => undefined);
    for (const client of clients) {client.disconnect();}
    for (const brokerChild of brokerProcesses) {await stopBrokerProcess(brokerChild);}
    await rm(root, { recursive: true, force: true });
  });

  const clusterId = generateKafkaUuid();
  let controllerPort;
  let brokerProcess;
  let address;
  for (let attempt = 0; attempt < 5; attempt += 1) {
    logDirectory = join(root, `store-${attempt}`);
    controllerPort = await reservePort();
    await formatKafkaStorage({
      logDirectory,
      clusterId,
      nodeId: 1,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
    });
    brokerProcess = startBrokerProcess({ logDirectory, tlsFiles });
    brokerProcesses.push(brokerProcess.child);
    try {
      address = await brokerProcess.ready;
      break;
    } catch (cause) {
      await stopBrokerProcess(brokerProcess.child);
      if (!String(cause).includes('EADDRINUSE') || attempt === 4) {throw cause;}
    }
  }
  assert.ok(brokerProcess && address && logDirectory && controllerPort);
  const producers = Array.from({ length: 4 }, (_, index) =>
    makeClient(address, `crash-writer-${index}-${randomUUID()}`));
  clients.push(...producers);
  await Promise.all(producers.map((producer) => producer.connect()));

  const topic = `crash-recovery-${randomUUID().replaceAll('-', '')}`;
  const created = await producers[0].admin.topics.createTopics({
    topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }],
  });
  assert.equal(created.topics[0]?.errorCode, 0);

  const acknowledged = [];
  const baselineCount = 32;
  const chaosAcknowledgementTarget = 128;
  const expectedAcknowledgementCount = baselineCount + chaosAcknowledgementTarget;
  for (let index = 0; index < baselineCount; index += 1) {
    const value = `baseline-${index}`;
    const metadata = await producers[0].send({ topic, acks: -1, messages: [{ key: value, value }] });
    const partition = metadata[0];
    assert.ok(partition);
    acknowledged.push({ value, offset: partition.baseOffset });
  }

  let keepProducing = true;
  let nextSequence = 0;
  let inFlight = 0;
  const chaosErrors = [];
  const chaosTasks = producers.map(async (producer, producerIndex) => {
    while (keepProducing) {
      const value = `chaos-${producerIndex}-${nextSequence}-${'x'.repeat(96)}`;
      nextSequence += 1;
      inFlight += 1;
      try {
        const metadata = await producer.send({
          topic,
          acks: -1,
          messages: [{ key: value, value }],
        });
        const partition = metadata[0];
        if (partition) {acknowledged.push({ value, offset: partition.baseOffset });}
      } catch (cause) {
        if (keepProducing) {chaosErrors.push(cause);}
        return;
      } finally {
        inFlight -= 1;
      }
    }
  });

  await waitForValue(() => acknowledged.length >= expectedAcknowledgementCount && inFlight > 0 ? true : undefined,
    'concurrent acknowledged writes and in-flight Produce requests', 20_000);
  keepProducing = false;
  assert.equal(brokerProcess.child.kill('SIGKILL'), true);
  const crashed = await waitForExit(brokerProcess.child);
  assert.equal(crashed.signal, 'SIGKILL');
  for (const producer of producers) {producer.disconnect();}
  await Promise.allSettled(chaosTasks);
  assert.deepEqual(chaosErrors, []);

  const acknowledgedValues = acknowledged.map(({ value }) => value);
  assert.equal(new Set(acknowledgedValues).size, acknowledgedValues.length);
  assert.ok(acknowledged.length >= expectedAcknowledgementCount);
  const expectedOffsets = new Map(acknowledged.map(({ value, offset }) => [value, offset]));
  assert.equal(new Set(expectedOffsets.values()).size, expectedOffsets.size);

  brokerProcess = startBrokerProcess({ logDirectory, tlsFiles });
  brokerProcesses.push(brokerProcess.child);
  const recoveredAddress = await brokerProcess.ready;
  const recoveryClient = makeClient(recoveredAddress, `crash-recovery-reader-${randomUUID()}`);
  clients.push(recoveryClient);
  await recoveryClient.connect();
  consumer = recoveryClient.consumer({
    groupId: `crash-recovery-reader-${randomUUID()}`,
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 100,
  });
  consumer.subscribe([topic]);

  const recoveredRecords = [];
  const expectedRecordCount = expectedOffsets.size;
  const recoveryDeadline = Date.now() + 30_000;
  while (recoveredRecords.length < expectedRecordCount && Date.now() < recoveryDeadline) {
    recoveredRecords.push(...await consumer.poll());
  }
  const recoveredByValue = new Map();
  for (const record of recoveredRecords) {
    const value = Buffer.from(record.value ?? []).toString('utf8');
    if (expectedOffsets.has(value)) {
      const matches = recoveredByValue.get(value) ?? [];
      matches.push(record.offset);
      recoveredByValue.set(value, matches);
    }
  }
  for (const [value, offset] of expectedOffsets) {
    assert.deepEqual(recoveredByValue.get(value), [offset],
      `acknowledged record ${value} at offset ${offset} must be recovered exactly once`);
  }
});
