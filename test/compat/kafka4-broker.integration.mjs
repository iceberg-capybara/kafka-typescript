import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

const kafkaImage = process.env.KAFKA_JAVA_CLIENT_IMAGE ?? 'apache/kafka:4.0.2';
const kafkaBinDirectory = process.env.KAFKA_JAVA_CLIENT_BIN_DIR;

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

function runKafkaTool(command, args, input, timeoutMs = 60_000) {
  const child = kafkaBinDirectory === undefined
    ? spawn('docker', [
      'run', '--rm', '--network', 'host', '-i',
      '--entrypoint', `/opt/kafka/bin/${command}`,
      kafkaImage,
      ...args,
    ], { stdio: ['pipe', 'pipe', 'pipe'] })
    : spawn(join(kafkaBinDirectory, command), args, { stdio: ['pipe', 'pipe', 'pipe'] });
  const stdout = [];
  const stderr = [];
  let timedOut = false;
  const timeout = setTimeout(() => {
    timedOut = true;
    child.kill('SIGTERM');
  }, timeoutMs);
  child.stdout.on('data', (chunk) => stdout.push(chunk));
  child.stderr.on('data', (chunk) => stderr.push(chunk));

  const completion = new Promise((resolve, reject) => {
    child.once('error', (cause) => {
      clearTimeout(timeout);
      reject(cause);
    });
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      const output = Buffer.concat(stdout).toString('utf8');
      const errors = Buffer.concat(stderr).toString('utf8');
      if (timedOut) {
        reject(new Error(`Apache Kafka ${command} exceeded ${timeoutMs} ms\n${errors}`));
      } else if (code !== 0) {
        reject(new Error(`Apache Kafka ${command} exited with ${code ?? signal}\n${errors}`));
      } else {
        resolve({ stdout: output, stderr: errors });
      }
    });
  });
  child.stdin.end(input);
  return completion;
}

test('Apache Kafka 4.0 Java clients produce to and consume from the TypeScript broker', {
  timeout: 180_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka4-java-client-'));
  const logDirectory = join(root, 'store');
  let broker;
  t.after(async () => {
    await broker?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await formatKafkaStorage({
    logDirectory,
    clusterId: generateKafkaUuid(),
    nodeId: 1,
    controllerEndpoint: {
      name: 'CONTROLLER',
      host: '127.0.0.1',
      port: await reservePort(),
    },
  });
  broker = new KafkaBrokerServer({
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: 0,
    logDirectory,
  });
  const address = await broker.start();
  const bootstrap = `${address.host}:${address.port}`;
  const topic = `java-client-interop-${randomUUID().replaceAll('-', '')}`;
  const value = `apache-java-client-${randomUUID()}`;

  await runKafkaTool('kafka-topics.sh', [
    '--bootstrap-server', bootstrap,
    '--create', '--topic', topic,
    '--partitions', '1',
    '--replication-factor', '1',
  ], '');
  await runKafkaTool('kafka-console-producer.sh', [
    '--bootstrap-server', bootstrap,
    '--topic', topic,
  ], `${value}\n`);
  const consumed = await runKafkaTool('kafka-console-consumer.sh', [
    '--bootstrap-server', bootstrap,
    '--topic', topic,
    '--from-beginning',
    '--max-messages', '1',
  ], '');

  assert.ok(consumed.stdout.split(/\r?\n/u).includes(value),
    `Apache Kafka consumer did not read the produced value: ${consumed.stdout}`);
});
