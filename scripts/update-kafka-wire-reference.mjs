import { execFileSync } from 'node:child_process';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { delimiter, join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const distributionPath = process.argv[2];
if (!distributionPath) {
  throw new Error('Usage: node scripts/update-kafka-wire-reference.mjs <apache-kafka-4.4.0-distribution>');
}

const distributionRoot = resolve(distributionPath);
const librariesPath = resolve(distributionRoot, 'libs');
const libraries = await readdir(librariesPath);
if (!libraries.includes('kafka-clients-4.4.0.jar')) {
  throw new Error('The distribution must contain kafka-clients-4.4.0.jar');
}

const repositoryRoot = fileURLToPath(new URL('..', import.meta.url));
const sourcePath = resolve(repositoryRoot, 'scripts/reference/Kafka44WireVectors.java');
const outputPath = resolve(repositoryRoot, 'test/fixtures/kafka-4.4.0-wire-vectors.json');
const classPath = librariesPath + '/*';
const temporaryDirectory = await mkdtemp(join(tmpdir(), 'kafka-wire-reference-'));

try {
  execFileSync('javac', ['-classpath', classPath, '-d', temporaryDirectory, sourcePath], { stdio: 'pipe' });
  const output = execFileSync(
    'java',
    ['-classpath', classPath + delimiter + temporaryDirectory, 'Kafka44WireVectors'],
    { encoding: 'utf8' },
  );
  const vectors = Object.fromEntries(output.trim().split(/\r?\n/u).map((line) => {
    const separator = line.indexOf('=');
    if (separator < 1) {
      throw new Error('Kafka wire-vector generator returned an invalid row');
    }
    return [line.slice(0, separator), line.slice(separator + 1)];
  }));
  const expectedVectors = [
    'produce-v13',
    'fetch-v18',
    'metadata-v13',
    'join-group-v9',
    'offset-commit-v10',
    'create-topics-v7',
    'create-topics-response-v7',
    'create-topics-config-error-response-v7',
    'consumer-group-heartbeat-v1',
    'consumer-group-heartbeat-response-v1',
    'add-offsets-to-txn-v4',
    'add-offsets-to-txn-response-v4',
    'end-txn-v5',
    'end-txn-response-v5',
    'txn-offset-commit-v6',
    'txn-offset-commit-response-v6',
    'fetch-response-v18',
    'describe-topic-partitions-response-v0',
    'api-versions-v3',
    'api-versions-response-v4',
    'sasl-authenticate-v2',
    'sasl-authenticate-response-v2',
    'init-producer-id-v6',
    'init-producer-id-response-v6',
    'find-coordinator-v6',
    'find-coordinator-response-v6',
    'list-offsets-v11',
    'list-offsets-response-v11',
    'offset-fetch-v10',
    'offset-fetch-response-v10',
    'metadata-response-v13',
    'produce-response-v13',
    'join-group-response-v9',
    'heartbeat-v4',
    'heartbeat-response-v4',
    'share-group-heartbeat-v1',
    'share-group-heartbeat-response-v1',
    'share-group-describe-v1',
    'share-group-describe-response-v1',
    'share-fetch-v2',
    'share-fetch-response-v2',
    'share-acknowledge-v2',
    'share-acknowledge-response-v2',
  ];
  if (expectedVectors.some((name) => !/^(?:[0-9a-f]{2})+$/u.test(vectors[name] ?? ''))) {
    throw new Error('Kafka wire-vector generator omitted a reference vector');
  }

  const reference = {
    source: 'Apache Kafka 4.4.0 kafka-clients',
    revision: '1156b2752aaa28eafc0b4c4d387e63356793268d',
    serializer: 'MessageUtil.toVersionPrefixedBytes, excluding the two-byte version prefix',
    vectors: Object.fromEntries(expectedVectors.map((name) => [name, vectors[name]])),
  };
  await writeFile(outputPath, JSON.stringify(reference, null, 2) + '\n');
  process.stdout.write('Wrote Kafka 4.4.0 wire vectors to ' + outputPath + '\n');
} finally {
  await rm(temporaryDirectory, { recursive: true, force: true });
}
