import { InMemoryRegistryStore } from '../storage/store.js';
import { KafkaRegistryStore } from '../storage/kafka-store.js';
import { SchemaRegistryService } from '../service/registry-service.js';
import { SchemaRegistryHttpServer } from '../server.js';
import type { KafkaSASLOptions } from 'kafka-platform/client';

const brokers = (process.env.SCHEMA_REGISTRY_KAFKA_BROKERS ?? 'localhost:9092')
  .split(',').map((broker) => broker.trim()).filter(Boolean);
const mechanism = process.env.SCHEMA_REGISTRY_KAFKA_SASL_MECHANISM;
const username = process.env.SCHEMA_REGISTRY_KAFKA_SASL_USERNAME;
const password = process.env.SCHEMA_REGISTRY_KAFKA_SASL_PASSWORD;
const sasl = saslOptions(mechanism, username, password);
const useTls = process.env.SCHEMA_REGISTRY_KAFKA_TLS === 'true';
const store = process.env.SCHEMA_REGISTRY_STORAGE === 'memory'
  ? new InMemoryRegistryStore()
  : await KafkaRegistryStore.connect({
      brokers,
      ...(process.env.SCHEMA_REGISTRY_KAFKA_CLIENT_ID
        ? { clientId: process.env.SCHEMA_REGISTRY_KAFKA_CLIENT_ID }
        : {}),
      ...(process.env.SCHEMA_REGISTRY_KAFKA_TOPIC
        ? { topic: process.env.SCHEMA_REGISTRY_KAFKA_TOPIC }
        : {}),
      ...(process.env.SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC
        ? { legacyTopic: process.env.SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC }
        : {}),
      ...(process.env.SCHEMA_REGISTRY_KAFKA_TRANSACTIONAL_ID
        ? { transactionalId: process.env.SCHEMA_REGISTRY_KAFKA_TRANSACTIONAL_ID }
        : {}),
      replicationFactor: Number(process.env.SCHEMA_REGISTRY_KAFKA_REPLICATION_FACTOR ?? 1),
      ...(useTls || sasl ? {
        kafkaClientOptions: {
          ...(useTls ? { tls: true } : {}),
          ...(sasl ? { sasl } : {}),
        },
      } : {}),
    });
const service = new SchemaRegistryService({
  store,
  modeMutability: process.env.SCHEMA_REGISTRY_MODE_MUTABILITY === 'true',
});
const server = new SchemaRegistryHttpServer({ service });
const port = Number(process.env.SCHEMA_REGISTRY_PORT ?? 8081);
const host = process.env.SCHEMA_REGISTRY_HOST ?? '0.0.0.0';

await server.listen(port, host);
process.stdout.write(`Schema Registry listening on http://${host}:${port}\n`);

const shutdown = async (): Promise<void> => {
  await server.close();
  await service.close();
};
process.once('SIGINT', () => { void shutdown().then(() => process.exit(0)); });
process.once('SIGTERM', () => { void shutdown().then(() => process.exit(0)); });

function saslOptions(
  mechanism: string | undefined,
  username: string | undefined,
  password: string | undefined,
): KafkaSASLOptions | undefined {
  if (mechanism === undefined && username === undefined && password === undefined) {return undefined;}
  if (!mechanism || !username || !password) {
    throw new Error('Set the Schema Registry Kafka SASL mechanism, username, and password together');
  }
  const normalized = mechanism.toLowerCase().replaceAll('_', '-');
  if (normalized === 'plain' || normalized === 'scram-sha-256' || normalized === 'scram-sha-512') {
    return { mechanism: normalized, username, password };
  }
  throw new Error(`Unsupported Schema Registry Kafka SASL mechanism '${mechanism}'`);
}
