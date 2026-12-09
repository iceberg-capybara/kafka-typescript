# kafka-typescript

Run a Kafka broker in Node.js, or use the TypeScript client to produce and
consume records on an existing Kafka cluster. The broker stores records on
disk and manages cluster metadata with Kafka's KRaft protocol.

## Quickstart

Use Node.js 22.15 or later. From this repository, install the dependencies,
build the package, and format an empty data directory.

```sh
npm ci
npm run build
CLUSTER_ID=$(node dist/bin/kafka-storage.js random-uuid)
node dist/bin/kafka-storage.js format --cluster-id "$CLUSTER_ID" --log-dir ./data/kafka
```

Start the broker in the same terminal. The broker and controller listen on
loopback ports 9092 and 9093.

```sh
npm start -- --log-dir ./data/kafka \
  --host 127.0.0.1 --controller-bind-host 127.0.0.1
```

In a second terminal, save this as `example.mjs` at the repository root. It
sends one record to the `orders` topic and reads it back. The local broker
creates the topic on first use.

```js
import { KafkaClient } from 'kafka-typescript/client';

const kafka = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
const consumer = kafka.consumer({
  groupId: 'quickstart',
  autoOffsetReset: 'earliest',
});

try {
  await kafka.send({
    topic: 'orders',
    messages: [{ key: 'order-42', value: 'Order created' }],
  });

  consumer.subscribe(['orders']);
  for (const record of await consumer.poll()) {
    console.log(Buffer.from(record.value ?? []).toString('utf8'));
  }
  await consumer.commit();
} finally {
  await consumer.close().finally(() => kafka.disconnect());
}
```

Run `node example.mjs` to see the record.

```text
Order created
```

Stop the broker with Ctrl+C. To restart with the same records and consumer
offsets, run the start command again with the same data directory.

## Guides

| I want to… | Guide |
| --- | --- |
| Look up package classes, methods, and types | [TypeScript API reference](docs/api.md) |
| Contribute to the project | [Contributing](CONTRIBUTING.md) |
| Review package capabilities by release | [Changelog](CHANGELOG.md) |
| Report a potential security issue | [Security policy](SECURITY.md) |
| Connect an app, send records, or join a consumer group | [TypeScript client](docs/client.md) |
| Configure storage, start a cluster, or embed a broker | [Run a broker](docs/broker.md) |
| Set up TLS, SCRAM, ACLs, or delegation tokens | [Secure a broker](docs/security.md) |
| Check API versions or look up wire behavior | [Kafka protocol](docs/protocol.md) |

## Development

Run `npm test` to build the package and run the tests. Run `npm run lint` and
`npm run typecheck` to check the TypeScript source. With Docker running, use
`npm run test:kafka4` to exercise the TypeScript client against Apache Kafka
4.0 and Apache's Java console client against the TypeScript broker. Set
`KAFKA_JAVA_CLIENT_BIN_DIR` to a local Kafka `bin` directory to run the
broker-side check without Docker. Run `npm run test:multi-broker` to verify an
`acks=-1` write across a three-broker cluster.

## License

[Apache License 2.0](LICENSE)
