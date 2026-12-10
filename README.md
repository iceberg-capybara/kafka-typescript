# kafka-typescript

[![CI](https://github.com/iceberg-capybara/kafka-typescript/actions/workflows/ci.yml/badge.svg)](https://github.com/iceberg-capybara/kafka-typescript/actions/workflows/ci.yml)

Run a Kafka broker in Node.js, or use the TypeScript client to produce and
consume records on an existing Kafka cluster. The broker stores records on
disk and manages cluster metadata with Kafka's KRaft protocol.

## Install

Install the v0.2.0 release in a Node.js project:

```sh
npm install https://github.com/iceberg-capybara/kafka-typescript/releases/download/v0.2.0/kafka-typescript-0.2.0.tgz
```

The package includes the broker and storage commands, client APIs, and protocol
codecs. The quickstart below starts a broker from this checkout.

## Quickstart

Use Node.js 22.15 or later. From this repository, install the dependencies,
build the package, and format an empty data directory.

```sh
npm ci
npm run build
CLUSTER_ID=$(node dist/bin/kafka-storage.js random-uuid)
node dist/bin/kafka-storage.js format --cluster-id "$CLUSTER_ID" --log-dir ./data/kafka
```

Create a localhost controller certificate for this single-node setup. For
deployed clusters, issue a certificate for each controller from your cluster
CA and provide that CA on every node.

```sh
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 365 \
  -keyout ./data/kafka/controller.key -out ./data/kafka/controller.crt \
  -subj '/CN=localhost' \
  -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost' \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign' \
  -addext 'extendedKeyUsage=serverAuth,clientAuth'
```

Start the broker in the same terminal. The broker and controller listen on
loopback ports 9092 and 9093; the controller uses mutual TLS.

```sh
npm start -- --log-dir ./data/kafka \
  --host 127.0.0.1 --controller-bind-host 127.0.0.1 \
  --controller-tls-cert-file ./data/kafka/controller.crt \
  --controller-tls-key-file ./data/kafka/controller.key \
  --controller-tls-ca-file ./data/kafka/controller.crt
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

Run `npm run benchmark:throughput` for three independent single-broker runs
with 100-byte records. The JSON reports cold-start consume throughput, first
poll latency, post-rebalance consume throughput, and median rates. Use
`-- --records=200000 --batch-size=200` to adjust the workload.

CI checks lint, types, and tests on Node.js 22 and 24, and verifies the packed
package on Node.js 22. It also checks client and broker interoperability with
Apache Kafka 4.0.2 and 4.4.0, including multi-broker replication and crash
recovery.

## License

[Apache License 2.0](LICENSE)
