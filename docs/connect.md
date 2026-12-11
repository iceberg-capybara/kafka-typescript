# Kafka Connect client

Use `KafkaConnectRestClient` to manage connectors through a Kafka Connect
worker's REST API. It works alongside `KafkaClient`, so an application can
administer its Kafka cluster and its connector workers from the same TypeScript
project.

```ts
import { KafkaConnectRestClient } from 'kafka-typescript/connect';

const connect = new KafkaConnectRestClient({
  baseUrl: process.env.KAFKA_CONNECT_URL ?? 'http://127.0.0.1:8083',
});

const connector = await connect.createConnector({
  name: 'orders-source',
  config: {
    'connector.class': 'com.example.OrdersSourceConnector',
    'tasks.max': '1',
    'topic': 'orders',
  },
});

console.log(connector.name);
console.log(await connect.getConnectorStatus(connector.name));
```

The client accepts a worker base URL, optional default HTTP headers, and an
optional `fetch` implementation. Pass an `AbortSignal` in a request's options
to cancel it. Non-success HTTP responses throw `KafkaConnectRestError`, which
includes the status, method, URL, and decoded response body.

## Connector operations

```ts
const plugins = await connect.listConnectorPlugins();
const config = await connect.getConnectorConfig('orders-source');
const status = await connect.getConnectorStatus('orders-source');
const tasks = await connect.listConnectorTasks('orders-source');
const task = await connect.getConnectorTaskStatus('orders-source', 0);
const offsets = await connect.getConnectorOffsets('orders-source');
const topics = await connect.getConnectorTopics('orders-source');

await connect.pauseConnector('orders-source');
await connect.resumeConnector('orders-source');
await connect.stopConnector('orders-source');
await connect.restartConnector('orders-source', {
  includeTasks: true,
  onlyFailed: true,
});
await connect.restartTask('orders-source', 0);
await connect.patchConnectorConfig('orders-source', { 'tasks.max': '2' });
await connect.alterConnectorOffsets('orders-source', offsets);
await connect.resetConnectorOffsets('orders-source');
await connect.resetConnectorTopics('orders-source');
await connect.deleteConnector('orders-source');
```

Use `replaceConnectorConfig` to apply a complete connector configuration.
`validateConnectorConfig` asks a worker to validate a plugin configuration
before creating or updating a connector.

The client also exposes worker routes for task status, active connector topics,
and source offsets. Offset and topic reset operations are available when the
worker implements those management routes.

The client uses the standard Kafka Connect REST paths for connector listing,
configuration, status, tasks, plugin discovery, pause, resume, restart, and
deletion. It also supports the `stop` route and initial connector state used by
workers that expose those operations.

## Run Kafka Connect with the broker

Kafka Connect runs as a worker process and uses the platform broker through
`bootstrap.servers`. A distributed worker needs compacted topics for connector
configuration, source offsets, and status. Set their replication factors to
match the broker cluster.

```properties
bootstrap.servers=127.0.0.1:9092
group.id=connect-cluster
config.storage.topic=connect-configs
config.storage.replication.factor=1
offset.storage.topic=connect-offsets
offset.storage.partitions=25
offset.storage.replication.factor=1
status.storage.topic=connect-status
status.storage.replication.factor=1
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
plugin.path=/opt/kafka/plugins
```

Start the distributed worker with the Kafka Connect distribution:

```sh
bin/connect-distributed.sh ./worker.properties
```

The broker compatibility suite runs the Apache Kafka Connect worker with a
file source and file sink connector, then checks produced records, connector
status, and source offsets. Run it with `npm run test:kafka4`. It uses the
`apache/kafka:4.4.0` container by default; `KAFKA_CONNECT_IMAGE` can select a
different image. To run an installed Kafka distribution, set
`KAFKA_CONNECT_HOME` to its installation directory. CI runs this check with its
Kafka 4.x compatibility matrix.
