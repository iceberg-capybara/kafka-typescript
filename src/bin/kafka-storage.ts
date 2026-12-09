#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { KafkaProtocolError } from '../errors.js';
import { formatKafkaStorage, generateKafkaUuid } from '../storage/storage-format.js';

const parsed = parseArgs({
  options: {
    'cluster-id': { type: 'string', short: 't' },
    'node-id': { type: 'string', default: process.env.KAFKA_NODE_ID ?? '1' },
    'log-dir': { type: 'string', multiple: true, default: [process.env.KAFKA_LOG_DIR ?? './data/kafka'] },
    'controller-listener': { type: 'string', default: process.env.KAFKA_CONTROLLER_LISTENER ?? 'CONTROLLER' },
    'controller-host': { type: 'string', default: process.env.KAFKA_CONTROLLER_HOST ?? '127.0.0.1' },
    'controller-port': { type: 'string', default: process.env.KAFKA_CONTROLLER_PORT ?? '9093' },
    'controller-voter': { type: 'string', multiple: true },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

function integerOption(name: string, value: string): number {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`--${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue)) {
    throw new KafkaProtocolError(`--${name} must be an integer`);
  }
  return parsedValue;
}

async function main(): Promise<void> {
  const command = parsed.positionals[0];
  if (parsed.values.help || command === undefined) {
    process.stdout.write(
      'Usage: kafka-storage <command> [options]\n\n' +
      'Commands:\n' +
      '  random-uuid                  Print a random Kafka UUID\n' +
      '  format                       Format Kafka storage directories\n\n' +
      'Format options:\n' +
      '  --cluster-id, -t <id>        Cluster UUID (required)\n' +
      '  --node-id <number>           Node ID (default: 1)\n' +
      '  --log-dir <path>             Storage directory (repeat for additional directories; default: ./data/kafka)\n' +
      '  --controller-listener <name> Initial controller listener (default: CONTROLLER)\n' +
      '  --controller-host <host>     Initial controller host (default: 127.0.0.1)\n' +
      '  --controller-port <number>   Initial controller port (default: 9093)\n' +
      '  --controller-voter <id,uuid,host,port>  Add a fixed KRaft voter (repeat for each node)\n' +
      '                                 Use the same voter list when formatting every node\n' +
      '  -h, --help                   Show this help\n',
    );
    return;
  }
  if (parsed.positionals.length !== 1) {
    throw new KafkaProtocolError('Kafka storage command accepts one command name');
  }
  if (command === 'random-uuid') {
    process.stdout.write(`${generateKafkaUuid()}\n`);
    return;
  }
  if (command !== 'format') {
    throw new KafkaProtocolError(`Kafka storage command ${command} is not supported`);
  }
  const clusterId = parsed.values['cluster-id'];
  if (!clusterId) {
    throw new KafkaProtocolError('kafka-storage format requires --cluster-id');
  }
  const nodeId = integerOption('node-id', parsed.values['node-id']);
  const logDirectories = parsed.values['log-dir'];
  const logDirectory = logDirectories[0];
  if (!logDirectory) {
    throw new KafkaProtocolError('kafka-storage format requires at least one --log-dir');
  }
  const listenerName = parsed.values['controller-listener'];
  const controllerVoters = parsed.values['controller-voter']?.map((value) => {
    const fields = value.split(',');
    if (fields.length !== 4) {
      throw new KafkaProtocolError('--controller-voter must use nodeId,directoryId,host,port');
    }
    const [voterNodeId, directoryId, host, port] = fields;
    if (directoryId === undefined || host === undefined || host.length === 0 || port === undefined) {
      throw new KafkaProtocolError('--controller-voter must use nodeId,directoryId,host,port');
    }
    return {
      nodeId: integerOption('controller-voter node ID', voterNodeId ?? ''),
      directoryId,
      endpoints: [{ name: listenerName, host, port: integerOption('controller-voter port', port) }],
      minSupportedKRaftVersion: 0,
      maxSupportedKRaftVersion: 1,
    };
  });
  const identity = await formatKafkaStorage({
    clusterId,
    nodeId,
    logDirectory,
    logDirectories: logDirectories.slice(1),
    controllerEndpoint: {
      name: listenerName,
      host: parsed.values['controller-host'],
      port: integerOption('controller-port', parsed.values['controller-port']),
    },
    ...(controllerVoters === undefined ? {} : { controllerVoters }),
  });
  process.stdout.write(
    'Formatted ' + logDirectories.join(', ') + ' for cluster ' + identity.clusterId +
      ' on node ' + identity.nodeId + ' with directory ID ' + identity.directoryId +
      ' and wrote the KRaft bootstrap snapshot\n',
  );
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
