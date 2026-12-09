import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaBrokerError,
  KafkaCorruptMessageError,
  KafkaMetadataCommitTimeoutError,
  KafkaProduceError,
  KafkaProtocolError,
  KafkaTransportError,
} from '../dist/errors.js';

test('Kafka error classes expose their names, details, and causes', () => {
  const cause = new Error('root cause');
  const protocol = new KafkaProtocolError('invalid frame', { cause });
  assert.equal(protocol.name, 'KafkaProtocolError');
  assert.equal(protocol.cause, cause);

  const corrupt = new KafkaCorruptMessageError('bad CRC', { cause });
  assert.equal(corrupt.name, 'KafkaCorruptMessageError');
  assert.equal(corrupt.cause, cause);
  assert.ok(corrupt instanceof KafkaProtocolError);

  const timeout = new KafkaMetadataCommitTimeoutError('orders');
  assert.equal(timeout.name, 'KafkaMetadataCommitTimeoutError');
  assert.match(timeout.message, /orders/u);

  const produce = new KafkaProduceError(7, 'not leader', 12n, 15n);
  assert.equal(produce.name, 'KafkaProduceError');
  assert.equal(produce.errorCode, 7);
  assert.equal(produce.baseOffset, 12n);
  assert.equal(produce.endOffset, 15n);
  assert.equal(new KafkaProduceError(0, 'ok').baseOffset, undefined);

  const transport = new KafkaTransportError('closed', { cause });
  assert.equal(transport.name, 'KafkaTransportError');
  assert.equal(transport.cause, cause);

  const broker = new KafkaBrokerError(6, 'not leader', { topic: 'orders', partition: 2, cause });
  assert.equal(broker.name, 'KafkaBrokerError');
  assert.equal(broker.errorCode, 6);
  assert.equal(broker.topic, 'orders');
  assert.equal(broker.partition, 2);
  assert.equal(broker.cause, cause);
  assert.equal(new KafkaBrokerError(0, 'ok').topic, undefined);
});
