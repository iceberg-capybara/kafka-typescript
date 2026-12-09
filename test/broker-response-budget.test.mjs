import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerConnectionManager } from '../dist/broker/connection-manager.js';

function manager(maxBufferedResponseBytes = 10) {
  return new KafkaBrokerConnectionManager({ maxBufferedResponseBytes });
}

test('response capacity is granted to queued requests in FIFO order', async () => {
  const connectionManager = manager();
  const signal = new AbortController().signal;
  await connectionManager.reserveBufferedResponseBytes(8, signal);

  let firstGranted = false;
  let secondGranted = false;
  const first = connectionManager.reserveBufferedResponseBytes(7, signal).then(() => {
    firstGranted = true;
  });
  const second = connectionManager.reserveBufferedResponseBytes(4, signal).then(() => {
    secondGranted = true;
  });

  assert.equal(firstGranted, false);
  assert.equal(secondGranted, false);
  connectionManager.releaseBufferedResponseBytes(8);
  await first;
  assert.equal(firstGranted, true);
  assert.equal(secondGranted, false);

  connectionManager.releaseBufferedResponseBytes(7);
  await second;
  assert.equal(secondGranted, true);
  connectionManager.releaseBufferedResponseBytes(4);
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
});

test('aborted response waiters leave the queue without changing reservations', async () => {
  const connectionManager = manager();
  await connectionManager.reserveBufferedResponseBytes(10, new AbortController().signal);
  const abortController = new AbortController();
  const waiting = connectionManager.reserveBufferedResponseBytes(1, abortController.signal);
  abortController.abort();

  await assert.rejects(waiting, /reservation was aborted/u);
  assert.equal(connectionManager.responseBudgetWaiters.length, 0);
  assert.equal(connectionManager.bufferedResponseBytesValue, 10);
  connectionManager.releaseBufferedResponseBytes(10);
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
});

test('response capacity queue rejects arrivals after its waiter limit', async () => {
  const connectionManager = manager(1);
  await connectionManager.reserveBufferedResponseBytes(1, new AbortController().signal);
  const abortController = new AbortController();
  const waiters = Array.from({ length: 1_024 }, () =>
    connectionManager.reserveBufferedResponseBytes(1, abortController.signal));

  await assert.rejects(
    connectionManager.reserveBufferedResponseBytes(1, new AbortController().signal),
    /queue is full/u,
  );
  assert.equal(connectionManager.responseBudgetWaiters.length, 1_024);

  abortController.abort();
  const results = await Promise.allSettled(waiters);
  assert.ok(results.every(({ status }) => status === 'rejected'));
  assert.equal(connectionManager.responseBudgetWaiters.length, 0);
  connectionManager.releaseBufferedResponseBytes(1);
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
});
