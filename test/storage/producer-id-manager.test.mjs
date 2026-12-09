import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProducerIdManager } from '../../dist/storage/producer-id-manager.js';

test('producer ID allocation serializes callers and fetches ranges as needed', async () => {
  const ranges = [
    { producerIdStart: 10n, producerIdLen: 2 },
    { producerIdStart: 20n, producerIdLen: 2 },
  ];
  let calls = 0;
  const manager = KafkaProducerIdManager.open(async () => {
    calls += 1;
    return ranges.shift();
  });
  const ids = await Promise.all([manager.allocate(), manager.allocate(), manager.allocate(), manager.allocate()]);
  assert.deepEqual(ids, [10n, 11n, 20n, 21n]);
  assert.equal(calls, 2);
  await manager.close();
  await assert.rejects(manager.allocate(), /manager is closed/u);
});

test('producer ID manager rejects malformed and overlapping ranges without poisoning later allocations', async () => {
  const ranges = [
    { producerIdStart: 1n, producerIdLen: 2 },
    { producerIdStart: 2n, producerIdLen: 1 },
    { producerIdStart: 0x7fff_ffff_ffff_ffffn, producerIdLen: 1 },
    { producerIdStart: 0x8000_0000_0000_0000n, producerIdLen: 1 },
    { producerIdStart: 3n, producerIdLen: 0 },
    { producerIdStart: 3n, producerIdLen: Number.NaN },
    { producerIdStart: 3n, producerIdLen: 0x8000_0000 },
    { producerIdStart: 3n, producerIdLen: 1 },
  ];
  const manager = KafkaProducerIdManager.open(async () => ranges.shift());
  assert.equal(await manager.allocate(), 1n);
  assert.equal(await manager.allocate(), 2n);
  for (let index = 0; index < 6; index += 1) {
    await assert.rejects(manager.allocate(), /invalid or overlapping producer ID range/u);
  }
  assert.equal(await manager.allocate(), 3n);
  await manager.close();
});

test('closing while a range request is pending prevents IDs from escaping', async () => {
  let finishAllocation;
  const manager = KafkaProducerIdManager.open(() => new Promise((resolve) => {
    finishAllocation = resolve;
  }));
  const allocation = manager.allocate();
  await Promise.resolve();
  const closing = manager.close();
  finishAllocation({ producerIdStart: 1n, producerIdLen: 1 });
  await assert.rejects(allocation, /manager is closed/u);
  await closing;
  await assert.rejects(manager.allocate(), /manager is closed/u);
});
