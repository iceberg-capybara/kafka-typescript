import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('log manager moves a replica to a configured directory and keeps its records', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-directory-move-'));
  const primaryDirectory = join(root, 'primary');
  const secondaryDirectory = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    clusterId,
    nodeId: 1,
  });
  const logManager = await KafkaLogManager.open({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });

  const created = await logManager.createTopicIfAbsent('orders', 2, 1);
  const source = created.partitions[0];
  assert.ok(source);
  assert.equal(await logManager.alterReplicaLogDirectory('', 0, secondaryDirectory), 42);
  assert.equal(await logManager.alterReplicaLogDirectory('orders', -1, secondaryDirectory), 42);
  assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, join(root, 'unconfigured')), 56);
  assert.equal(await logManager.alterReplicaLogDirectory('missing-topic', 0, secondaryDirectory), 3);

  const partitions = logManager.topics.get('orders');
  const missingReplica = partitions?.[1];
  assert.ok(missingReplica);
  if (partitions) {
    partitions[1] = undefined;
  }
  try {
    assert.equal(await logManager.alterReplicaLogDirectory('orders', 1, secondaryDirectory), 9);
    const originalPersistDirectoryState = logManager.persistDirectoryState;
    logManager.persistDirectoryState = async () => { throw new Error('directory state unavailable'); };
    try {
      assert.equal(await logManager.alterReplicaLogDirectory('orders', 1, primaryDirectory), 56);
    } finally {
      logManager.persistDirectoryState = originalPersistDirectoryState;
    }
  } finally {
    if (partitions) {
      partitions[1] = missingReplica;
    }
  }

  await source.append(encodeRecordBatch([{ key: 'order-1', value: 'stored', timestamp: 100 }], 1_000_000));
  await source.advanceHighWatermark(1n);
  await source.advanceLogStartOffset(1n);
  await source.append(encodeRecordBatch([{ key: 'order-2', value: 'retained', timestamp: 200 }], 1_000_000));
  await source.advanceHighWatermark(2n);

  assert.deepEqual(await Promise.all([
    logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory),
    logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory),
  ]), [0, 0]);
  const deadline = Date.now() + 5_000;
  let moved = logManager.getTopic('orders')?.[0];
  while (moved === source && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
    moved = logManager.getTopic('orders')?.[0];
  }

  assert.ok(moved);
  assert.notEqual(moved, source);
  const secondaryView = logManager.getLogDirectoryViews().find(({ path }) => path === secondaryDirectory);
  assert.equal(secondaryView?.partitions[0]?.log, moved);
  assert.equal(secondaryView?.partitions[0]?.isFuture, false);
  assert.equal(moved.logStartOffset, 1n);
  assert.equal(moved.logEndOffset, 2n);
  assert.equal(moved.highWatermark, 2n);
  assert.ok((await moved.fetch(1n, 1_000_000)).records?.byteLength > 0);
  assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory), 0);

  await logManager.close();
  assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory), 56);
});
