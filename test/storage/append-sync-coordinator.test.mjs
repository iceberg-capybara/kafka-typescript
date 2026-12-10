import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaAppendSyncCoordinator } from '../../dist/storage/append-sync-coordinator.js';

function deferred() {
  let resolve;
  const promise = new Promise((complete) => {
    resolve = complete;
  });
  return { promise, resolve };
}

test('append sync coordinator groups concurrent requests and deduplicates files', async () => {
  const coordinator = new KafkaAppendSyncCoordinator(5);
  const started = deferred();
  const releases = [];
  let startedCount = 0;
  const makeFile = () => ({
    syncCount: 0,
    datasync() {
      this.syncCount += 1;
      startedCount += 1;
      if (startedCount === 3) {
        started.resolve();
      }
      return new Promise((resolve) => releases.push(resolve));
    },
  });
  const firstFile = makeFile();
  const sharedFile = makeFile();
  const thirdFile = makeFile();
  const first = coordinator.sync([firstFile, sharedFile, sharedFile]);
  const second = coordinator.sync([sharedFile, thirdFile]);
  let settled = false;
  const combined = Promise.all([first, second]).then(() => {
    settled = true;
  });

  await started.promise;
  assert.equal(firstFile.syncCount, 1);
  assert.equal(sharedFile.syncCount, 1);
  assert.equal(thirdFile.syncCount, 1);
  assert.equal(settled, false);
  for (const release of releases) {
    release();
  }
  await combined;
  await coordinator.close();
});

test('append sync coordinator waits for every file before rejecting a failed batch', async () => {
  const coordinator = new KafkaAppendSyncCoordinator(5);
  const started = deferred();
  const slowFile = deferred();
  let syncCount = 0;
  const failedFile = {
    datasync() {
      syncCount += 1;
      if (syncCount === 2) {
        started.resolve();
      }
      return Promise.reject(new Error('sync failed'));
    },
  };
  const pendingFile = {
    datasync() {
      syncCount += 1;
      if (syncCount === 2) {
        started.resolve();
      }
      return slowFile.promise;
    },
  };
  let settled = false;
  const operation = coordinator.sync([failedFile, pendingFile]).finally(() => {
    settled = true;
  });

  await started.promise;
  assert.equal(settled, false);
  slowFile.resolve();
  await assert.rejects(operation, /could not be synced/u);
  await coordinator.close();
});

test('append sync coordinator with a zero interval syncs immediately', async () => {
  const coordinator = new KafkaAppendSyncCoordinator(0);
  let syncCount = 0;
  const operation = coordinator.sync([{ datasync: async () => { syncCount += 1; } }]);
  assert.equal(syncCount, 1);
  await operation;
  await coordinator.close();
});

test('append sync coordinator batches concurrent appends with its default interval', async () => {
  const coordinator = new KafkaAppendSyncCoordinator();
  let syncCount = 0;
  const file = { datasync: async () => { syncCount += 1; } };

  await Promise.all([coordinator.sync([file]), coordinator.sync([file])]);

  assert.equal(syncCount, 1);
  await coordinator.close();
});

test('append sync coordinator flushes already grouped writes on the next event-loop turn', async () => {
  const coordinator = new KafkaAppendSyncCoordinator(1_000);
  let firstSyncCount = 0;
  let secondSyncCount = 0;
  const first = coordinator.sync([{ datasync: async () => { firstSyncCount += 1; } }], true);
  const second = coordinator.sync([{ datasync: async () => { secondSyncCount += 1; } }], true);

  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(firstSyncCount, 1);
  assert.equal(secondSyncCount, 1);
  await Promise.all([first, second]);
  await coordinator.close();
});
