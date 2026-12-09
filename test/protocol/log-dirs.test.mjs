import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeDescribeLogDirsRequest, decodeDescribeLogDirsResponse,
  encodeDescribeLogDirsRequest, encodeDescribeLogDirsResponse,
} from '../../dist/protocol/log-dirs.js';

test('DescribeLogDirs codecs handle versions 1 through 5', () => {
  for (const version of [1, 2, 3, 4, 5]) {
    const request = {
      topics: [{ name: 'orders', partitions: [0, 2] }],
    };
    assert.deepEqual(decodeDescribeLogDirsRequest(version, encodeDescribeLogDirsRequest(version, request)), request);
    const result = {
      errorCode: 0, logDir: '/data/kafka',
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, partitionSize: 100n, offsetLag: 0n, isFuture: false }] }],
      ...(version >= 4 ? { totalBytes: 1000n, usableBytes: 800n } : {}),
      ...(version >= 5 ? { isCordoned: false } : {}),
    };
    const response = { throttleTimeMs: 2, ...(version >= 3 ? { errorCode: 0 } : {}), results: [result] };
    const expected = {
      throttleTimeMs: 2, errorCode: version >= 3 ? 0 : 0,
      results: [{
        ...result,
        totalBytes: version >= 4 ? 1000n : -1n,
        usableBytes: version >= 4 ? 800n : -1n,
        isCordoned: false,
      }],
    };
    assert.deepEqual(decodeDescribeLogDirsResponse(version, encodeDescribeLogDirsResponse(version, response)), expected);
  }
  assert.deepEqual(decodeDescribeLogDirsRequest(2, encodeDescribeLogDirsRequest(2, { topics: null })), { topics: null });
});

test('DescribeLogDirs rejects unsupported versions', () => {
  assert.throws(() => encodeDescribeLogDirsRequest(0, { topics: null }), /not supported/);
});
