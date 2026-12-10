import assert from 'node:assert/strict';
import test from 'node:test';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { KafkaCorruptMessageError, KafkaProtocolError } from '../../dist/errors.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import { KafkaFrameDecoder, encodeFrame } from '../../dist/protocol/frame.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import * as protocol from '../../dist/protocol/index.js';

function seededRandom(seed) {
  let state = seed >>> 0;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
}

function randomBytes(random, length) {
  return Uint8Array.from({ length }, () => random() & 0xff);
}

const requestDecoders = Object.entries(protocol)
  .filter(([name, decode]) => /^decode.+Request(?:V\d+)?$/u.test(name) && typeof decode === 'function')
  .sort(([left], [right]) => left.localeCompare(right));
const responseDecoders = Object.entries(protocol)
  .filter(([name, decode]) => /^decode.+Response(?:V\d+)?$/u.test(name) && typeof decode === 'function')
  .sort(([left], [right]) => left.localeCompare(right));

test('Kafka frame decoder handles deterministic malformed streams within its size limit', {
  timeout: 10_000,
}, () => {
  const maxFrameBytes = 128;
  let rejectedStreams = 0;
  let decodedFrames = 0;

  for (const seed of [0x51a7cafe, 0x2b998a13, 0xf00d1234, 0x1ee7c0de]) {
    const random = seededRandom(seed);
    const decoder = new KafkaFrameDecoder(maxFrameBytes);
    for (let iteration = 0; iteration < 1_000; iteration += 1) {
      if (iteration % 100 === 0) {
        decoder.reset();
        const payload = randomBytes(random, random() % 64);
        const frames = decoder.push(encodeFrame(payload, maxFrameBytes));
        assert.deepEqual(frames, [payload]);
        decodedFrames += frames.length;
      }
      const input = randomBytes(random, 1 + random() % 48);
      for (let offset = 0; offset < input.byteLength;) {
        const chunkEnd = Math.min(input.byteLength, offset + 1 + random() % 16);
        try {
          decodedFrames += decoder.push(input.subarray(offset, chunkEnd)).length;
        } catch (cause) {
          assert.ok(cause instanceof KafkaProtocolError, 'malformed frame input should fail as a protocol error');
          rejectedStreams += 1;
          decoder.reset();
        }
        assert.ok(decoder.incompleteFrameBytes <= maxFrameBytes + 4);
        offset = chunkEnd;
      }
    }
  }

  assert.ok(rejectedStreams > 0);
  assert.ok(decodedFrames > 0);
});

test('record batch decoder handles deterministic CRC-valid mutations without runtime faults', {
  timeout: 10_000,
}, () => {
  const validBatch = encodeRecordBatch([
    { key: 'key-a', value: 'value-a', timestamp: 100 },
    { key: 'key-b', value: 'value-b', timestamp: 101 },
    { key: 'key-c', value: null, timestamp: 102 },
  ], 4_096, { baseOffset: 10n, partitionLeaderEpoch: 2, baseTimestamp: 100 });
  let rejectedBatches = 0;
  const baseline = decodeRecordSetWithPosition(validBatch);
  let decodedBatches = baseline.batches.length;
  assert.ok(decodedBatches > 0);

  for (const seed of [0xc001d00d, 0x7a11f00d, 0x4b1d5eed, 0x03c0ffee]) {
    const random = seededRandom(seed);
    for (let iteration = 0; iteration < 1_000; iteration += 1) {
      const candidate = Buffer.from(validBatch);
      const mutationCount = 1 + random() % 4;
      for (let mutation = 0; mutation < mutationCount; mutation += 1) {
        const offset = 21 + random() % (candidate.byteLength - 21);
        candidate[offset] ^= 1 + random() % 0xff;
      }
      candidate.writeUInt32BE(crc32c(candidate.subarray(21)), 17);

      let decoded;
      try {
        decoded = decodeRecordSetWithPosition(candidate);
      } catch (cause) {
        assert.ok(cause instanceof KafkaProtocolError || cause instanceof KafkaCorruptMessageError,
          `malformed record batches should fail with a Kafka protocol error, received ${String(cause)}`);
        rejectedBatches += 1;
        continue;
      }
      assert.ok(decoded.batches.every((batch) => batch.lastOffsetDelta >= 0 && batch.recordCount >= 0));
      decodedBatches += decoded.batches.length;
    }
  }

  assert.ok(rejectedBatches > 0);
  assert.ok(decodedBatches > 0);
});

test('frame decoder fuzz corpus preserves valid fragmented frames', () => {
  const random = seededRandom(0x7f4a7c15);
  const decoder = new KafkaFrameDecoder(256);

  for (let iteration = 0; iteration < 256; iteration += 1) {
    const payload = randomBytes(random, random() % 128);
    const frame = encodeFrame(payload, 256);
    const frames = [];
    for (let offset = 0; offset < frame.byteLength;) {
      const chunkEnd = Math.min(frame.byteLength, offset + 1 + random() % 23);
      frames.push(...decoder.push(frame.subarray(offset, chunkEnd)));
      offset = chunkEnd;
    }
    assert.deepEqual(frames, [payload]);
    assert.equal(decoder.incompleteFrameBytes, 0);
  }
});

test('exported Kafka request decoders reject malformed inputs without runtime faults', {
  timeout: 10_000,
}, () => {
  const random = seededRandom(0x5eed1234);
  let attempts = 0;
  let rejectedRequests = 0;

  assert.ok(requestDecoders.length >= 70, 'the fuzz pass should include the exported request decoder set');
  for (const [name, decode] of requestDecoders) {
    assert.ok(decode.length === 1 || decode.length === 2, `${name} has an unsupported decoder signature`);
    for (let iteration = 0; iteration < 256; iteration += 1) {
      const body = randomBytes(random, random() % 128);
      try {
        if (decode.length === 1) {
          decode(body);
        } else {
          decode(random() % 25, body);
        }
      } catch (cause) {
        assert.ok(cause instanceof KafkaProtocolError || cause instanceof KafkaCorruptMessageError,
          `${name} should reject malformed input with a Kafka error, received ${String(cause)}`);
        rejectedRequests += 1;
      }
      attempts += 1;
    }
  }

  assert.equal(attempts, requestDecoders.length * 256);
  assert.ok(rejectedRequests > 0);
});

test('exported Kafka response decoders reject malformed inputs without runtime faults', {
  timeout: 10_000,
}, () => {
  const random = seededRandom(0xa11ce55);
  let attempts = 0;
  let rejectedResponses = 0;

  assert.ok(responseDecoders.length >= 100, 'the fuzz pass should include the exported response decoder set');
  for (const [name, decode] of responseDecoders) {
    assert.ok(decode.length === 1 || decode.length === 2, `${name} has an unsupported decoder signature`);
    for (let iteration = 0; iteration < 256; iteration += 1) {
      const body = randomBytes(random, random() % 128);
      try {
        if (name === 'decodeApiVersionsResponse') {
          const correlationId = random() | 0;
          const frameBody = new KafkaEncoder().writeInt32(correlationId).writeRawBytes(body).toUint8Array();
          decode(encodeFrame(frameBody), correlationId);
        } else if (decode.length === 1) {
          decode(body);
        } else {
          decode(random() % 25, body);
        }
      } catch (cause) {
        assert.ok(cause instanceof KafkaProtocolError || cause instanceof KafkaCorruptMessageError,
          `${name} should reject malformed input with a Kafka error, received ${String(cause)}`);
        rejectedResponses += 1;
      }
      attempts += 1;
    }
  }

  assert.equal(attempts, responseDecoders.length * 256);
  assert.ok(rejectedResponses > 0);
});
