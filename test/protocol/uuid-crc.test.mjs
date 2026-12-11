import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { decodeKafkaUuid, encodeKafkaUuid } from '../../dist/protocol/uuid.js';

function referenceCrc32c(bytes) {
  let crc = 0xffff_ffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc & 1) === 1 ? (crc >>> 1) ^ 0x82f6_3b78 : crc >>> 1;
    }
  }
  return (crc ^ 0xffff_ffff) >>> 0;
}

test('Kafka UUIDs encode and decode base64url UUID values', () => {
  const value = 'AQEBAQEBAQEBAQEBAQEBAQ';
  assert.equal(decodeKafkaUuid(encodeKafkaUuid(value, 'fixture'), 'fixture'), value);
  assert.throws(() => encodeKafkaUuid('invalid', 'fixture'), KafkaProtocolError);
  assert.throws(() => decodeKafkaUuid(new Uint8Array(15), 'fixture'), KafkaProtocolError);
});

test('CRC32C matches the Castagnoli check value', () => {
  assert.equal(crc32c(Buffer.from('123456789')), 0xe3069283);
  assert.equal(crc32c(new Uint8Array()), 0);
});

test('CRC32C matches the bitwise reference across offsets and slicing boundaries', () => {
  const bytes = Uint8Array.from({ length: 65_536 }, (_, index) => (index * 73 + 19) & 0xff);
  const lengths = new Set([...Array.from({ length: 129 }, (_, length) => length), 255, 256, 257, 1023, 1024, bytes.length]);

  for (let offset = 0; offset < 8; offset += 1) {
    for (const length of lengths) {
      if (offset + length > bytes.length) {continue;}
      const view = bytes.subarray(offset, offset + length);
      assert.equal(crc32c(view), referenceCrc32c(view), `offset ${offset}, length ${length}`);
    }
  }
});

test('CRC32C supports incremental checksums across chunks', () => {
  const bytes = Uint8Array.from({ length: 8_193 }, (_, index) => (index * 31 + 7) & 0xff);
  const split = 4_097;
  const firstChecksum = crc32c(bytes.subarray(0, split));
  const checksum = crc32c(bytes.subarray(split), firstChecksum);
  assert.equal(checksum, crc32c(bytes));
});
