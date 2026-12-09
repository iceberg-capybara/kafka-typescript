import { KafkaProtocolError } from '../errors.js';

export function encodeKafkaUuid(value: string, label: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(`${label} must be a 16-byte base64url UUID`);
  }
  return Uint8Array.from(bytes);
}

export function decodeKafkaUuid(value: Uint8Array, label: string): string {
  if (value.byteLength !== 16) {
    throw new KafkaProtocolError(`${label} must be a 16-byte UUID`);
  }
  return Buffer.from(value).toString('base64url');
}
