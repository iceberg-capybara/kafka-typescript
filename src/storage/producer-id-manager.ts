import { KafkaProtocolError } from '../errors.js';

const maxProducerId = 0x7fff_ffff_ffff_ffffn;

export interface KafkaProducerIdRange {
  readonly producerIdStart: bigint;
  readonly producerIdLen: number;
}

export type KafkaProducerIdRangeAllocator = () => Promise<KafkaProducerIdRange>;

export class KafkaProducerIdManager {
  private nextProducerId = 0n;
  private producerIdEnd = 0n;
  private tail: Promise<void> = Promise.resolve();
  private closed = false;

  private constructor(
    private readonly allocateRange: KafkaProducerIdRangeAllocator,
  ) {}

  static open(allocateRange: KafkaProducerIdRangeAllocator): KafkaProducerIdManager {
    return new KafkaProducerIdManager(allocateRange);
  }

  allocate(): Promise<bigint> {
    const operation = this.tail.then(async () => {
      if (this.closed) {
        throw new KafkaProtocolError('Kafka producer ID manager is closed');
      }
      if (this.nextProducerId >= this.producerIdEnd) {
        const range = await this.allocateRange();
        if (this.closed) {
          throw new KafkaProtocolError('Kafka producer ID manager is closed');
        }
        if (!Number.isSafeInteger(range.producerIdLen) || range.producerIdLen < 1 ||
          range.producerIdLen > 0x7fff_ffff || range.producerIdStart < this.producerIdEnd ||
          range.producerIdStart < 0n || range.producerIdStart > maxProducerId ||
          range.producerIdStart + BigInt(range.producerIdLen) > maxProducerId) {
          throw new KafkaProtocolError('Kafka controller returned an invalid or overlapping producer ID range');
        }
        this.nextProducerId = range.producerIdStart;
        this.producerIdEnd = range.producerIdStart + BigInt(range.producerIdLen);
      }
      const producerId = this.nextProducerId;
      this.nextProducerId += 1n;
      return producerId;
    });
    this.tail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.tail;
  }
}
