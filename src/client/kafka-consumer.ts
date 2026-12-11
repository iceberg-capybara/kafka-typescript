import { KafkaConsumerFetch } from './kafka-consumer-fetch.js';
export type { KafkaConsumerOptions, KafkaConsumerPollOptions, KafkaConsumerRebalanceCallback, KafkaConsumerRebalanceListener, KafkaConsumerPartition, KafkaConsumerOffsetCommit, KafkaConsumerHeader, KafkaConsumerRecord } from './kafka-consumer-shared.js';

export class KafkaConsumer extends KafkaConsumerFetch {}
