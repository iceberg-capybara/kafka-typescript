export interface KafkaLogEvent {
  readonly level: 'warn';
  readonly component: 'storage';
  readonly message: string;
  readonly cause: unknown;
}

export type KafkaLogHandler = (event: KafkaLogEvent) => void | Promise<void>;
