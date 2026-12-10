import { debuglog } from 'node:util';

export interface KafkaLogEvent {
  readonly level: 'warn';
  readonly component: 'broker' | 'client' | 'replica' | 'storage';
  readonly message: string;
  readonly cause: unknown;
}

export type KafkaLogHandler = (event: KafkaLogEvent) => void | Promise<void>;

export interface KafkaClientRequestEvent {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly requestBodyBytes: number;
  readonly responseBodyBytes: number;
  readonly durationMs: number;
  readonly succeeded: boolean;
  readonly failure?: unknown;
}

export type KafkaClientRequestObserver = (event: KafkaClientRequestEvent) => void | Promise<void>;

const logObserverDebug = debuglog('kafka:observability');

export function emitKafkaLog(onLog: KafkaLogHandler | undefined, event: KafkaLogEvent): void {
  if (!onLog) {
    console.warn(event.message, event.cause);
    return;
  }
  try {
    void Promise.resolve(onLog(event)).catch((cause: unknown) => {
      logObserverDebug('log observer failed: %O', cause);
    });
  } catch (cause) {
    logObserverDebug('log observer failed: %O', cause);
  }
}
