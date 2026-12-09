import { createConnection, isIP, type Socket } from 'node:net';
import { connect as connectTls, type ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import { KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { KafkaDecoder } from '../protocol/codec.js';
import { KafkaFrameDecoder } from '../protocol/frame.js';
import {
  decodeResponseBody,
  encodeRequestFrame,
  type ResponseHeaderVersion,
} from '../protocol/frame.js';

export interface KafkaConnectionOptions {
  readonly host: string;
  readonly port: number;
  readonly clientId: string;
  readonly connectionTimeoutMs: number;
  readonly requestTimeoutMs: number;
  readonly maxFrameBytes?: number;
  readonly tls?: KafkaTLSOptions;
}

export type KafkaTLSOptions = Omit<TlsConnectionOptions, 'host' | 'path' | 'port'>;

export interface KafkaRequestOptions {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly body: Uint8Array;
  readonly requestHeaderVersion: 0 | 1 | 2;
  readonly responseHeaderVersion: ResponseHeaderVersion;
}

interface PendingRequest {
  readonly correlationId: number;
  readonly responseHeaderVersion: ResponseHeaderVersion;
  readonly resolve: (response: KafkaResponse) => void;
  readonly reject: (error: Error) => void;
  readonly timer: ReturnType<typeof setTimeout>;
}

export interface KafkaResponse {
  readonly correlationId: number;
  readonly body: Uint8Array;
}

const int32Max = 0x7fff_ffff;

export class KafkaConnection {
  private socket: Socket | undefined;
  private state: 'new' | 'connecting' | 'connected' | 'closed' = 'new';
  private correlationId = 1;
  private readonly pending = new Map<number, PendingRequest>();
  private readonly frameDecoder: KafkaFrameDecoder;
  private connectTimer: ReturnType<typeof setTimeout> | undefined;
  private connectResolve: (() => void) | undefined;
  private connectReject: ((error: Error) => void) | undefined;

  constructor(private readonly options: KafkaConnectionOptions) {
    this.frameDecoder = new KafkaFrameDecoder(options.maxFrameBytes);
  }

  get connected(): boolean {
    return this.state === 'connected';
  }

  connect(): Promise<void> {
    if (this.state === 'connected') {
      return Promise.resolve();
    }
    if (this.state !== 'new') {
      return Promise.reject(new KafkaTransportError('Kafka connection cannot be reopened'));
    }
    this.state = 'connecting';
    const socket = this.options.tls
      ? connectTls({
        ...this.options.tls,
        host: this.options.host,
        port: this.options.port,
        ...(this.options.tls.servername === undefined && isIP(this.options.host) === 0
          ? { servername: this.options.host }
          : {}),
      })
      : createConnection({ host: this.options.host, port: this.options.port });
    socket.setNoDelay(true);
    socket.setKeepAlive(true);
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('error', (error) => this.fail(this.socketError(error)));
    socket.on('close', () => {
      if (this.state !== 'closed') {
        this.fail(new KafkaTransportError(
          `Kafka broker ${this.address()} closed the connection`,
        ));
      }
    });
    socket.once(this.options.tls ? 'secureConnect' : 'connect', () => {
      if (this.state !== 'connecting') {
        return;
      }
      this.clearConnectTimer();
      this.state = 'connected';
      this.connectResolve?.();
      this.connectResolve = undefined;
      this.connectReject = undefined;
    });
    this.socket = socket;
    return new Promise((resolve, reject) => {
      this.connectResolve = resolve;
      this.connectReject = reject;
      this.connectTimer = setTimeout(() => {
        this.fail(new KafkaTransportError(
          `Connection to Kafka broker ${this.address()} timed out`,
        ));
      }, this.options.connectionTimeoutMs);
    });
  }

  request(options: KafkaRequestOptions): Promise<KafkaResponse> {
    if (!this.connected || !this.socket) {
      return Promise.reject(new KafkaTransportError('Kafka connection is not ready'));
    }
    const correlationId = this.nextCorrelationId();
    const frame = this.encodeRequestFrame(options, correlationId);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.fail(new KafkaTransportError(
          `Kafka API ${options.apiKey} request timed out at ${this.address()}`,
        ));
      }, this.options.requestTimeoutMs);
      this.pending.set(correlationId, {
        correlationId,
        responseHeaderVersion: options.responseHeaderVersion,
        resolve,
        reject,
        timer,
      });
      try {
        this.socket!.write(frame, (error) => {
          if (error) {
            this.fail(this.socketError(error));
          }
        });
      } catch (cause) {
        this.fail(this.socketError(cause));
      }
    });
  }

  send(options: KafkaRequestOptions): Promise<void> {
    if (!this.connected || !this.socket) {
      return Promise.reject(new KafkaTransportError('Kafka connection is not ready'));
    }
    const correlationId = this.nextCorrelationId();
    const frame = this.encodeRequestFrame(options, correlationId);
    const socket = this.socket;
    return new Promise((resolve, reject) => {
      try {
        socket.write(frame, (cause) => {
          if (cause) {
            const error = this.socketError(cause);
            this.fail(error);
            reject(error);
            return;
          }
          resolve();
        });
      } catch (cause) {
        const error = this.socketError(cause);
        this.fail(error);
        reject(error);
      }
    });
  }

  close(): void {
    if (this.state === 'closed') {
      return;
    }
    const wasConnecting = this.state === 'connecting';
    this.state = 'closed';
    this.clearConnectTimer();
    if (wasConnecting) {
      const error = new KafkaTransportError('Kafka connection closed while connecting');
      this.connectReject?.(error);
      this.connectResolve = undefined;
      this.connectReject = undefined;
    }
    this.frameDecoder.reset();
    this.rejectPending(new KafkaTransportError('Kafka connection closed'));
    const socket = this.socket;
    this.socket = undefined;
    socket?.end();
  }

  private onData(chunk: Uint8Array): void {
    try {
      for (const frame of this.frameDecoder.push(chunk)) {
        const correlationId = new KafkaDecoder(frame).readInt32();
        const pending = this.pending.get(correlationId);
        if (!pending) {
          throw new KafkaProtocolError(
            `Kafka response has unknown correlation ID ${correlationId}`,
          );
        }
        const body = decodeResponseBody(
          frame,
          pending.correlationId,
          pending.responseHeaderVersion,
        );
        this.pending.delete(correlationId);
        clearTimeout(pending.timer);
        pending.resolve({ correlationId, body });
      }
    } catch (cause) {
      const error = cause instanceof Error
        ? cause
        : new KafkaProtocolError('Kafka response could not be decoded', { cause });
      this.fail(error);
    }
  }

  private fail(error: Error): void {
    if (this.state === 'closed') {
      return;
    }
    const wasConnecting = this.state === 'connecting';
    this.state = 'closed';
    this.clearConnectTimer();
    this.frameDecoder.reset();
    if (wasConnecting) {
      this.connectReject?.(error);
      this.connectResolve = undefined;
      this.connectReject = undefined;
    }
    this.rejectPending(error);
    this.socket?.destroy();
    this.socket = undefined;
  }

  private rejectPending(error: Error): void {
    for (const request of this.pending.values()) {
      clearTimeout(request.timer);
      request.reject(error);
    }
    this.pending.clear();
  }

  private nextCorrelationId(): number {
    const value = this.correlationId;
    this.correlationId = value === int32Max ? 1 : value + 1;
    return value;
  }

  private encodeRequestFrame(options: KafkaRequestOptions, correlationId: number): Uint8Array {
    return encodeRequestFrame({
      apiKey: options.apiKey,
      apiVersion: options.apiVersion,
      correlationId,
      clientId: this.options.clientId,
      headerVersion: options.requestHeaderVersion,
    }, options.body, this.options.maxFrameBytes);
  }

  private clearConnectTimer(): void {
    if (this.connectTimer !== undefined) {
      clearTimeout(this.connectTimer);
      this.connectTimer = undefined;
    }
  }

  private socketError(cause: unknown): KafkaTransportError {
    return new KafkaTransportError(`Kafka socket ${this.address()} failed`, { cause });
  }

  private address(): string {
    const host = this.options.host.includes(':')
      ? `[${this.options.host}]`
      : this.options.host;
    return `${host}:${this.options.port}`;
  }
}
