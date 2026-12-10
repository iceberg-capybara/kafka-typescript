import type { Socket } from 'node:net';
import { performance } from 'node:perf_hooks';
import { debuglog } from 'node:util';
import { KafkaFrameDecoder, requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import {
  createKafkaSaslSession,
  type KafkaSaslMechanismName,
  type KafkaSaslSession,
} from './scram-authenticator.js';
import { offsetFetchApiKey } from '../protocol/consumer.js';
import { decodeProduceResponse, encodeProduceResponse } from '../protocol/produce.js';
import { decodeBrokerRequest, encodeBrokerResponse } from './protocol.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaClientTelemetryManager } from './client-telemetry-manager.js';
import type { KafkaShareFetchManager } from './share-fetch-manager.js';
import { bufferedRequestFrameOverheadBytes } from './resource-limits.js';

export interface KafkaRequestQuotaContext {
  throttleTimeMs: number;
  awaitedWaitMs: number;
  reserveResponseBytes?: (bytes: number) => Promise<void>;
  releaseResponseBytes?: (bytes: number) => void;
}

export type KafkaBrokerListener = 'broker' | 'controller';

export interface KafkaBrokerRequestEvent {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly listener: KafkaBrokerListener;
  readonly requestBytes: number;
  readonly durationMs: number;
  readonly throttleTimeMs: number;
  readonly responseBytes: number;
  readonly succeeded: boolean;
  readonly failure?: unknown;
}

type KafkaBrokerRequest = ReturnType<typeof decodeBrokerRequest>;

type KafkaBrokerDispatch = (
  request: KafkaBrokerRequest,
  signal: AbortSignal,
  listener: KafkaBrokerListener,
  clientHost: string,
  connectionId: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
) => Promise<Uint8Array | null>;

interface KafkaBrokerConnectionManagerOptions {
  readonly maxRequestBytes: number;
  readonly maxUnauthenticatedRequestBytes: number;
  readonly maxBufferedRequestBytes: number;
  readonly maxBufferedRequestBytesPerIp: number;
  readonly maxBufferedResponseBytes: number;
  readonly maxBufferedResponseBytesPerIp: number;
  readonly maxResponseBytes: number;
  readonly responseWriteTimeoutMs: number;
  readonly maxConnections: number;
  readonly maxConnectionsPerIp: number;
  readonly connectionsMaxIdleMs: number;
  readonly requestReceiveTimeoutMs: number;
  readonly saslMechanisms: readonly KafkaSaslMechanismName[];
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly clientTelemetryManager: KafkaClientTelemetryManager;
  readonly onRequest?: (event: KafkaBrokerRequestEvent) => void;
  readonly canAcceptConnection: (listener: KafkaBrokerListener) => boolean;
  readonly isClosing: () => boolean;
  readonly applyTlsClientPrincipal: (
    socket: Socket,
    saslSession: KafkaSaslSession,
    listener: KafkaBrokerListener,
  ) => Promise<boolean>;
  readonly getShareFetchManager: () => KafkaShareFetchManager | undefined;
  readonly dispatch: KafkaBrokerDispatch;
  readonly acceptWithQuota: (socket: Socket, listener: KafkaBrokerListener) => Promise<void>;
}

const brokerRequestDebug = debuglog('kafka:broker-request');

interface KafkaResponseBudgetWaiter {
  readonly bytes: number;
  readonly address: string;
  readonly signal: AbortSignal;
  readonly resolve: () => void;
  readonly reject: (cause: Error) => void;
  readonly onAbort: () => void;
}

interface KafkaRequestBudgetWaiter {
  readonly bytes: number;
  readonly address: string;
  readonly signal: AbortSignal;
  readonly resolve: () => void;
  readonly reject: (cause: Error) => void;
  readonly onAbort: () => void;
  timeout: ReturnType<typeof setTimeout> | undefined;
}

export class KafkaBrokerConnectionManager {
  private readonly sockets = new Set<Socket>();
  private bufferedRequestBytesValue = 0;
  private bufferedResponseBytesValue = 0;
  private readonly requestBudgetWaiters: KafkaRequestBudgetWaiter[] = [];
  private readonly responseBudgetWaiters: KafkaResponseBudgetWaiter[] = [];
  private readonly bufferedRequestBytesByAddress = new Map<string, number>();
  private readonly bufferedResponseBytesByAddress = new Map<string, number>();
  readonly brokerSockets = new Set<Socket>();
  private readonly connectionAddresses = new WeakMap<Socket, string>();
  private readonly connectionsByIp = new Map<string, number>();
  readonly requestTasks = new Set<Promise<void>>();

  constructor(private readonly options: KafkaBrokerConnectionManagerOptions) {}

  accept(socket: Socket, listener: KafkaBrokerListener): void {
    socket.pause();
    if (!this.reserveConnection(socket)) {
      socket.destroy();
      return;
    }
    socket.once('close', () => this.releaseConnection(socket));
    socket.on('timeout', () => socket.destroy());
    this.setConnectionIdleTimeout(socket, this.options.connectionsMaxIdleMs);
    const onPendingError = (): void => {
      this.releaseConnection(socket);
      socket.destroy();
    };
    socket.once('error', onPendingError);
    void this.options.acceptWithQuota(socket, listener).then(
      () => socket.off('error', onPendingError),
      (cause: unknown) => {
        socket.off('error', onPendingError);
        brokerRequestDebug('connection setup failed: %O', cause);
        socket.destroy();
      },
    );
  }

  async acceptWithQuota(socket: Socket, listener: KafkaBrokerListener): Promise<void> {
    if (socket.destroyed || this.options.isClosing() || !this.options.canAcceptConnection(listener)) {
      socket.destroy();
      return;
    }
    if (!await this.options.clientQuotaManager.recordConnectionCreation(socket.remoteAddress ?? '')) {
      socket.destroy();
      return;
    }
    if (socket.destroyed || this.options.isClosing() || !this.options.canAcceptConnection(listener)) {
      socket.destroy();
      return;
    }
    this.sockets.add(socket);
    if (listener === 'broker') {
      this.brokerSockets.add(socket);
    }
    socket.setNoDelay(true);
    const abortController = new AbortController();
    const address = this.connectionAddresses.get(socket) ?? this.connectionAddressKey(socket.remoteAddress ?? '');
    const connectionId = (socket.remoteAddress ?? '') + ':' + String(socket.remotePort ?? 0);
    const saslSession = createKafkaSaslSession(listener === 'broker' ? this.options.saslMechanisms : []);
    if (!await this.options.applyTlsClientPrincipal(socket, saslSession, listener)) {
      socket.destroy();
      return;
    }
    const decoder = new KafkaFrameDecoder(() =>
      saslSession.required && !saslSession.authenticated
        ? this.options.maxUnauthenticatedRequestBytes
        : this.options.maxRequestBytes);
    let requestTail: Promise<void> = Promise.resolve();
    let queuedRequests = 0;
    let connectionBufferedRequestBytes = 0;
    let queuedRequestBytes = 0;
    const pendingInputChunks: Uint8Array[] = [];
    let processingInputChunks = false;
    let incompleteFrameTimer: ReturnType<typeof setTimeout> | undefined;
    const clearIncompleteFrameTimer = (): void => {
      if (incompleteFrameTimer !== undefined) {
        clearTimeout(incompleteFrameTimer);
        incompleteFrameTimer = undefined;
      }
    };
    const scheduleIncompleteFrameTimer = (): void => {
      if (!decoder.hasIncompleteFrame || this.options.requestReceiveTimeoutMs === 0) {
        clearIncompleteFrameTimer();
        return;
      }
      if (incompleteFrameTimer !== undefined) {
        return;
      }
      incompleteFrameTimer = setTimeout(() => {
        incompleteFrameTimer = undefined;
        brokerRequestDebug(
          'incomplete Kafka frame timed out after %d ms with %d bytes buffered',
          this.options.requestReceiveTimeoutMs,
          decoder.incompleteFrameBytes,
        );
        socket.destroy();
      }, this.options.requestReceiveTimeoutMs);
      incompleteFrameTimer.unref?.();
    };
    const releaseUnqueuedRequestBytes = (): void => {
      const bytes = connectionBufferedRequestBytes - queuedRequestBytes;
      if (bytes > 0) {
        connectionBufferedRequestBytes -= bytes;
        this.releaseBufferedRequestBytes(bytes, address);
      }
    };
    const refreshIdleTimeout = (): void => {
      this.setConnectionIdleTimeout(socket,
        queuedRequests === 0 ? this.options.connectionsMaxIdleMs : 0);
    };
    refreshIdleTimeout();
    const processInputChunk = async (chunk: Uint8Array): Promise<void> => {
      if (socket.destroyed || abortController.signal.aborted || this.options.isClosing()) {
        return;
      }
      const chunkReservation = chunk.byteLength * 2;
      if (chunkReservation > this.options.maxBufferedRequestBytes - connectionBufferedRequestBytes) {
        throw new Error('Kafka request exceeds the aggregate request buffer limit for one connection');
      }
      await this.reserveBufferedRequestBytes(chunkReservation, abortController.signal,
        this.options.requestReceiveTimeoutMs, address);
      connectionBufferedRequestBytes += chunkReservation;
      let frames: Uint8Array[];
      try {
        frames = decoder.push(chunk);
      } catch (cause) {
        brokerRequestDebug('request frame decode failed: %O', cause);
        clearIncompleteFrameTimer();
        releaseUnqueuedRequestBytes();
        throw cause;
      }
      if (frames.length === 0) {
        scheduleIncompleteFrameTimer();
      } else {
        clearIncompleteFrameTimer();
      }
      const frameOverheadBytes = frames.length * bufferedRequestFrameOverheadBytes;
      if (!Number.isSafeInteger(frameOverheadBytes) ||
        frameOverheadBytes > this.options.maxBufferedRequestBytes - connectionBufferedRequestBytes) {
        throw new Error('Kafka request frames exceed the aggregate request buffer limit');
      }
      await this.reserveBufferedRequestBytes(frameOverheadBytes, abortController.signal,
        this.options.requestReceiveTimeoutMs, address);
      connectionBufferedRequestBytes += frameOverheadBytes;
      for (const frame of frames) {
        const frameReservation = (frame.byteLength + 4) * 2 + bufferedRequestFrameOverheadBytes;
        queuedRequestBytes += frameReservation;
        queuedRequests += 1;
        let requestLabel = 'Kafka request frame';
        const requestTask = requestTail.then(async () => {
          if (socket.destroyed || abortController.signal.aborted) {
            return;
          }
          if (frame.byteLength >= 4) {
            const header = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
            const apiKey = header.getInt16(0);
            const apiVersion = header.getInt16(2);
            if (apiKey === offsetFetchApiKey) {
              const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
              requestLabel = 'Kafka API ' + apiKey + ' v' + apiVersion + ' header v' + headerVersion;
              brokerRequestDebug(
                'OffsetFetch frame received: apiVersion=%d expectedHeaderVersion=%d frameBytes=%d',
                apiVersion,
                headerVersion,
                frame.byteLength,
              );
            }
          }
          const request = decodeBrokerRequest(frame);
          requestLabel = 'Kafka API ' + request.apiKey + ' v' + request.apiVersion;
          if (saslSession.reauthenticationDeadlineMs !== undefined &&
            performance.now() >= saslSession.reauthenticationDeadlineMs &&
            request.apiKey !== 17 && request.apiKey !== 36) {
            throw new Error('Kafka SASL session expired; re-authentication is required');
          }
          if (request.apiKey === offsetFetchApiKey) {
            brokerRequestDebug(
              'OffsetFetch header decoded: apiVersion=%d headerVersion=%d clientId=%s bodyBytes=%d',
              request.apiVersion,
              requestHeaderVersionForApi(request.apiKey, request.apiVersion),
              request.clientId ?? '<null>',
              request.body.byteLength,
            );
          }
          const requestStartedAt = performance.now();
          let responseMemoryBytes = 0;
          const quotaContext: KafkaRequestQuotaContext = {
            throttleTimeMs: 0,
            awaitedWaitMs: 0,
            reserveResponseBytes: async (bytes) => {
              const waitStartedAt = performance.now();
              await this.reserveBufferedResponseBytes(bytes, abortController.signal, address);
              quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
              responseMemoryBytes += bytes;
            },
            releaseResponseBytes: (bytes) => {
              const releasedBytes = Math.min(responseMemoryBytes, Math.max(0, bytes));
              responseMemoryBytes -= releasedBytes;
              this.releaseBufferedResponseBytes(releasedBytes, address);
            },
          };
          const requestBytes = request.body.byteLength;
          let responseBytes = 0;
          let succeeded = false;
          let failure: unknown;
          try {
            const body = await this.options.dispatch(
              request,
              abortController.signal,
              listener,
              socket.remoteAddress ?? '',
              connectionId,
              saslSession,
              quotaContext,
            );
            if (request.apiKey === 36 && saslSession.authenticated && !saslSession.failed) {
              saslSession.reauthenticationDeadlineMs = saslSession.sessionLifetimeMs > 0
                ? performance.now() + saslSession.sessionLifetimeMs
                : undefined;
            }
            const requestThrottleTimeMs = this.options.clientQuotaManager.recordRequestTime(
              saslSession.principal,
              request.clientId,
              Math.max(0, performance.now() - requestStartedAt - quotaContext.awaitedWaitMs),
            );
            quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, requestThrottleTimeMs);
            const responseBody = body === null
              ? null
              : setResponseThrottleTime(
                request.apiKey,
                request.apiVersion,
                body,
                quotaContext.throttleTimeMs,
              );
            succeeded = true;
            await waitForQuotaThrottle(quotaContext.throttleTimeMs, abortController.signal);
            if (responseBody !== null && !socket.destroyed) {
              const responseFrame = encodeBrokerResponse(
                request.correlationId,
                responseBody,
                this.options.maxResponseBytes,
                responseHeaderVersionForApi(request.apiKey, request.apiVersion) === 1,
              );
              responseBytes = responseFrame.byteLength;
              await this.writeResponse(socket, responseFrame);
              if (saslSession.failed && !socket.destroyed) {
                socket.end();
              }
            }
          } catch (cause) {
            failure = cause;
            throw cause;
          } finally {
            if (responseMemoryBytes > 0) {
              quotaContext.releaseResponseBytes?.(responseMemoryBytes);
            }
            if (this.options.onRequest) {
              try {
                void Promise.resolve(this.options.onRequest({
                  apiKey: request.apiKey,
                  apiVersion: request.apiVersion,
                  listener,
                  requestBytes,
                  durationMs: Math.max(
                    0,
                    performance.now() - requestStartedAt - quotaContext.awaitedWaitMs,
                  ),
                  throttleTimeMs: quotaContext.throttleTimeMs,
                  responseBytes,
                  succeeded,
                  ...(failure === undefined ? {} : { failure }),
                })).catch((cause: unknown) => {
                  brokerRequestDebug('request observer failed: %O', cause);
                });
              } catch (cause) {
                brokerRequestDebug('request observer failed: %O', cause);
              }
            }
          }
        }).catch((cause: unknown) => {
          brokerRequestDebug('%s failed: %O', requestLabel, cause);
          socket.destroy();
        });
        requestTail = requestTask;
        this.requestTasks.add(requestTask);
        const finishRequest = (): void => {
          this.requestTasks.delete(requestTask);
          queuedRequests -= 1;
          queuedRequestBytes -= frameReservation;
          connectionBufferedRequestBytes -= frameReservation;
          this.releaseBufferedRequestBytes(frameReservation, address);
          if (queuedRequests === 0 && !socket.destroyed && !this.options.isClosing()) {
            refreshIdleTimeout();
          }
        };
        void requestTask.then(finishRequest, finishRequest);
      }
      if (frames.length > 0) {
        await requestTail;
      }
    };
    const processPendingInputChunks = (): void => {
      if (processingInputChunks) {
        return;
      }
      processingInputChunks = true;
      void (async () => {
        while (pendingInputChunks.length > 0 && !socket.destroyed && !this.options.isClosing()) {
          const chunk = pendingInputChunks.shift();
          if (chunk) {
            await processInputChunk(chunk);
          }
        }
      })().catch((cause: unknown) => {
        brokerRequestDebug('Kafka request buffer processing failed: %O', cause);
        socket.destroy();
      }).finally(() => {
        processingInputChunks = false;
        if (pendingInputChunks.length > 0 && !socket.destroyed && !this.options.isClosing()) {
          processPendingInputChunks();
          return;
        }
        if (!socket.destroyed && !this.options.isClosing()) {
          scheduleIncompleteFrameTimer();
          refreshIdleTimeout();
          socket.resume();
        }
      });
    };
    socket.on('data', (chunk) => {
      this.setConnectionIdleTimeout(socket, 0);
      if (this.options.isClosing()) {
        socket.destroy();
        return;
      }
      socket.pause();
      pendingInputChunks.push(chunk);
      processPendingInputChunks();
    });
    socket.on('close', () => {
      clearIncompleteFrameTimer();
      pendingInputChunks.length = 0;
      releaseUnqueuedRequestBytes();
      abortController.abort();
      this.releaseConnection(socket);
      void this.options.getShareFetchManager()?.connectionClosed(connectionId);
      this.options.clientTelemetryManager.onDisconnect(connectionId);
    });
    socket.on('error', () => {
      clearIncompleteFrameTimer();
      pendingInputChunks.length = 0;
      releaseUnqueuedRequestBytes();
      abortController.abort();
      this.releaseConnection(socket);
      void this.options.getShareFetchManager()?.connectionClosed(connectionId);
      this.options.clientTelemetryManager.onDisconnect(connectionId);
    });
    socket.resume();
  }

  closeConnections(): void {
    for (const socket of this.sockets) {
      this.releaseConnection(socket);
      socket.destroy();
    }
    this.sockets.clear();
  }

  private reserveConnection(socket: Socket): boolean {
    if (this.sockets.size >= this.options.maxConnections) {
      return false;
    }
    const address = this.connectionAddressKey(socket.remoteAddress ?? '');
    const currentForAddress = this.connectionsByIp.get(address) ?? 0;
    if (currentForAddress >= this.options.maxConnectionsPerIp) {
      return false;
    }
    this.sockets.add(socket);
    this.connectionAddresses.set(socket, address);
    this.connectionsByIp.set(address, currentForAddress + 1);
    return true;
  }

  private releaseConnection(socket: Socket): void {
    this.sockets.delete(socket);
    this.brokerSockets.delete(socket);
    const address = this.connectionAddresses.get(socket);
    if (address === undefined) {
      return;
    }
    this.connectionAddresses.delete(socket);
    const currentForAddress = this.connectionsByIp.get(address) ?? 0;
    if (currentForAddress <= 1) {
      this.connectionsByIp.delete(address);
    } else {
      this.connectionsByIp.set(address, currentForAddress - 1);
    }
  }

  private connectionAddressKey(remoteAddress: string): string {
    const mappedIpv4 = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/iu.exec(remoteAddress)?.[1];
    return (mappedIpv4 ?? remoteAddress) || '<unknown>';
  }

  private reserveBufferedRequestBytes(
    bytes: number,
    signal: AbortSignal,
    timeoutMs: number,
    address = '',
  ): Promise<void> {
    if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.options.maxBufferedRequestBytes) {
      return Promise.reject(new Error('Kafka request reservation exceeds the aggregate request buffer limit'));
    }
    if (bytes > this.options.maxBufferedRequestBytesPerIp) {
      return Promise.reject(new Error('Kafka request reservation exceeds the per-IP request buffer limit'));
    }
    if (bytes === 0) {
      return Promise.resolve();
    }
    if (signal.aborted) {
      return Promise.reject(new Error('Kafka request reservation was aborted'));
    }
    if (this.requestBudgetWaiters.length === 0 && this.canReserveRequestBytes(bytes, address)) {
      this.reserveRequestBytes(bytes, address);
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const rejectWaiter = (cause: Error): void => {
        const index = this.requestBudgetWaiters.indexOf(waiter);
        if (index < 0) {
          return;
        }
        this.requestBudgetWaiters.splice(index, 1);
        if (waiter.timeout !== undefined) {
          clearTimeout(waiter.timeout);
          waiter.timeout = undefined;
        }
        signal.removeEventListener('abort', waiter.onAbort);
        reject(cause);
        this.processRequestBudgetWaiters();
      };
      const onAbort = (): void => rejectWaiter(new Error('Kafka request reservation was aborted'));
      const waiter: KafkaRequestBudgetWaiter = {
        bytes,
        address,
        signal,
        resolve,
        reject,
        onAbort,
        timeout: undefined,
      };
      this.requestBudgetWaiters.push(waiter);
      signal.addEventListener('abort', onAbort, { once: true });
      if (timeoutMs > 0) {
        waiter.timeout = setTimeout(() => {
          rejectWaiter(new Error('Kafka request buffer wait timed out'));
        }, timeoutMs);
        waiter.timeout.unref?.();
      }
      if (signal.aborted) {
        onAbort();
      } else {
        this.processRequestBudgetWaiters();
      }
    });
  }

  private releaseBufferedRequestBytes(bytes: number, address = ''): void {
    const releasedBytes = Math.min(this.bufferedRequestBytesValue, Math.max(0, bytes));
    this.bufferedRequestBytesValue -= releasedBytes;
    this.releaseAddressBytes(this.bufferedRequestBytesByAddress, address, releasedBytes);
    this.processRequestBudgetWaiters();
  }

  private processRequestBudgetWaiters(): void {
    while (this.requestBudgetWaiters.length > 0) {
      const blockedAddresses = new Set<string>();
      let grantIndex = -1;
      for (let index = 0; index < this.requestBudgetWaiters.length; index += 1) {
        const waiter = this.requestBudgetWaiters[index];
        if (!waiter || blockedAddresses.has(waiter.address)) {
          continue;
        }
        if (waiter.bytes > this.options.maxBufferedRequestBytes - this.bufferedRequestBytesValue) {
          return;
        }
        if (waiter.bytes > this.options.maxBufferedRequestBytesPerIp -
          (this.bufferedRequestBytesByAddress.get(waiter.address) ?? 0)) {
          blockedAddresses.add(waiter.address);
          continue;
        }
        grantIndex = index;
        break;
      }
      if (grantIndex < 0) {
        return;
      }
      const [waiter] = this.requestBudgetWaiters.splice(grantIndex, 1);
      if (!waiter) {
        return;
      }
      if (waiter.timeout !== undefined) {
        clearTimeout(waiter.timeout);
        waiter.timeout = undefined;
      }
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      this.reserveRequestBytes(waiter.bytes, waiter.address);
      waiter.resolve();
    }
  }

  private canReserveRequestBytes(bytes: number, address: string): boolean {
    return bytes <= this.options.maxBufferedRequestBytes - this.bufferedRequestBytesValue &&
      bytes <= this.options.maxBufferedRequestBytesPerIp - (this.bufferedRequestBytesByAddress.get(address) ?? 0);
  }

  private reserveRequestBytes(bytes: number, address: string): void {
    this.bufferedRequestBytesValue += bytes;
    this.bufferedRequestBytesByAddress.set(address, (this.bufferedRequestBytesByAddress.get(address) ?? 0) + bytes);
  }

  private reserveBufferedResponseBytes(bytes: number, signal: AbortSignal, address = ''): Promise<void> {
    if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.options.maxBufferedResponseBytes) {
      return Promise.reject(new Error('Kafka response reservation exceeds the aggregate response budget'));
    }
    if (bytes > this.options.maxBufferedResponseBytesPerIp) {
      return Promise.reject(new Error('Kafka response reservation exceeds the per-IP response buffer limit'));
    }
    if (bytes === 0) {
      return Promise.resolve();
    }
    if (signal.aborted) {
      return Promise.reject(new Error('Kafka response reservation was aborted'));
    }
    if (this.responseBudgetWaiters.length === 0 && this.canReserveResponseBytes(bytes, address)) {
      this.reserveResponseBytes(bytes, address);
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const rejectWaiter = (cause: Error): void => {
        const index = this.responseBudgetWaiters.indexOf(waiter);
        if (index < 0) {
          return;
        }
        this.responseBudgetWaiters.splice(index, 1);
        signal.removeEventListener('abort', waiter.onAbort);
        reject(cause);
        this.processResponseBudgetWaiters();
      };
      const onAbort = (): void => rejectWaiter(new Error('Kafka response reservation was aborted'));
      const waiter: KafkaResponseBudgetWaiter = { bytes, address, signal, resolve, reject, onAbort };
      this.responseBudgetWaiters.push(waiter);
      signal.addEventListener('abort', onAbort, { once: true });
      if (signal.aborted) {
        onAbort();
      } else {
        this.processResponseBudgetWaiters();
      }
    });
  }

  private releaseBufferedResponseBytes(bytes: number, address = ''): void {
    const releasedBytes = Math.min(this.bufferedResponseBytesValue, Math.max(0, bytes));
    this.bufferedResponseBytesValue -= releasedBytes;
    this.releaseAddressBytes(this.bufferedResponseBytesByAddress, address, releasedBytes);
    this.processResponseBudgetWaiters();
  }

  private processResponseBudgetWaiters(): void {
    while (this.responseBudgetWaiters.length > 0) {
      const blockedAddresses = new Set<string>();
      let grantIndex = -1;
      for (let index = 0; index < this.responseBudgetWaiters.length; index += 1) {
        const waiter = this.responseBudgetWaiters[index];
        if (!waiter || blockedAddresses.has(waiter.address)) {
          continue;
        }
        if (waiter.bytes > this.options.maxBufferedResponseBytes - this.bufferedResponseBytesValue) {
          return;
        }
        if (waiter.bytes > this.options.maxBufferedResponseBytesPerIp -
          (this.bufferedResponseBytesByAddress.get(waiter.address) ?? 0)) {
          blockedAddresses.add(waiter.address);
          continue;
        }
        grantIndex = index;
        break;
      }
      if (grantIndex < 0) {
        return;
      }
      const [waiter] = this.responseBudgetWaiters.splice(grantIndex, 1);
      if (!waiter) {
        return;
      }
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      this.reserveResponseBytes(waiter.bytes, waiter.address);
      waiter.resolve();
    }
  }

  private canReserveResponseBytes(bytes: number, address: string): boolean {
    return bytes <= this.options.maxBufferedResponseBytes - this.bufferedResponseBytesValue &&
      bytes <= this.options.maxBufferedResponseBytesPerIp - (this.bufferedResponseBytesByAddress.get(address) ?? 0);
  }

  private reserveResponseBytes(bytes: number, address: string): void {
    this.bufferedResponseBytesValue += bytes;
    this.bufferedResponseBytesByAddress.set(address, (this.bufferedResponseBytesByAddress.get(address) ?? 0) + bytes);
  }

  private releaseAddressBytes(addressBytes: Map<string, number>, address: string, bytes: number): void {
    const currentBytes = addressBytes.get(address) ?? 0;
    if (currentBytes <= bytes) {
      addressBytes.delete(address);
    } else {
      addressBytes.set(address, currentBytes - bytes);
    }
  }

  private setConnectionIdleTimeout(socket: Socket, timeoutMs: number): void {
    socket.setTimeout?.(timeoutMs);
  }

  writeResponse(socket: Socket, frame: Uint8Array): Promise<void> {
    if (socket.destroyed) {
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      let settled = false;
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const finish = (action: () => void): void => {
        if (settled) {
          return;
        }
        settled = true;
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
        socket.off('drain', onDrain);
        socket.off('error', onError);
        socket.off('close', onClose);
        action();
      };
      const onDrain = (): void => finish(resolve);
      const onError = (error: Error): void => finish(() => reject(error));
      const onClose = (): void => finish(resolve);
      const onTimeout = (): void => finish(() => {
        socket.destroy();
        reject(new Error('Kafka response write timed out'));
      });
      socket.once('drain', onDrain);
      socket.once('error', onError);
      socket.once('close', onClose);
      if (this.options.responseWriteTimeoutMs > 0) {
        timeout = setTimeout(onTimeout, this.options.responseWriteTimeoutMs);
      }
      try {
        if (socket.write(frame)) {
          finish(resolve);
        }
      } catch (cause) {
        finish(() => reject(cause));
      }
    });
  }
}

function responseThrottleOffset(apiKey: number, apiVersion: number): number | null {
  switch (apiKey) {
    case 19:
    case 37:
    case 22:
    case 23:
    case 24:
    case 25:
    case 26:
    case 28:
    case 29:
    case 30:
    case 31:
    case 33:
    case 34:
    case 35:
    case 42:
    case 43:
    case 44:
    case 45:
    case 46:
    case 48:
    case 49:
    case 50:
    case 51:
    case 57:
    case 60:
    case 61:
    case 62:
    case 63:
    case 64:
    case 65:
    case 66:
    case 67:
    case 68:
    case 69:
    case 75:
    case 76:
    case 77:
    case 78:
    case 79:
    case 80:
    case 81:
    case 82:
    case 73:
      return 0;
    case 1:
      return apiVersion >= 1 ? 0 : null;
    case 2:
      return apiVersion >= 2 ? 0 : null;
    case 3:
      return apiVersion >= 3 ? 0 : null;
    case 8:
    case 9:
      return apiVersion >= 3 ? 0 : null;
    case 11:
      return apiVersion >= 2 ? 0 : null;
    case 12:
      return apiVersion >= 1 ? 0 : null;
    case 14:
      return apiVersion >= 1 ? 0 : null;
    case 10:
    case 13:
    case 15:
    case 16:
    case 20:
    case 32:
      return apiVersion >= 1 ? 0 : null;
    case 21:
      return 0;
    case 47:
      return 2;
    default:
      return null;
  }
}

function setResponseThrottleTime(
  apiKey: number,
  apiVersion: number,
  body: Uint8Array,
  throttleTimeMs: number,
): Uint8Array {
  if (throttleTimeMs <= 0) {
    return body;
  }
  const throttle = Math.min(0x7fff_ffff, Math.max(0, Math.ceil(throttleTimeMs)));
  if (apiKey === 0) {
    if (apiVersion < 1) {
      return body;
    }
    const response = decodeProduceResponse(apiVersion, body);
    return encodeProduceResponse(apiVersion, { ...response, throttleTimeMs: throttle });
  }
  const offset = responseThrottleOffset(apiKey, apiVersion);
  if (offset === null || body.byteLength < offset + 4) {
    return body;
  }
  const response = Uint8Array.from(body);
  new DataView(response.buffer, response.byteOffset, response.byteLength).setInt32(
    offset,
    throttle,
    false,
  );
  return response;
}

function waitForQuotaThrottle(throttleTimeMs: number, signal: AbortSignal): Promise<void> {
  if (throttleTimeMs <= 0 || signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolvePromise) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      resolvePromise();
    };
    const onAbort = (): void => finish();
    const timer = setTimeout(finish, Math.ceil(throttleTimeMs));
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) {
      finish();
    }
  });
}
