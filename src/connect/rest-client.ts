export type KafkaConnectConnectorConfig = Readonly<Record<string, string>>;

export type KafkaConnectConnectorState =
  | 'FAILED'
  | 'PAUSED'
  | 'RESTARTING'
  | 'RUNNING'
  | 'STARTING'
  | 'STOPPED'
  | 'STOPPING'
  | 'UNASSIGNED';

export interface KafkaConnectRestClientOptions {
  readonly baseUrl: string | URL;
  readonly headers?: HeadersInit;
  readonly fetch?: typeof globalThis.fetch;
}

export interface KafkaConnectRequestOptions {
  readonly signal?: AbortSignal;
}

export interface KafkaConnectWorkerInfo {
  readonly version: string;
  readonly commit?: string;
  readonly kafka_cluster_id?: string;
  readonly worker_id?: string;
}

export interface KafkaConnectCreateConnectorRequest {
  readonly name: string;
  readonly config: KafkaConnectConnectorConfig;
  readonly initial_state?: 'PAUSED' | 'RUNNING' | 'STOPPED';
}

export interface KafkaConnectConnectorInfo {
  readonly name: string;
  readonly config?: KafkaConnectConnectorConfig;
  readonly tasks?: readonly KafkaConnectTaskInfo[];
}

export interface KafkaConnectTaskInfo {
  readonly id: number;
  readonly config: KafkaConnectConnectorConfig;
}

export interface KafkaConnectConnectorStatus {
  readonly name: string;
  readonly connector: KafkaConnectTaskStatus;
  readonly tasks: readonly KafkaConnectTaskStatus[];
  readonly type: 'sink' | 'source';
}

export interface KafkaConnectTaskStatus {
  readonly id?: number;
  readonly state: KafkaConnectConnectorState;
  readonly worker_id: string;
  readonly trace?: string;
}

export interface KafkaConnectPluginInfo {
  readonly class: string;
  readonly type: 'sink' | 'source';
  readonly version: string;
}

export type KafkaConnectConfigValidationResponse =
  | {
    readonly name: string;
    readonly error_count: number;
    readonly groups: readonly string[];
    readonly configs: readonly KafkaConnectConfigValidationItem[];
  }
  | {
    readonly class: string;
    readonly valid: boolean;
    readonly errors: readonly KafkaConnectConfigValidationError[];
    readonly fields: readonly KafkaConnectConfigValidationField[];
  };

export interface KafkaConnectConfigValidationItem {
  readonly definition: Readonly<Record<string, unknown>>;
  readonly value: Readonly<Record<string, unknown>>;
}

export interface KafkaConnectConfigValidationError {
  readonly name: string;
  readonly value?: unknown;
  readonly message: string;
}

export interface KafkaConnectConfigValidationField {
  readonly name: string;
  readonly type: string;
  readonly required: boolean;
  readonly defaultValue?: unknown;
  readonly documentation?: string;
  readonly group?: string;
  readonly importance?: string;
  readonly value?: unknown;
  readonly errors: readonly string[];
}

export interface KafkaConnectSourceOffsetEntry {
  readonly partition: Readonly<Record<string, unknown>>;
  readonly offset: Readonly<Record<string, unknown>>;
}

export interface KafkaConnectConfigPatch {
  readonly [name: string]: string | null;
}

export interface KafkaConnectRestartOptions extends KafkaConnectRequestOptions {
  readonly includeTasks?: boolean;
  readonly onlyFailed?: boolean;
}

export class KafkaConnectRestError extends Error {
  readonly status: number;
  readonly statusText: string;
  readonly method: string;
  readonly url: string;
  readonly responseBody: unknown;
  readonly errorCode?: number;

  constructor(options: {
    readonly status: number;
    readonly statusText: string;
    readonly method: string;
    readonly url: string;
    readonly responseBody: unknown;
  }) {
    const body = asRecord(options.responseBody);
    const bodyMessage = body?.['message'];
    let message: string;
    if (typeof bodyMessage === 'string') {
      message = bodyMessage;
    } else if (typeof options.responseBody === 'string' && options.responseBody.length > 0) {
      message = options.responseBody;
    } else {
      const statusText = options.statusText.length === 0 ? '' : ` ${options.statusText}`;
      message = `${options.method} ${options.url} returned HTTP ${options.status}${statusText}`;
    }
    super(message);
    this.name = 'KafkaConnectRestError';
    this.status = options.status;
    this.statusText = options.statusText;
    this.method = options.method;
    this.url = options.url;
    this.responseBody = options.responseBody;
    if (typeof body?.['error_code'] === 'number') {
      this.errorCode = body['error_code'];
    }
  }
}

/** HTTP client for managing connectors on a Kafka Connect REST worker. */
export class KafkaConnectRestClient {
  private readonly baseUrl: URL;
  private readonly headers: Headers;
  private readonly fetcher: typeof globalThis.fetch;

  constructor(options: KafkaConnectRestClientOptions) {
    const baseUrl = new URL(options.baseUrl);
    if (baseUrl.protocol !== 'http:' && baseUrl.protocol !== 'https:') {
      throw new TypeError('Kafka Connect baseUrl must use HTTP or HTTPS');
    }
    if (baseUrl.username.length > 0 || baseUrl.password.length > 0) {
      throw new TypeError('Pass Kafka Connect credentials through headers');
    }
    if (baseUrl.search.length > 0 || baseUrl.hash.length > 0) {
      throw new TypeError('Kafka Connect baseUrl must not include a query or fragment');
    }
    baseUrl.pathname = `${baseUrl.pathname.replace(/\/+$/, '')}/`;
    this.baseUrl = baseUrl;
    this.headers = new Headers(options.headers);
    if (!this.headers.has('accept')) {
      this.headers.set('accept', 'application/json');
    }
    this.fetcher = options.fetch ?? globalThis.fetch;
  }

  getWorkerInfo(options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectWorkerInfo> {
    return this.request('GET', [], undefined, options);
  }

  listConnectors(options: KafkaConnectRequestOptions = {}): Promise<readonly string[]> {
    return this.request('GET', ['connectors'], undefined, options);
  }

  createConnector(
    request: KafkaConnectCreateConnectorRequest,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConnectorInfo> {
    validateConnectorName(request.name);
    return this.request('POST', ['connectors'], request, options);
  }

  getConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectConnectorInfo> {
    return this.request('GET', ['connectors', validateConnectorName(name)], undefined, options);
  }

  getConnectorConfig(name: string, options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectConnectorConfig> {
    return this.request('GET', ['connectors', validateConnectorName(name), 'config'], undefined, options);
  }

  replaceConnectorConfig(
    name: string,
    config: KafkaConnectConnectorConfig,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConnectorConfig> {
    return this.request('PUT', ['connectors', validateConnectorName(name), 'config'], config, options);
  }

  patchConnectorConfig(
    name: string,
    patch: KafkaConnectConfigPatch,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConnectorConfig> {
    return this.request('PATCH', ['connectors', validateConnectorName(name), 'config'], patch, options);
  }

  deleteConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('DELETE', ['connectors', validateConnectorName(name)], undefined, options);
  }

  getConnectorStatus(name: string, options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectConnectorStatus> {
    return this.request('GET', ['connectors', validateConnectorName(name), 'status'], undefined, options);
  }

  listConnectorTasks(name: string, options: KafkaConnectRequestOptions = {}): Promise<readonly KafkaConnectTaskInfo[]> {
    return this.request('GET', ['connectors', validateConnectorName(name), 'tasks'], undefined, options);
  }

  getConnectorTaskStatus(
    name: string,
    taskId: number,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectTaskStatus> {
    validateTaskId(taskId);
    return this.request('GET', ['connectors', validateConnectorName(name), 'tasks', String(taskId), 'status'], undefined, options);
  }

  async getConnectorTopics(name: string, options: KafkaConnectRequestOptions = {}): Promise<readonly string[]> {
    const response = await this.request<Readonly<Record<string, {
      readonly connector: string;
      readonly topics: readonly string[];
    }>>>(
      'GET',
      ['connectors', validateConnectorName(name), 'topics'],
      undefined,
      options,
    );
    const activeTopics = response[name]?.topics;
    if (!Array.isArray(activeTopics) || activeTopics.some((topic) => typeof topic !== 'string')) {
      throw new TypeError('Kafka Connect returned an invalid active topics response');
    }
    return activeTopics;
  }

  resetConnectorTopics(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>(
      'PUT',
      ['connectors', validateConnectorName(name), 'topics', 'reset'],
      undefined,
      options,
    );
  }

  async getConnectorOffsets(
    name: string,
    options: KafkaConnectRequestOptions = {},
  ): Promise<readonly KafkaConnectSourceOffsetEntry[]> {
    const response = await this.request<{ readonly offsets: readonly KafkaConnectSourceOffsetEntry[] }>(
      'GET',
      ['connectors', validateConnectorName(name), 'offsets'],
      undefined,
      options,
    );
    return response.offsets;
  }

  async alterConnectorOffsets(
    name: string,
    offsets: readonly KafkaConnectSourceOffsetEntry[],
    options: KafkaConnectRequestOptions = {},
  ): Promise<readonly KafkaConnectSourceOffsetEntry[]> {
    const response = await this.request<{ readonly offsets: readonly KafkaConnectSourceOffsetEntry[] }>(
      'PATCH',
      ['connectors', validateConnectorName(name), 'offsets'],
      { offsets },
      options,
    );
    return response.offsets;
  }

  async resetConnectorOffsets(
    name: string,
    options: KafkaConnectRequestOptions = {},
  ): Promise<readonly KafkaConnectSourceOffsetEntry[]> {
    const response = await this.request<{ readonly offsets: readonly KafkaConnectSourceOffsetEntry[] } | undefined>(
      'DELETE',
      ['connectors', validateConnectorName(name), 'offsets'],
      undefined,
      options,
    );
    return response?.offsets ?? [];
  }

  pauseConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('PUT', ['connectors', validateConnectorName(name), 'pause'], undefined, options);
  }

  resumeConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('PUT', ['connectors', validateConnectorName(name), 'resume'], undefined, options);
  }

  stopConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('PUT', ['connectors', validateConnectorName(name), 'stop'], undefined, options);
  }

  restartConnector(name: string, options: KafkaConnectRestartOptions = {}): Promise<void> {
    const query = new URLSearchParams();
    if (options.includeTasks !== undefined) {
      query.set('includeTasks', String(options.includeTasks));
    }
    if (options.onlyFailed !== undefined) {
      query.set('onlyFailed', String(options.onlyFailed));
    }
    return this.request<void>('POST', ['connectors', validateConnectorName(name), 'restart'], undefined, options, query);
  }

  restartTask(name: string, taskId: number, options: KafkaConnectRequestOptions = {}): Promise<void> {
    validateTaskId(taskId);
    return this.request<void>('POST', ['connectors', validateConnectorName(name), 'tasks', String(taskId), 'restart'], undefined, options);
  }

  listConnectorPlugins(options: KafkaConnectRequestOptions = {}): Promise<readonly KafkaConnectPluginInfo[]> {
    return this.request('GET', ['connector-plugins'], undefined, options);
  }

  validateConnectorConfig(
    pluginClass: string,
    config: KafkaConnectConnectorConfig,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConfigValidationResponse> {
    if (pluginClass.trim().length === 0) {
      throw new TypeError('Kafka Connect plugin class must not be empty');
    }
    return this.request(
      'PUT',
      ['connector-plugins', pluginClass, 'config', 'validate'],
      config,
      options,
    );
  }

  private async request<T>(
    method: string,
    path: readonly string[],
    body: unknown,
    options: KafkaConnectRequestOptions,
    query?: URLSearchParams,
  ): Promise<T> {
    const url = this.endpoint(path, query);
    const headers = new Headers(this.headers);
    const init: RequestInit = {
      method,
      headers,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    };
    if (body !== undefined) {
      headers.set('content-type', 'application/json');
      const serializedBody = JSON.stringify(body);
      if (serializedBody === undefined) {
        throw new TypeError('Kafka Connect request body must serialize to JSON');
      }
      init.body = serializedBody;
    }
    const response = await this.fetcher(url, init);
    const responseBody = await readResponseBody(response);
    if (!response.ok) {
      throw new KafkaConnectRestError({
        status: response.status,
        statusText: response.statusText,
        method,
        url,
        responseBody,
      });
    }
    return responseBody as T;
  }

  private endpoint(path: readonly string[], query?: URLSearchParams): string {
    const url = new URL(this.baseUrl);
    const suffix = path.map((segment) => encodeURIComponent(segment)).join('/');
    url.pathname = `${url.pathname}${suffix}`;
    url.search = query?.toString() ?? '';
    return url.toString();
  }
}

async function readResponseBody(response: Response): Promise<unknown> {
  const text = await response.text();
  if (text.length === 0) {
    return undefined;
  }
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}

function validateConnectorName(name: string): string {
  if (typeof name !== 'string' || name.trim().length === 0) {
    throw new TypeError('Kafka Connect connector name must not be empty');
  }
  return name;
}

function validateTaskId(taskId: number): void {
  if (!Number.isSafeInteger(taskId) || taskId < 0) {
    throw new TypeError('Kafka Connect task ID must be a non-negative safe integer');
  }
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return undefined;
  }
  return value as Record<string, unknown>;
}
