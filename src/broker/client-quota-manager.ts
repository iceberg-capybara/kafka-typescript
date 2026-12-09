import { isIP } from 'node:net';
import { lookup } from 'node:dns/promises';
import type { KafkaClientQuotaRecord } from '../protocol/metadata-record.js';

const quotaWindowMs = 10_000;
const connectionQuotaWindowMs = 1_000;
const int32Max = 0x7fff_ffff;

type EntityComponent = KafkaClientQuotaRecord['entity'][number];

interface RateWindow {
  readonly samples: Map<number, number>;
  lastAccessMs: number;
}

interface MutationBucket {
  tokens: number;
  updatedAtMs: number;
  ratePerSecond: number;
  burst: number;
}

interface IpAddressCacheEntry {
  readonly addresses: ReadonlySet<string>;
  readonly expiresAtMs: number;
}

export interface KafkaControllerMutationQuotaResult {
  readonly exceeded: boolean;
  readonly throttleTimeMs: number;
}

export class KafkaClientQuotaManager {
  private readonly rateWindows = new Map<string, RateWindow>();
  private readonly mutationBuckets = new Map<string, MutationBucket>();
  private readonly ipAddressCache = new Map<string, IpAddressCacheEntry>();
  private readonly recordsByQuota = new Map<string, KafkaClientQuotaRecord>();
  private indexedRecords: readonly KafkaClientQuotaRecord[] | undefined;
  private ipQuotaRecords: readonly KafkaClientQuotaRecord[] = [];
  private lastCleanupMs = 0;

  constructor(private readonly getRecords: () => readonly KafkaClientQuotaRecord[]) {}

  recordProducerBytes(principal: string, clientId: string | null, bytes: number): number {
    return this.recordClientRate('producer_byte_rate', principal, clientId, bytes);
  }

  recordConsumerBytes(principal: string, clientId: string | null, bytes: number): number {
    return this.recordClientRate('consumer_byte_rate', principal, clientId, bytes);
  }

  recordRequestTime(principal: string, clientId: string | null, processingMs: number): number {
    const now = Date.now();
    this.cleanup(now);
    const quota = this.findClientQuota('request_percentage', principal, clientId);
    if (!quota || !Number.isFinite(processingMs) || processingMs < 0) {
      return 0;
    }
    const key = `request_percentage\u0000${quota.entityKey}`;
    const { total: observedProcessingMs } = this.addToRateWindow(key, processingMs, quotaWindowMs, now);
    return calculateThrottleTime(observedProcessingMs, quota.value * 10, quotaWindowMs);
  }

  async recordConnectionCreation(remoteAddress: string): Promise<boolean> {
    this.cleanup(Date.now());
    const ip = normalizeIp(remoteAddress);
    if (ip === null) {
      return true;
    }
    const quota = await this.findIpQuota(ip);
    if (!quota) {
      return true;
    }
    const rate = Math.max(0, Math.floor(quota.value));
    const now = Date.now();
    const key = `connection_creation_rate\u0000${quota.entityKey}`;
    const { total, bucketStartMs } = this.addToRateWindow(
      key,
      1,
      connectionQuotaWindowMs,
      now,
    );
    if (total <= rate) {
      return true;
    }
    this.adjustRateWindow(key, bucketStartMs, -1);
    return false;
  }

  recordControllerMutation(
    principal: string,
    clientId: string | null,
    partitionMutations: number,
    strict: boolean,
  ): KafkaControllerMutationQuotaResult {
    if (!Number.isSafeInteger(partitionMutations) || partitionMutations <= 0) {
      return { exceeded: false, throttleTimeMs: 0 };
    }
    this.cleanup(Date.now());
    const quota = this.findClientQuota('controller_mutation_rate', principal, clientId);
    if (!quota) {
      return { exceeded: false, throttleTimeMs: 0 };
    }

    const rate = quota.value;
    if (rate <= 0) {
      return {
        exceeded: strict,
        throttleTimeMs: int32Max,
      };
    }

    const now = Date.now();
    const bucketKey = `${quota.entityKey}`;
    const burst = rate * 10;
    let bucket = this.mutationBuckets.get(bucketKey);
    if (!bucket) {
      bucket = { tokens: burst, updatedAtMs: now, ratePerSecond: rate, burst };
      this.mutationBuckets.set(bucketKey, bucket);
    } else {
      const elapsedSeconds = Math.max(0, now - bucket.updatedAtMs) / 1_000;
      bucket.tokens = Math.min(burst, bucket.tokens + elapsedSeconds * rate);
      bucket.updatedAtMs = now;
      bucket.ratePerSecond = rate;
      bucket.burst = burst;
    }

    if (bucket.tokens < 0 && strict) {
      return {
        exceeded: true,
        throttleTimeMs: calculateMutationThrottle(bucket.tokens, rate),
      };
    }

    bucket.tokens -= partitionMutations;
    return {
      exceeded: false,
      throttleTimeMs: calculateMutationThrottle(bucket.tokens, rate),
    };
  }

  private recordClientRate(
    quotaKey: 'producer_byte_rate' | 'consumer_byte_rate',
    principal: string,
    clientId: string | null,
    amount: number,
  ): number {
    const now = Date.now();
    this.cleanup(now);
    const quota = this.findClientQuota(quotaKey, principal, clientId);
    if (!quota || !Number.isFinite(amount) || amount < 0) {
      return 0;
    }
    const key = `${quotaKey}\u0000${quota.entityKey}`;
    const { total: observedAmount } = this.addToRateWindow(key, amount, quotaWindowMs, now);
    return calculateThrottleTime(observedAmount, quota.value, quotaWindowMs);
  }

  private findClientQuota(
    quotaKey: string,
    principal: string,
    clientId: string | null,
  ): { readonly entityKey: string; readonly value: number } | undefined {
    const user = principal.startsWith('User:') ? principal.slice('User:'.length) : principal;
    const candidates = clientQuotaEntityCandidates(user, clientId);
    const records = this.getRecords();
    this.indexRecords(records);
    for (const candidate of candidates) {
      const record = this.recordsByQuota.get(quotaLookupKey(quotaKey, candidate));
      if (record) {
        return { entityKey: entityKey(candidate), value: record.value };
      }
    }
    return undefined;
  }

  private async findIpQuota(ip: string): Promise<{ readonly entityKey: string; readonly value: number } | undefined> {
    const records = this.getRecords();
    this.indexRecords(records);
    const ipRecords = this.ipQuotaRecords;
    const exactRecord = ipRecords.find((entry) => {
      const entityName = entry.entity[0]?.entityName;
      return entityName !== null && entityName !== undefined && normalizeIp(entityName) === ip;
    });
    if (exactRecord) {
      return { entityKey: entityKey(exactRecord.entity), value: exactRecord.value };
    }
    for (const record of ipRecords) {
      const entityName = record.entity[0]?.entityName;
      if (entityName === null || entityName === undefined || isIP(entityName) !== 0) {
        continue;
      }
      const addresses = await this.resolveIpEntity(entityName);
      if (addresses.has(ip)) {
        return { entityKey: entityKey(record.entity), value: record.value };
      }
    }
    const defaultRecord = ipRecords.find((entry) => entry.entity[0]?.entityName === null);
    if (defaultRecord) {
      return { entityKey: entityKey(defaultRecord.entity), value: defaultRecord.value };
    }
    return undefined;
  }

  private indexRecords(records: readonly KafkaClientQuotaRecord[]): void {
    if (records === this.indexedRecords) {
      return;
    }
    this.indexedRecords = records;
    this.recordsByQuota.clear();
    const ipQuotaRecords: KafkaClientQuotaRecord[] = [];
    for (const record of records) {
      const key = quotaLookupKey(record.key, record.entity);
      if (!this.recordsByQuota.has(key)) {
        this.recordsByQuota.set(key, record);
      }
      if (record.key === 'connection_creation_rate' && record.entity.length === 1 &&
        record.entity[0]?.entityType === 'ip') {
        ipQuotaRecords.push(record);
      }
    }
    this.ipQuotaRecords = ipQuotaRecords;
  }

  private async resolveIpEntity(host: string): Promise<ReadonlySet<string>> {
    const now = Date.now();
    const cached = this.ipAddressCache.get(host);
    if (cached && cached.expiresAtMs > now) {
      return cached.addresses;
    }
    let addresses: Set<string>;
    try {
      const resolved = await lookup(host, { all: true, verbatim: true });
      addresses = new Set(resolved.flatMap(({ address }) => {
        const normalized = normalizeIp(address);
        return normalized === null ? [] : [normalized];
      }));
    } catch {
      addresses = new Set();
    }
    this.ipAddressCache.set(host, { addresses, expiresAtMs: now + (addresses.size > 0 ? 60_000 : 5_000) });
    return addresses;
  }

  private addToRateWindow(
    key: string,
    amount: number,
    windowMs: number,
    now: number,
  ): { readonly total: number; readonly bucketStartMs: number } {
    let window = this.rateWindows.get(key);
    if (!window) {
      window = { samples: new Map(), lastAccessMs: now };
      this.rateWindows.set(key, window);
    }
    const bucketWidthMs = Math.min(1_000, windowMs);
    const bucketStartMs = Math.floor(now / bucketWidthMs) * bucketWidthMs;
    const cutoffMs = now - windowMs;
    for (const sampleStartMs of window.samples.keys()) {
      if (sampleStartMs < cutoffMs) {
        window.samples.delete(sampleStartMs);
      }
    }
    window.samples.set(bucketStartMs, (window.samples.get(bucketStartMs) ?? 0) + amount);
    window.lastAccessMs = now;
    let total = 0;
    for (const value of window.samples.values()) {
      total += value;
    }
    return { total, bucketStartMs };
  }

  private adjustRateWindow(key: string, bucketStartMs: number, amount: number): void {
    const window = this.rateWindows.get(key);
    if (!window) {
      return;
    }
    const value = Math.max(0, (window.samples.get(bucketStartMs) ?? 0) + amount);
    if (value === 0) {
      window.samples.delete(bucketStartMs);
    } else {
      window.samples.set(bucketStartMs, value);
    }
  }

  private cleanup(now: number): void {
    if (now - this.lastCleanupMs < 60_000) {
      return;
    }
    this.lastCleanupMs = now;
    for (const [key, window] of this.rateWindows) {
      if (now - window.lastAccessMs > 60_000) {
        this.rateWindows.delete(key);
      }
    }
    for (const [key, bucket] of this.mutationBuckets) {
      const elapsedSeconds = Math.max(0, now - bucket.updatedAtMs) / 1_000;
      if (bucket.tokens + elapsedSeconds * bucket.ratePerSecond >= bucket.burst) {
        this.mutationBuckets.delete(key);
      }
    }
    for (const [host, entry] of this.ipAddressCache) {
      if (entry.expiresAtMs <= now) {
        this.ipAddressCache.delete(host);
      }
    }
  }
}

function clientQuotaEntityCandidates(user: string, clientId: string | null): EntityComponent[][] {
  const candidates: EntityComponent[][] = [];
  const seen = new Set<string>();
  const add = (...components: EntityComponent[]): void => {
    const candidate = components.sort((left, right) => left.entityType.localeCompare(right.entityType));
    const key = entityKey(candidate);
    if (!seen.has(key)) {
      candidates.push(candidate);
      seen.add(key);
    }
  };

  if (clientId !== null) {
    add({ entityType: 'user', entityName: user }, { entityType: 'client-id', entityName: clientId });
  }
  add({ entityType: 'user', entityName: user }, { entityType: 'client-id', entityName: null });
  add({ entityType: 'user', entityName: user });
  if (clientId !== null) {
    add({ entityType: 'user', entityName: null }, { entityType: 'client-id', entityName: clientId });
  }
  add({ entityType: 'user', entityName: null }, { entityType: 'client-id', entityName: null });
  add({ entityType: 'user', entityName: null });
  if (clientId !== null) {
    add({ entityType: 'client-id', entityName: clientId });
  }
  add({ entityType: 'client-id', entityName: null });
  return candidates;
}

function entityKey(entity: readonly EntityComponent[]): string {
  return JSON.stringify([...entity]
    .sort((left, right) => left.entityType.localeCompare(right.entityType))
    .map(({ entityType, entityName }) => [entityType, entityName]));
}

function quotaLookupKey(quotaKey: string, entity: readonly EntityComponent[]): string {
  return `${quotaKey}\u0000${entityKey(entity)}`;
}

function calculateThrottleTime(observedAmount: number, ratePerSecond: number, windowMs: number): number {
  if (observedAmount <= ratePerSecond * windowMs / 1_000) {
    return 0;
  }
  if (ratePerSecond <= 0) {
    return int32Max;
  }
  const delayMs = Math.ceil((observedAmount - ratePerSecond * windowMs / 1_000) / ratePerSecond * 1_000);
  return Math.min(int32Max, Math.max(0, delayMs));
}

function calculateMutationThrottle(tokens: number, ratePerSecond: number): number {
  return tokens >= 0 ? 0 : Math.min(int32Max, Math.ceil(-tokens / ratePerSecond * 1_000));
}

function normalizeIp(address: string): string | null {
  const zoneIndex = address.indexOf('%');
  const unzoned = zoneIndex >= 0 ? address.slice(0, zoneIndex) : address;
  const mappedIpv4Prefix = '::ffff:';
  if (unzoned.toLowerCase().startsWith(mappedIpv4Prefix)) {
    const ipv4 = unzoned.slice(mappedIpv4Prefix.length);
    return isIP(ipv4) === 4 ? ipv4 : null;
  }
  return isIP(unzoned) === 0 ? null : unzoned;
}
