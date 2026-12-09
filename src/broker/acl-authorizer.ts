import { isIP } from 'node:net';
import type { KafkaAclBinding, KafkaAclFilter } from '../protocol/acl.js';

export interface KafkaAclAuthorizerOptions {
  readonly superUsers?: readonly string[];
  readonly allowEveryoneIfNoAclFound?: boolean;
}

export const kafkaAclResourceTypes = {
  topic: 2,
  group: 3,
  cluster: 4,
  transactionalId: 5,
  delegationToken: 6,
  user: 7,
  clientMetrics: 8,
} as const;

export const kafkaAclPatternTypes = {
  any: 1,
  match: 2,
  literal: 3,
  prefixed: 4,
} as const;

export const kafkaAclOperations = {
  any: 1,
  all: 2,
  read: 3,
  write: 4,
  create: 5,
  delete: 6,
  alter: 7,
  describe: 8,
  clusterAction: 9,
  describeConfigs: 10,
  alterConfigs: 11,
  idempotentWrite: 12,
  createTokens: 13,
  describeTokens: 14,
  twoPhaseCommit: 15,
} as const;

export const kafkaAclPermissions = {
  any: 1,
  deny: 2,
  allow: 3,
} as const;

export function validateKafkaAclBinding(binding: KafkaAclBinding, apiVersion: number): string | undefined {
  if (!Number.isInteger(binding.resourceType) || binding.resourceType < kafkaAclResourceTypes.topic ||
    binding.resourceType > kafkaAclResourceTypes.clientMetrics ||
    ((binding.resourceType === kafkaAclResourceTypes.user ||
      binding.resourceType === kafkaAclResourceTypes.clientMetrics) && apiVersion < 3)) {
    return 'The ACL resource type is invalid or unavailable in this API version.';
  }
  if (binding.resourceName.length === 0) {
    return 'The ACL resource name must not be empty.';
  }
  if (binding.patternType !== kafkaAclPatternTypes.literal && binding.patternType !== kafkaAclPatternTypes.prefixed) {
    return 'The ACL resource pattern type must be LITERAL or PREFIXED.';
  }
  if (binding.principal.indexOf(':') <= 0) {
    return 'The ACL principal must include a principal type and name separated by a colon.';
  }
  if (binding.host.length === 0 || !isValidHostPattern(binding.host)) {
    return 'The ACL host pattern is invalid.';
  }
  if (!Number.isInteger(binding.operation) || binding.operation < kafkaAclOperations.all ||
    binding.operation > kafkaAclOperations.twoPhaseCommit) {
    return 'The ACL operation is invalid.';
  }
  if (binding.permissionType !== kafkaAclPermissions.allow && binding.permissionType !== kafkaAclPermissions.deny) {
    return 'The ACL permission type must be ALLOW or DENY.';
  }
  return undefined;
}

export function validateKafkaAclFilter(filter: KafkaAclFilter, apiVersion: number): string | undefined {
  if (filter.resourceType !== 1 &&
    (!Number.isInteger(filter.resourceType) || filter.resourceType < kafkaAclResourceTypes.topic ||
      filter.resourceType > kafkaAclResourceTypes.clientMetrics ||
      ((filter.resourceType === kafkaAclResourceTypes.user ||
        filter.resourceType === kafkaAclResourceTypes.clientMetrics) && apiVersion < 3))) {
    return 'The ACL resource type filter is invalid.';
  }
  if (apiVersion >= 1 &&
    (!Number.isInteger(filter.patternType) || filter.patternType < kafkaAclPatternTypes.any ||
      filter.patternType > kafkaAclPatternTypes.prefixed)) {
    return 'The ACL pattern type filter is invalid.';
  }
  if (!Number.isInteger(filter.operation) || filter.operation < kafkaAclOperations.any ||
    filter.operation > kafkaAclOperations.twoPhaseCommit) {
    return 'The ACL operation filter is invalid.';
  }
  if (!Number.isInteger(filter.permissionType) || filter.permissionType < kafkaAclPermissions.any ||
    filter.permissionType > kafkaAclPermissions.allow) {
    return 'The ACL permission type filter is invalid.';
  }
  return undefined;
}

export function kafkaAclFilterMatches(filter: KafkaAclFilter, acl: KafkaAclBinding): boolean {
  if (filter.resourceType !== 1 && filter.resourceType !== acl.resourceType) {
    return false;
  }
  if (filter.patternType === kafkaAclPatternTypes.match) {
    if (filter.resourceName !== null) {
      if (acl.patternType === kafkaAclPatternTypes.literal) {
        if (acl.resourceName !== '*' && acl.resourceName !== filter.resourceName) {
          return false;
        }
      } else if (!filter.resourceName.startsWith(acl.resourceName)) {
        return false;
      }
    }
  } else {
    if (filter.resourceName !== null && filter.resourceName !== acl.resourceName) {
      return false;
    }
    if (filter.patternType !== kafkaAclPatternTypes.any && filter.patternType !== acl.patternType) {
      return false;
    }
  }
  return (filter.principal === null || filter.principal === acl.principal) &&
    (filter.host === null || filter.host === acl.host) &&
    (filter.operation === kafkaAclOperations.any || filter.operation === acl.operation) &&
    (filter.permissionType === kafkaAclPermissions.any || filter.permissionType === acl.permissionType);
}

export function kafkaAclBindingKey(acl: KafkaAclBinding): string {
  return JSON.stringify([
    acl.resourceType,
    acl.resourceName,
    acl.patternType,
    acl.principal,
    acl.host,
    acl.operation,
    acl.permissionType,
  ]);
}

export class KafkaAclAuthorizer {
  private readonly superUsers: ReadonlySet<string>;
  private readonly defaultAllow: boolean;

  constructor(options: KafkaAclAuthorizerOptions = {}) {
    this.superUsers = new Set(options.superUsers ?? []);
    for (const principal of this.superUsers) {
      if (principal.indexOf(':') <= 0) {
        throw new TypeError(`Kafka super user '${principal}' must include a principal type and name.`);
      }
    }
    this.defaultAllow = options.allowEveryoneIfNoAclFound ?? false;
  }

  authorize(
    acls: readonly KafkaAclBinding[],
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ): boolean {
    if (this.superUsers.has(principal)) {
      return true;
    }
    const matchingResourceAcls = acls.filter((acl) => acl.resourceType === resourceType &&
      resourcePatternMatches(acl, resourceName));
    if (matchingResourceAcls.length === 0) {
      return this.defaultAllow;
    }
    const normalizedHost = normalizeHost(clientHost);
    let allowed = false;
    for (const acl of matchingResourceAcls) {
      if ((acl.principal !== principal && acl.principal !== 'User:*') ||
        !hostPatternMatches(acl.host, normalizedHost) || !aclOperationMatches(acl, operation)) {
        continue;
      }
      if (acl.permissionType === kafkaAclPermissions.deny) {
        return false;
      }
      allowed = true;
    }
    return allowed;
  }

  authorizeByResourceType(
    acls: readonly KafkaAclBinding[],
    principal: string,
    clientHost: string,
    resourceType: number,
    operation: number,
  ): boolean {
    if (this.superUsers.has(principal)) {
      return true;
    }
    const resourceAcls = acls.filter((acl) => acl.resourceType === resourceType);
    const candidateNames = new Set<string>();
    for (const acl of resourceAcls) {
      candidateNames.add(acl.resourceName === '*' ? '__kafka_authorization_probe__' : acl.resourceName);
    }
    if (candidateNames.size === 0) {
      return this.defaultAllow;
    }
    return [...candidateNames].some((resourceName) =>
      this.authorize(acls, principal, clientHost, resourceType, resourceName, operation));
  }
}

function resourcePatternMatches(acl: KafkaAclBinding, resourceName: string): boolean {
  if (acl.patternType === kafkaAclPatternTypes.literal) {
    return acl.resourceName === '*' || acl.resourceName === resourceName;
  }
  return resourceName.startsWith(acl.resourceName);
}

function aclOperationMatches(acl: KafkaAclBinding, operation: number): boolean {
  if (acl.operation === kafkaAclOperations.all || acl.operation === operation) {
    return true;
  }
  if (acl.permissionType !== kafkaAclPermissions.allow) {
    return false;
  }
  if (operation === kafkaAclOperations.describe) {
    return acl.operation === kafkaAclOperations.read || acl.operation === kafkaAclOperations.write ||
      acl.operation === kafkaAclOperations.delete || acl.operation === kafkaAclOperations.alter;
  }
  return operation === kafkaAclOperations.describeConfigs && acl.operation === kafkaAclOperations.alterConfigs;
}

function isValidHostPattern(host: string): boolean {
  if (!host.includes('/')) {
    return true;
  }
  const parts = host.split('/');
  if (parts.length !== 2) {
    return false;
  }
  const address = parts[0] ?? '';
  const prefix = parts[1] ?? '';
  const family = isIP(address);
  if (!family || !/^\d+$/.test(prefix)) {
    return false;
  }
  const prefixLength = Number(prefix);
  return Number.isSafeInteger(prefixLength) && prefixLength >= 0 && prefixLength <= (family === 4 ? 32 : 128);
}

function normalizeHost(host: string): string {
  return host.toLowerCase().replace(/^::ffff:/u, '');
}

function hostPatternMatches(pattern: string, host: string): boolean {
  if (pattern === '*' || normalizeHost(pattern) === host) {
    return true;
  }
  const parts = pattern.split('/');
  if (parts.length !== 2 || isIP(parts[0] ?? '') === 0 || isIP(host) === 0) {
    return false;
  }
  return ipInCidr(host, parts[0] ?? '', Number(parts[1]));
}

function ipInCidr(address: string, network: string, prefix: number): boolean {
  const addressFamily = isIP(address);
  if ((addressFamily !== 4 && addressFamily !== 6) || addressFamily !== isIP(network)) {
    return false;
  }
  const addressBytes = ipBytes(address, addressFamily);
  const networkBytes = ipBytes(network, addressFamily);
  if (!addressBytes || !networkBytes) {
    return false;
  }
  const fullBytes = Math.floor(prefix / 8);
  const remainingBits = prefix % 8;
  for (let index = 0; index < fullBytes; index += 1) {
    if (addressBytes[index] !== networkBytes[index]) {
      return false;
    }
  }
  if (remainingBits === 0) {
    return true;
  }
  const mask = (0xff << (8 - remainingBits)) & 0xff;
  return ((addressBytes[fullBytes] ?? 0) & mask) === ((networkBytes[fullBytes] ?? 0) & mask);
}

function ipBytes(address: string, family: 4 | 6): Uint8Array | undefined {
  if (family === 4) {
    const octets = address.split('.').map(Number);
    return octets.length === 4 && octets.every((octet) => octet >= 0 && octet <= 255)
      ? Uint8Array.from(octets)
      : undefined;
  }
  let normalized = address.toLowerCase().split('%')[0] ?? '';
  if (normalized.includes('.')) {
    const lastColon = normalized.lastIndexOf(':');
    const octets = normalized.slice(lastColon + 1).split('.').map(Number);
    if (octets.length !== 4 || octets.some((octet) => !Number.isInteger(octet) || octet < 0 || octet > 255)) {
      return undefined;
    }
    const first = ((octets[0] ?? 0) << 8) | (octets[1] ?? 0);
    const second = ((octets[2] ?? 0) << 8) | (octets[3] ?? 0);
    normalized = `${normalized.slice(0, lastColon)}:${first.toString(16)}:${second.toString(16)}`;
  }
  const halves = normalized.split('::');
  if (halves.length > 2) {
    return undefined;
  }
  const left = halves[0] ? halves[0].split(':') : [];
  const right = halves.length === 2 && halves[1] ? halves[1].split(':') : [];
  const missingGroups = 8 - left.length - right.length;
  if ((halves.length === 1 && missingGroups !== 0) || (halves.length === 2 && missingGroups < 1)) {
    return undefined;
  }
  const groups = [...left, ...Array.from({ length: missingGroups }, () => '0'), ...right];
  if (groups.length !== 8 || groups.some((group) => !/^[0-9a-f]{1,4}$/u.test(group))) {
    return undefined;
  }
  const bytes = new Uint8Array(16);
  for (let index = 0; index < groups.length; index += 1) {
    const value = Number.parseInt(groups[index] ?? '0', 16);
    bytes[index * 2] = value >>> 8;
    bytes[index * 2 + 1] = value & 0xff;
  }
  return bytes;
}
