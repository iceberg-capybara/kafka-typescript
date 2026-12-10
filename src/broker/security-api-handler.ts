import {
  clusterAuthorizationFailed,
  delegationTokenAuthDisabled,
  delegationTokenAuthorizationFailed,
  delegationTokenExpired,
  delegationTokenNotFound,
  delegationTokenOwnerMismatch,
  delegationTokenRequestNotAllowed,
  duplicateResource,
  invalidPrincipalType,
  invalidRequest,
  kafkaStorageError,
  notController,
  requestTimedOut,
  resourceNotFound,
  unacceptableCredential,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { isIP } from 'node:net';
import { lookup } from 'node:dns/promises';
import { createHash, createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { KafkaProtocolError } from '../errors.js';
import { decodeEnvelopeClientHostAddress, decodeEnvelopePrincipal, decodeEnvelopeRequest, encodeEnvelopeEmbeddedResponse, encodeEnvelopeResponse, envelopeApiKey } from '../protocol/envelope.js';
import { aclsMaxVersion, aclsMinVersion, createAclsApiKey, decodeCreateAclsRequest, decodeDeleteAclsRequest, decodeDescribeAclsRequest, deleteAclsApiKey, describeAclsApiKey, encodeCreateAclsResponse, encodeDeleteAclsResponse, encodeDescribeAclsResponse, type KafkaAclBinding, type KafkaDeleteAclsFilterResult } from '../protocol/acl.js';
import { alterClientQuotasApiKey, clientQuotasMaxVersion, clientQuotasMinVersion, decodeAlterClientQuotasRequest, decodeDescribeClientQuotasRequest, describeClientQuotasApiKey, encodeAlterClientQuotasResponse, encodeDescribeClientQuotasResponse, type KafkaAlterClientQuotasResult, type KafkaClientQuotaEntityComponent, type KafkaDescribeClientQuotasFilterComponent } from '../protocol/client-quotas.js';
import type { KafkaClientQuotaRecord } from '../protocol/metadata-record.js';
import { kafkaAclBindingKey, kafkaAclFilterMatches, kafkaAclOperations, kafkaAclResourceTypes, validateKafkaAclBinding, validateKafkaAclFilter } from './acl-authorizer.js';
import { alterUserScramCredentialsApiKey, decodeAlterUserScramCredentialsRequest, decodeDescribeUserScramCredentialsRequest, describeUserScramCredentialsApiKey, encodeAlterUserScramCredentialsResponse, encodeDescribeUserScramCredentialsResponse, type KafkaAlterUserScramCredentialsResult, type KafkaScramMechanism } from '../protocol/scram-admin.js';
import { createDelegationTokenApiKey, createDelegationTokenMaxVersion, createDelegationTokenMinVersion, decodeCreateDelegationTokenRequest, decodeDescribeDelegationTokenRequest, decodeExpireDelegationTokenRequest, decodeRenewDelegationTokenRequest, describeDelegationTokenApiKey, describeDelegationTokenMaxVersion, describeDelegationTokenMinVersion, encodeCreateDelegationTokenResponse, encodeDescribeDelegationTokenResponse, encodeExpireDelegationTokenResponse, encodeRenewDelegationTokenResponse, expireDelegationTokenApiKey, expireDelegationTokenMaxVersion, expireDelegationTokenMinVersion, renewDelegationTokenApiKey, renewDelegationTokenMaxVersion, renewDelegationTokenMinVersion } from '../protocol/delegation-token.js';
import { type KafkaRequestQuotaContext } from './connection-manager.js';
import { generateKafkaUuid } from '../storage/storage-format.js';
import { createKafkaSaslSession, handleSaslAuthenticate, handleSaslHandshake, type KafkaSaslSession } from './scram-authenticator.js';
import type { KafkaAccessControlEntryRecord, KafkaDelegationTokenRecord, KafkaRemoveAccessControlEntryRecord, KafkaRemoveDelegationTokenRecord, KafkaRemoveUserScramCredentialRecord, KafkaUserScramCredentialRecord } from '../protocol/metadata-record.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import { decodeBrokerRequest, controllerApiVersions } from './protocol.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaRaftController } from '../raft/controller.js';
import type { KafkaPlainSaslAuthenticator, KafkaOAuthBearerAuthenticator } from './scram-authenticator.js';
import type { KafkaBrokerServerAddress } from './server.js';

interface KafkaControllerForwardContext {
  readonly clientId: string | null;
  readonly clientHost: string;
  readonly principal: string;
  readonly tokenAuthenticated: boolean;
}

const scramMinimumIterations = 4_096;
const scramMaximumIterations = 16_384;
const clusterResourceName = 'kafka-cluster';

function scramMechanismId(value: number): KafkaScramMechanism | undefined {
  return value === 1 || value === 2 ? value : undefined;
}

function validScramUsername(name: string): boolean {
  return name.length > 0 && !name.includes('\0');
}

function createScramCredentialRecord(
  name: string,
  mechanism: KafkaScramMechanism,
  salt: Uint8Array,
  saltedPassword: Uint8Array,
  iterations: number,
): KafkaUserScramCredentialRecord {
  const digest = mechanism === 1 ? 'sha256' : 'sha512';
  const clientKey = createHmac(digest, saltedPassword).update('Client Key', 'utf8').digest();
  const storedKey = createHash(digest).update(clientKey).digest();
  clientKey.fill(0);
  const serverKey = createHmac(digest, saltedPassword).update('Server Key', 'utf8').digest();
  return {
    type: 'user-scram-credential',
    name,
    mechanism,
    salt: Uint8Array.from(salt),
    storedKey,
    serverKey,
    iterations,
  };
}

function kafkaPrincipalParts(principal: string): { readonly principalType: string; readonly principalName: string } {
  const separator = principal.indexOf(':');
  return separator > 0
    ? { principalType: principal.slice(0, separator), principalName: principal.slice(separator + 1) }
    : { principalType: 'User', principalName: principal };
}

function compareKafkaAcls(left: KafkaAccessControlEntryRecord, right: KafkaAccessControlEntryRecord): number {
  return left.resourceType - right.resourceType || left.resourceName.localeCompare(right.resourceName) ||
    left.patternType - right.patternType || left.principal.localeCompare(right.principal) ||
    left.host.localeCompare(right.host) || left.operation - right.operation ||
    left.permissionType - right.permissionType;
}

function canonicalClientQuotaEntity(
  entity: readonly KafkaClientQuotaEntityComponent[],
): readonly KafkaClientQuotaEntityComponent[] {
  return [...entity].sort((left, right) => left.entityType.localeCompare(right.entityType));
}

function clientQuotaEntityKey(entity: readonly KafkaClientQuotaEntityComponent[]): string {
  return JSON.stringify(canonicalClientQuotaEntity(entity)
    .map(({ entityType, entityName }) => [entityType, entityName]));
}

function validateKafkaClientQuotaFilter(
  components: readonly KafkaDescribeClientQuotasFilterComponent[],
): string | undefined {
  const seen = new Set<string>();
  for (const component of components) {
    if (!['user', 'client-id', 'ip'].includes(component.entityType)) {
      return `Unhandled client quota entity type: ${component.entityType}`;
    }
    if (seen.has(component.entityType)) {
      return `Duplicate client quota filter entity type: ${component.entityType}`;
    }
    seen.add(component.entityType);
    if (component.matchType === 0) {
      if (component.match === null) {
        return `Exact client quota filter for ${component.entityType} requires a match value.`;
      }
    } else if (component.matchType === 1 || component.matchType === 2) {
      if (component.match !== null) {
        return `Client quota filter match value must be null for match type ${component.matchType}.`;
      }
    } else {
      return `Unsupported client quota filter match type: ${component.matchType}`;
    }
  }
  return undefined;
}

function clientQuotaFilterMatches(
  components: readonly KafkaDescribeClientQuotasFilterComponent[],
  strict: boolean,
  entity: readonly KafkaClientQuotaEntityComponent[],
): boolean {
  const filters = new Map(components.map((component) => [component.entityType, component]));
  const values = new Map(entity.map(({ entityType, entityName }) => [entityType, entityName]));
  if (strict && entity.some(({ entityType }) => !filters.has(entityType))) {
    return false;
  }
  return components.every((component) => {
    if (!values.has(component.entityType)) {
      return false;
    }
    const name = values.get(component.entityType);
    switch (component.matchType) {
      case 0:
        return name === component.match;
      case 1:
        return name === null;
      case 2:
        return name !== null && name !== undefined;
      default:
        return false;
    }
  });
}

async function validateKafkaClientQuotaEntity(
  entity: readonly KafkaClientQuotaEntityComponent[],
): Promise<string | undefined> {
  if (entity.length === 0 || entity.length > 2) {
    return 'Invalid empty or oversized client quota entity.';
  }
  const types = new Set<string>();
  for (const component of entity) {
    if (!['user', 'client-id', 'ip'].includes(component.entityType)) {
      return `Unhandled client quota entity type: ${component.entityType}`;
    }
    if (types.has(component.entityType)) {
      return `Duplicate client quota entity entry: ${component.entityType}`;
    }
    types.add(component.entityType);
    if (component.entityName === '') {
      return `Empty ${component.entityType} is not supported.`;
    }
  }
  const hasIp = types.has('ip');
  if (hasIp && (types.has('user') || types.has('client-id'))) {
    return 'IP quota entities cannot be combined with user or client-id entities.';
  }
  if (!hasIp && !types.has('user') && !types.has('client-id')) {
    return 'Invalid empty client quota entity.';
  }
  const ipEntity = entity.find(({ entityType }) => entityType === 'ip');
  if (ipEntity?.entityName !== null && ipEntity?.entityName !== undefined && isIP(ipEntity.entityName) === 0) {
    try {
      await lookup(ipEntity.entityName);
    } catch {
      return `${ipEntity.entityName} is not a valid IP or resolvable host.`;
    }
  }
  return undefined;
}

function validateKafkaClientQuotaValue(
  key: string,
  value: number,
  remove: boolean,
  ipEntity: boolean,
): string | undefined {
  if (remove) {
    return undefined;
  }
  const type = ipEntity
    ? key === 'connection_creation_rate' ? 'int' : undefined
    : key === 'producer_byte_rate' || key === 'consumer_byte_rate' ? 'long'
      : key === 'request_percentage' || key === 'controller_mutation_rate' ? 'double'
        : undefined;
  if (type === undefined) {
    return `Invalid client quota configuration key: ${key}`;
  }
  if (!Number.isFinite(value)) {
    return `Quota ${key} must be a finite number.`;
  }
  if (value <= 0) {
    return `Quota ${key} must be greater than 0.`;
  }
  if (type === 'int' && value > 0x7fff_ffff) {
    return `Proposed value for ${key} is too large for an INT.`;
  }
  if (type === 'long' && value > Number(0x7fff_ffff_ffff_ffffn)) {
    return `Proposed value for ${key} is too large for a LONG.`;
  }
  if ((type === 'int' || type === 'long') && Math.abs(value % 1) > 1e-6) {
    return `${key} cannot be a fractional value.`;
  }
  return undefined;
}

export interface KafkaSecurityApiHandlerContext {
  readonly plainSaslAuthenticator: KafkaPlainSaslAuthenticator | undefined;
  readonly oauthBearerAuthenticator: KafkaOAuthBearerAuthenticator | undefined;
  readonly connectionsMaxReauthMs: number;
  readonly delegationTokenSecretKey: () => string | undefined;
  readonly delegationTokenMaxLifetimeMs: number;
  readonly delegationTokenExpiryTimeMs: number;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireController: () => KafkaRaftController;
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly forwardControllerRequest: (
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    endpoint: { readonly host: string; readonly port: number },
    forwardContext: KafkaControllerForwardContext,
  ) => Promise<Uint8Array>;
  readonly forwardScramAlterRequest: (
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ) => Promise<Uint8Array>;
  readonly brokerAddresses: () => readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly dispatch: (
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ) => Promise<Uint8Array | null>;
}

export class KafkaSecurityApiHandler {
  private aclAlterationTail: Promise<void> = Promise.resolve();
  private clientQuotaAlterationTail: Promise<void> = Promise.resolve();
  private scramCredentialAlterationTail: Promise<void> = Promise.resolve();
  private delegationTokenAlterationTail: Promise<void> = Promise.resolve();

  constructor(private readonly context: KafkaSecurityApiHandlerContext) {}

  private get connectionsMaxReauthMs(): number { return this.context.connectionsMaxReauthMs; }
  private get delegationTokenSecretKey(): string | undefined { return this.context.delegationTokenSecretKey(); }
  private get delegationTokenMaxLifetimeMs(): number { return this.context.delegationTokenMaxLifetimeMs; }
  private get delegationTokenExpiryTimeMs(): number { return this.context.delegationTokenExpiryTimeMs; }
  private requireLogManager(): KafkaLogManager { return this.context.requireLogManager(); }
  private requireController(): KafkaRaftController { return this.context.requireController(); }
  private isAuthorized(principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number): boolean {
    return this.context.isAuthorized(principal, clientHost, resourceType, resourceName, operation);
  }
  private forwardControllerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    endpoint: { readonly host: string; readonly port: number },
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.context.forwardControllerRequest(apiKey, apiVersion, body, endpoint, forwardContext);
  }
  private forwardScramAlterRequest(
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    return this.context.forwardScramAlterRequest(body, broker);
  }
  private brokerAddresses(): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    return this.context.brokerAddresses();
  }
  private dispatch(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return this.context.dispatch(request, signal, listener, clientHost, connectionId, saslSession, quotaContext);
  }

  async dispatchSecurityApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    switch (request.apiKey) {
      case saslHandshakeApiKey:
        if (request.apiVersion < 0 || request.apiVersion > 1) {
          throw new KafkaProtocolError(`SaslHandshake API version ${request.apiVersion} is not supported`);
        }
        return handleSaslHandshake(saslSession, request.apiVersion, request.body);
      case saslAuthenticateApiKey:
        return handleSaslAuthenticate(
          saslSession,
          request.apiVersion,
          request.body,
          this.requireLogManager(),
          this.delegationTokenSecretKey,
          this.context.plainSaslAuthenticator,
          clientHost,
          this.context.oauthBearerAuthenticator,
          this.connectionsMaxReauthMs,
        );
      case createDelegationTokenApiKey:
        if (listener !== 'broker') {
          throw new KafkaProtocolError('CreateDelegationToken is only supported on the broker listener');
        }
        if (request.apiVersion < createDelegationTokenMinVersion ||
          request.apiVersion > createDelegationTokenMaxVersion) {
          throw new KafkaProtocolError(`CreateDelegationToken API version ${request.apiVersion} is not supported`);
        }
        return this.createDelegationTokenResponse(request.apiVersion, request.body, saslSession, clientHost);
      case renewDelegationTokenApiKey:
        if (listener !== 'broker') {
          throw new KafkaProtocolError('RenewDelegationToken is only supported on the broker listener');
        }
        if (request.apiVersion < renewDelegationTokenMinVersion ||
          request.apiVersion > renewDelegationTokenMaxVersion) {
          throw new KafkaProtocolError(`RenewDelegationToken API version ${request.apiVersion} is not supported`);
        }
        return this.renewDelegationTokenResponse(request.apiVersion, request.body, saslSession);
      case expireDelegationTokenApiKey:
        if (listener !== 'broker') {
          throw new KafkaProtocolError('ExpireDelegationToken is only supported on the broker listener');
        }
        if (request.apiVersion < expireDelegationTokenMinVersion ||
          request.apiVersion > expireDelegationTokenMaxVersion) {
          throw new KafkaProtocolError(`ExpireDelegationToken API version ${request.apiVersion} is not supported`);
        }
        return this.expireDelegationTokenResponse(request.apiVersion, request.body, saslSession);
      case describeDelegationTokenApiKey:
        if (listener !== 'broker') {
          throw new KafkaProtocolError('DescribeDelegationToken is only supported on the broker listener');
        }
        if (request.apiVersion < describeDelegationTokenMinVersion ||
          request.apiVersion > describeDelegationTokenMaxVersion) {
          throw new KafkaProtocolError(`DescribeDelegationToken API version ${request.apiVersion} is not supported`);
        }
        return this.describeDelegationTokenResponse(
          request.apiVersion,
          request.body,
          saslSession,
          clientHost,
        );
      case describeUserScramCredentialsApiKey:
        if (request.apiVersion !== 0) {
          throw new KafkaProtocolError(
            `DescribeUserScramCredentials API version ${request.apiVersion} is not supported`,
          );
        }
        return this.describeUserScramCredentialsResponse(request.body, this.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.cluster,
          clusterResourceName,
          kafkaAclOperations.describe,
        ));
      case alterUserScramCredentialsApiKey:
        if (request.apiVersion !== 0) {
          throw new KafkaProtocolError(
            `AlterUserScramCredentials API version ${request.apiVersion} is not supported`,
          );
        }
        try {
          return await this.alterUserScramCredentialsResponse(request.body, this.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            clusterResourceName,
            kafkaAclOperations.alter,
          ));
        } finally {
          request.body.fill(0);
        }
      case describeAclsApiKey:
        if (request.apiVersion < aclsMinVersion || request.apiVersion > aclsMaxVersion) {
          throw new KafkaProtocolError(`DescribeAcls API version ${request.apiVersion} is not supported`);
        }
        return this.describeAclsResponse(
          request.apiVersion,
          request.body,
          this.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            clusterResourceName,
            kafkaAclOperations.describe,
          ),
        );
      case createAclsApiKey:
        if (request.apiVersion < aclsMinVersion || request.apiVersion > aclsMaxVersion) {
          throw new KafkaProtocolError(`CreateAcls API version ${request.apiVersion} is not supported`);
        }
        return this.createAclsResponse(
          request.apiVersion,
          request.body,
          listener,
          this.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            clusterResourceName,
            kafkaAclOperations.alter,
          ),
          {
            clientId: request.clientId,
            clientHost,
            principal: saslSession.principal,
            tokenAuthenticated: saslSession.tokenAuthenticated,
          },
        );
      case deleteAclsApiKey:
        if (request.apiVersion < aclsMinVersion || request.apiVersion > aclsMaxVersion) {
          throw new KafkaProtocolError(`DeleteAcls API version ${request.apiVersion} is not supported`);
        }
        return this.deleteAclsResponse(
          request.apiVersion,
          request.body,
          listener,
          this.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            clusterResourceName,
            kafkaAclOperations.alter,
          ),
          {
            clientId: request.clientId,
            clientHost,
            principal: saslSession.principal,
            tokenAuthenticated: saslSession.tokenAuthenticated,
          },
        );
      case describeClientQuotasApiKey:
        if (request.apiVersion < clientQuotasMinVersion || request.apiVersion > clientQuotasMaxVersion) {
          throw new KafkaProtocolError(`DescribeClientQuotas API version ${request.apiVersion} is not supported`);
        }
        return this.describeClientQuotasResponse(
          request.apiVersion,
          request.body,
          this.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            clusterResourceName,
            kafkaAclOperations.describe,
          ),
        );
      case alterClientQuotasApiKey:
        if (request.apiVersion < clientQuotasMinVersion || request.apiVersion > clientQuotasMaxVersion) {
          throw new KafkaProtocolError(`AlterClientQuotas API version ${request.apiVersion} is not supported`);
        }
        return this.alterClientQuotasResponse(
          request.apiVersion,
          request.body,
          listener,
          this.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            clusterResourceName,
            kafkaAclOperations.alter,
          ),
          {
            clientId: request.clientId,
            clientHost,
            principal: saslSession.principal,
            tokenAuthenticated: saslSession.tokenAuthenticated,
          },
        );
      case envelopeApiKey: {
        if (listener !== 'controller') {
          throw new KafkaProtocolError('Envelope is only supported on the controller listener');
        }
        if (request.apiVersion !== 0) {
          return encodeEnvelopeResponse({ responseData: null, errorCode: unsupportedVersion });
        }
        let envelope;
        try {
          envelope = decodeEnvelopeRequest(request.body);
        } catch {
          return encodeEnvelopeResponse({ responseData: null, errorCode: invalidRequest });
        }
        if (!this.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.cluster,
          clusterResourceName,
          kafkaAclOperations.clusterAction,
        )) {
          return encodeEnvelopeResponse({ responseData: null, errorCode: clusterAuthorizationFailed });
        }
        let forwardedRequest;
        let forwardedClientHost: string;
        let forwardedPrincipal = {
          principal: saslSession.principal,
          tokenAuthenticated: saslSession.tokenAuthenticated,
        };
        try {
          forwardedRequest = decodeBrokerRequest(envelope.requestData);
          forwardedClientHost = decodeEnvelopeClientHostAddress(envelope.clientHostAddress);
          if (envelope.requestPrincipal !== null) {
            forwardedPrincipal = decodeEnvelopePrincipal(envelope.requestPrincipal);
          }
        } catch {
          return encodeEnvelopeResponse({ responseData: null, errorCode: invalidRequest });
        }
        if (forwardedRequest.apiKey === envelopeApiKey ||
          (forwardedRequest.apiKey !== createAclsApiKey && forwardedRequest.apiKey !== deleteAclsApiKey &&
            forwardedRequest.apiKey !== alterClientQuotasApiKey)) {
          return encodeEnvelopeResponse({ responseData: null, errorCode: invalidRequest });
        }
        const supportedVersion = controllerApiVersions.find(({ apiKey }) => apiKey === forwardedRequest.apiKey);
        if (!supportedVersion || forwardedRequest.apiVersion < supportedVersion.minVersion ||
          forwardedRequest.apiVersion > supportedVersion.maxVersion) {
          return encodeEnvelopeResponse({ responseData: null, errorCode: unsupportedVersion });
        }
        const forwardedSession = createKafkaSaslSession();
        forwardedSession.principal = forwardedPrincipal.principal;
        forwardedSession.tokenAuthenticated = forwardedPrincipal.tokenAuthenticated;
        const forwardedBody = await this.dispatch(
          forwardedRequest,
          signal,
          'controller',
          forwardedClientHost,
          connectionId,
          forwardedSession,
          quotaContext,
        );
        const responseData = forwardedBody === null
          ? null
          : encodeEnvelopeEmbeddedResponse(
            forwardedRequest.apiKey,
            forwardedRequest.apiVersion,
            forwardedRequest.correlationId,
            forwardedBody,
          );
        return encodeEnvelopeResponse({ responseData, errorCode: 0 });
      }
      default:
        throw new KafkaProtocolError('Kafka security API handler did not match the request');
    }
  }

  describeAclsResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    let request;
    try {
      request = decodeDescribeAclsRequest(apiVersion, body);
    } catch {
      return encodeDescribeAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'DescribeAcls request is malformed.',
        resources: [],
      });
    }
    const filterError = validateKafkaAclFilter(request.filter, apiVersion);
    if (filterError !== undefined) {
      return encodeDescribeAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: filterError,
        resources: [],
      });
    }
    if (!authorized) {
      return encodeDescribeAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe ACLs.',
        resources: [],
      });
    }
    const grouped = new Map<string, {
      resourceType: number;
      resourceName: string;
      patternType: number;
      acls: Array<Pick<KafkaAclBinding, 'principal' | 'host' | 'operation' | 'permissionType'>>;
    }>();
    const acls = this.requireLogManager().getAcls()
      .filter((acl) => kafkaAclFilterMatches(request.filter, acl))
      .sort(compareKafkaAcls);
    for (const acl of acls) {
      const key = JSON.stringify([acl.resourceType, acl.resourceName, acl.patternType]);
      let resource = grouped.get(key);
      if (!resource) {
        resource = {
          resourceType: acl.resourceType,
          resourceName: acl.resourceName,
          patternType: acl.patternType,
          acls: [],
        };
        grouped.set(key, resource);
      }
      resource.acls.push({
        principal: acl.principal,
        host: acl.host,
        operation: acl.operation,
        permissionType: acl.permissionType,
      });
    }
    return encodeDescribeAclsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      resources: [...grouped.values()],
    });
  }

  describeClientQuotasResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    let request;
    try {
      request = decodeDescribeClientQuotasRequest(apiVersion, body);
    } catch {
      return encodeDescribeClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'DescribeClientQuotas request is malformed.',
        entries: null,
      });
    }
    const filterError = validateKafkaClientQuotaFilter(request.components);
    if (filterError !== undefined) {
      return encodeDescribeClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: filterError,
        entries: null,
      });
    }
    if (!authorized) {
      return encodeDescribeClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe client quotas.',
        entries: null,
      });
    }

    const grouped = new Map<string, {
      entity: readonly KafkaClientQuotaEntityComponent[];
      values: Array<{ key: string; value: number }>;
    }>();
    for (const record of this.requireLogManager().getClientQuotaRecords()) {
      const entityKey = clientQuotaEntityKey(record.entity);
      const entity = canonicalClientQuotaEntity(record.entity);
      if (!clientQuotaFilterMatches(request.components, request.strict, entity)) {
        continue;
      }
      let entry = grouped.get(entityKey);
      if (!entry) {
        entry = { entity, values: [] };
        grouped.set(entityKey, entry);
      }
      entry.values.push({ key: record.key, value: record.value });
    }
    const entries = [...grouped.values()]
      .map((entry) => ({ ...entry, values: entry.values.sort((left, right) => left.key.localeCompare(right.key)) }))
      .sort((left, right) => clientQuotaEntityKey(left.entity).localeCompare(clientQuotaEntityKey(right.entity)));
    return encodeDescribeClientQuotasResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      entries,
    });
  }

  alterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const operation = this.clientQuotaAlterationTail.then(() =>
      this.performAlterClientQuotasResponse(apiVersion, body, listener, authorized, forwardContext));
    this.clientQuotaAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performAlterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeAlterClientQuotasRequest(apiVersion, body);
    } catch {
      return encodeAlterClientQuotasResponse(apiVersion, { throttleTimeMs: 0, entries: [] });
    }
    const results: KafkaAlterClientQuotasResult[] = request.entries.map((entry) => ({
      errorCode: 0,
      errorMessage: null,
      entity: entry.entity,
    }));
    if (!authorized) {
      return encodeAlterClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        entries: results.map((entry) => ({
          ...entry,
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to alter client quotas.',
        })),
      });
    }

    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const endpoint = controller.leaderEndpoint;
      if (endpoint) {
        return this.forwardControllerRequest(alterClientQuotasApiKey, apiVersion, body, endpoint, forwardContext);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeAlterClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        entries: results.map((entry) => ({
          ...entry,
          errorCode: notController,
          errorMessage: 'This node is not the active Kafka controller.',
        })),
      });
    }

    const entityCounts = new Map<string, number>();
    for (const entry of request.entries) {
      const key = clientQuotaEntityKey(entry.entity);
      entityCounts.set(key, (entityCounts.get(key) ?? 0) + 1);
    }
    const currentByEntity = new Map<string, Map<string, number>>();
    for (const record of this.requireLogManager().getClientQuotaRecords()) {
      const entityKey = clientQuotaEntityKey(record.entity);
      let values = currentByEntity.get(entityKey);
      if (!values) {
        values = new Map();
        currentByEntity.set(entityKey, values);
      }
      values.set(record.key, record.value);
    }

    const records: KafkaClientQuotaRecord[] = [];
    const recordEntryIndexes: number[] = [];
    for (let index = 0; index < request.entries.length; index += 1) {
      const entry = request.entries[index];
      const result = results[index];
      if (!entry || !result) {
        continue;
      }
      const entity = canonicalClientQuotaEntity(entry.entity);
      const entityKey = clientQuotaEntityKey(entity);
      const error = entityCounts.get(entityKey) !== 1
        ? 'Duplicate client quota entity in request.'
        : await validateKafkaClientQuotaEntity(entity);
      if (error !== undefined) {
        results[index] = { ...result, errorCode: invalidRequest, errorMessage: error };
        continue;
      }

      const seenKeys = new Set<string>();
      const plannedRecords: KafkaClientQuotaRecord[] = [];
      let validationError: string | undefined;
      const currentValues = currentByEntity.get(entityKey);
      const ipEntity = entity.some(({ entityType }) => entityType === 'ip');
      for (const operation of entry.ops) {
        if (seenKeys.has(operation.key)) {
          validationError = `Duplicate quota key ${operation.key}.`;
          break;
        }
        seenKeys.add(operation.key);
        const quotaValueError = validateKafkaClientQuotaValue(operation.key, operation.value, operation.remove, ipEntity);
        if (quotaValueError !== undefined) {
          validationError = quotaValueError;
          break;
        }
        const currentValue = currentValues?.get(operation.key);
        if (operation.remove) {
          if (currentValue !== undefined) {
            plannedRecords.push({
              type: 'client-quota', entity, key: operation.key, value: 0, remove: true,
            });
          }
        } else if (currentValue !== operation.value) {
          plannedRecords.push({
            type: 'client-quota', entity, key: operation.key, value: operation.value, remove: false,
          });
        }
      }
      if (validationError !== undefined) {
        results[index] = { ...result, errorCode: invalidRequest, errorMessage: validationError };
        continue;
      }
      for (const record of plannedRecords) {
        records.push(record);
        recordEntryIndexes.push(index);
      }
    }

    if (request.validateOnly || records.length === 0) {
      return encodeAlterClientQuotasResponse(apiVersion, { throttleTimeMs: 0, entries: results });
    }
    try {
      const status = await this.requireLogManager().alterClientQuotaRecords(records, 30_000);
      if (status === 'timeout') {
        for (const index of new Set(recordEntryIndexes)) {
          const result = results[index];
          if (result) {
            results[index] = {
              ...result,
              errorCode: requestTimedOut,
              errorMessage: 'Timed out waiting for client quota metadata to commit.',
            };
          }
        }
      }
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : 'Client quota metadata update failed.';
      for (const index of new Set(recordEntryIndexes)) {
        const result = results[index];
        if (result) {
          results[index] = { ...result, errorCode: kafkaStorageError, errorMessage: message };
        }
      }
    }
    return encodeAlterClientQuotasResponse(apiVersion, { throttleTimeMs: 0, entries: results });
  }

  async createAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const operation = this.aclAlterationTail.then(() =>
      this.performCreateAclsResponse(apiVersion, body, listener, authorized, forwardContext));
    this.aclAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performCreateAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeCreateAclsRequest(apiVersion, body);
    } catch {
      return encodeCreateAclsResponse(apiVersion, { throttleTimeMs: 0, results: [] });
    }
    if (!authorized) {
      return encodeCreateAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        results: request.creations.map(() => ({
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to create ACLs.',
        })),
      });
    }
    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const endpoint = controller.leaderEndpoint;
      if (endpoint) {
        return this.forwardControllerRequest(createAclsApiKey, apiVersion, body, endpoint, forwardContext);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeCreateAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        results: request.creations.map(() => ({
          errorCode: notController,
          errorMessage: 'This node is not the active Kafka controller.',
        })),
      });
    }

    const logManager = this.requireLogManager();
    const knownAcls = new Set(logManager.getAcls().map(kafkaAclBindingKey));
    const records: KafkaAccessControlEntryRecord[] = [];
    const resultCodes = request.creations.map(() => ({ errorCode: 0, errorMessage: null as string | null }));
    const recordResultIndices = new Map<string, number[]>();
    for (let index = 0; index < request.creations.length; index += 1) {
      const binding = request.creations[index];
      if (!binding) {
        continue;
      }
      const validationError = validateKafkaAclBinding(binding, apiVersion);
      if (validationError !== undefined) {
        resultCodes[index] = { errorCode: invalidRequest, errorMessage: validationError };
        continue;
      }
      const key = kafkaAclBindingKey(binding);
      if (knownAcls.has(key)) {
        continue;
      }
      knownAcls.add(key);
      records.push({ type: 'access-control-entry', id: generateKafkaUuid(), ...binding });
      recordResultIndices.set(key, [index]);
    }
    if (records.length > 0) {
      try {
        const result = await logManager.alterAclRecords(records);
        if (result === 'timeout') {
          for (const indexes of recordResultIndices.values()) {
            for (const index of indexes) {
              resultCodes[index] = {
                errorCode: requestTimedOut,
                errorMessage: 'Timed out waiting for ACL metadata to commit.',
              };
            }
          }
        }
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : 'ACL metadata update failed.';
        for (const indexes of recordResultIndices.values()) {
          for (const index of indexes) {
            resultCodes[index] = { errorCode: kafkaStorageError, errorMessage: message };
          }
        }
      }
    }
    return encodeCreateAclsResponse(apiVersion, { throttleTimeMs: 0, results: resultCodes });
  }

  async deleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const operation = this.aclAlterationTail.then(() =>
      this.performDeleteAclsResponse(apiVersion, body, listener, authorized, forwardContext));
    this.aclAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performDeleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeDeleteAclsRequest(apiVersion, body);
    } catch {
      return encodeDeleteAclsResponse(apiVersion, { throttleTimeMs: 0, filterResults: [] });
    }
    if (!authorized) {
      return encodeDeleteAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        filterResults: request.filters.map(() => ({
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to delete ACLs.',
          matchingAcls: [],
        })),
      });
    }
    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const endpoint = controller.leaderEndpoint;
      if (endpoint) {
        return this.forwardControllerRequest(deleteAclsApiKey, apiVersion, body, endpoint, forwardContext);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeDeleteAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        filterResults: request.filters.map(() => ({
          errorCode: notController,
          errorMessage: 'This node is not the active Kafka controller.',
          matchingAcls: [],
        })),
      });
    }

    const logManager = this.requireLogManager();
    const acls = logManager.getAcls().slice().sort(compareKafkaAcls);
    const recordsById = new Map<string, KafkaRemoveAccessControlEntryRecord>();
    const filterResults: KafkaDeleteAclsFilterResult[] = request.filters.map((filter) => {
      const validationError = validateKafkaAclFilter(filter, apiVersion);
      if (validationError !== undefined) {
        return { errorCode: invalidRequest, errorMessage: validationError, matchingAcls: [] };
      }
      const matchingAcls = acls.filter((acl) => kafkaAclFilterMatches(filter, acl));
      for (const acl of matchingAcls) {
        recordsById.set(acl.id, { type: 'remove-access-control-entry', id: acl.id });
      }
      return {
        errorCode: 0,
        errorMessage: null,
        matchingAcls: matchingAcls.map((acl) => ({
          errorCode: 0,
          errorMessage: null,
          acl,
        })),
      };
    });
    if (recordsById.size > 0) {
      try {
        const result = await logManager.alterAclRecords([...recordsById.values()]);
        if (result === 'timeout') {
          for (let index = 0; index < filterResults.length; index += 1) {
            const resultForFilter = filterResults[index];
            if (resultForFilter && resultForFilter.errorCode === 0 && resultForFilter.matchingAcls.length > 0) {
              filterResults[index] = {
                ...resultForFilter,
                errorCode: requestTimedOut,
                errorMessage: 'Timed out waiting for ACL metadata to commit.',
                matchingAcls: resultForFilter.matchingAcls.map((match) => ({
                  ...match,
                  errorCode: requestTimedOut,
                  errorMessage: 'Timed out waiting for ACL metadata to commit.',
                })),
              };
            }
          }
        }
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : 'ACL metadata update failed.';
        for (let index = 0; index < filterResults.length; index += 1) {
          const resultForFilter = filterResults[index];
          if (resultForFilter && resultForFilter.errorCode === 0 && resultForFilter.matchingAcls.length > 0) {
            filterResults[index] = {
              ...resultForFilter,
              errorCode: kafkaStorageError,
              errorMessage: message,
              matchingAcls: resultForFilter.matchingAcls.map((match) => ({
                ...match,
                errorCode: kafkaStorageError,
                errorMessage: message,
              })),
            };
          }
        }
      }
    }
    return encodeDeleteAclsResponse(apiVersion, { throttleTimeMs: 0, filterResults });
  }

  serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    const task = this.delegationTokenAlterationTail.then(operation);
    this.delegationTokenAlterationTail = task.then(() => undefined, () => undefined);
    return task;
  }

  async createDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeCreateDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeCreateDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        principalType: '',
        principalName: '',
        requesterPrincipalType: '',
        requesterPrincipalName: '',
        issueTimestampMs: 0n,
        expiryTimestampMs: 0n,
        maxTimestampMs: 0n,
        tokenId: '',
        hmac: new Uint8Array(0),
      });
    }
    const requester = kafkaPrincipalParts(session.principal);
    const owner = request.ownerPrincipalName
      ? { principalType: request.ownerPrincipalType || requester.principalType, principalName: request.ownerPrincipalName }
      : requester;
    const failure = (errorCode: number): Uint8Array => encodeCreateDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      principalType: owner.principalType,
      principalName: owner.principalName,
      requesterPrincipalType: requester.principalType,
      requesterPrincipalName: requester.principalName,
      issueTimestampMs: 0n,
      expiryTimestampMs: 0n,
      maxTimestampMs: 0n,
      tokenId: '',
      hmac: new Uint8Array(0),
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    const ownerIsRequester = owner.principalType === requester.principalType &&
      owner.principalName === requester.principalName;
    const createTokenAuthorized = ownerIsRequester
      ? this.isAuthorized(
        session.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        clusterResourceName,
        kafkaAclOperations.createTokens,
      )
      : owner.principalType === 'User' && this.isAuthorized(
        session.principal,
        clientHost,
        kafkaAclResourceTypes.user,
        owner.principalName,
        kafkaAclOperations.createTokens,
      );
    if (!createTokenAuthorized) {
      return failure(delegationTokenAuthorizationFailed);
    }
    const renewers = request.renewers.map(({ principalType, principalName }) => ({ principalType, principalName }));
    if (renewers.some(({ principalType, principalName }) => principalType !== 'User' || principalName.length === 0)) {
      return failure(invalidPrincipalType);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    return this.serializeDelegationTokenMutation(async () => {
      const now = Date.now();
      const maxLifetimeMs = request.maxLifetimeMs > 0n
        ? Math.min(this.delegationTokenMaxLifetimeMs, Number(request.maxLifetimeMs))
        : this.delegationTokenMaxLifetimeMs;
      if (!Number.isSafeInteger(maxLifetimeMs) || maxLifetimeMs < 1) {
        return failure(invalidRequest);
      }
      const issueTimestamp = BigInt(now);
      const maxTimestamp = BigInt(now + maxLifetimeMs);
      const expirationTimestamp = BigInt(Math.min(
        Number(maxTimestamp),
        now + this.delegationTokenExpiryTimeMs,
      ));
      const tokenId = randomUUID();
      const token: KafkaDelegationTokenRecord = {
        type: 'delegation-token',
        owner: `${owner.principalType}:${owner.principalName}`,
        requester: session.principal,
        renewers: renewers.map(({ principalType, principalName }) => `${principalType}:${principalName}`),
        issueTimestamp,
        maxTimestamp,
        expirationTimestamp,
        tokenId,
      };
      const hmac = this.delegationTokenHmac(tokenId);
      if (!hmac) {
        return failure(delegationTokenAuthDisabled);
      }
      try {
        const status = await this.requireLogManager().alterDelegationTokenRecords([token]);
        if (status === 'timeout') {
          return failure(requestTimedOut);
        }
      } catch {
        return failure(kafkaStorageError);
      }
      return encodeCreateDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: 0,
        principalType: owner.principalType,
        principalName: owner.principalName,
        requesterPrincipalType: requester.principalType,
        requesterPrincipalName: requester.principalName,
        issueTimestampMs: issueTimestamp,
        expiryTimestampMs: expirationTimestamp,
        maxTimestampMs: maxTimestamp,
        tokenId,
        hmac,
      });
    });
  }

  async renewDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeRenewDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeRenewDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        expiryTimestampMs: 0n,
      });
    }
    const failure = (errorCode: number): Uint8Array => encodeRenewDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      expiryTimestampMs: 0n,
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    const token = this.delegationTokenForHmac(request.hmac);
    if (!token) {
      return failure(delegationTokenNotFound);
    }
    if (token.owner !== session.principal && !token.renewers.includes(session.principal)) {
      return failure(delegationTokenOwnerMismatch);
    }
    const now = Date.now();
    if (Number(token.maxTimestamp) < now || Number(token.expirationTimestamp) < now) {
      return failure(delegationTokenExpired);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    return this.serializeDelegationTokenMutation(async () => {
      const renewPeriodMs = request.renewPeriodMs > 0n
        ? Math.min(this.delegationTokenExpiryTimeMs, Number(request.renewPeriodMs))
        : this.delegationTokenExpiryTimeMs;
      const expiryTimestampMs = BigInt(Math.min(Number(token.maxTimestamp), now + renewPeriodMs));
      try {
        const status = await this.requireLogManager().alterDelegationTokenRecords([{
          ...token,
          expirationTimestamp: expiryTimestampMs,
        }]);
        return encodeRenewDelegationTokenResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: status === 'updated' ? 0 : requestTimedOut,
          expiryTimestampMs: status === 'updated' ? expiryTimestampMs : 0n,
        });
      } catch {
        return failure(kafkaStorageError);
      }
    });
  }

  async expireDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeExpireDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeExpireDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        expiryTimestampMs: 0n,
      });
    }
    const failure = (errorCode: number): Uint8Array => encodeExpireDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      expiryTimestampMs: 0n,
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    const token = this.delegationTokenForHmac(request.hmac);
    if (!token) {
      return failure(delegationTokenNotFound);
    }
    if (token.owner !== session.principal && !token.renewers.includes(session.principal)) {
      return failure(delegationTokenOwnerMismatch);
    }
    const now = Date.now();
    if (request.expiryTimePeriodMs >= 0n &&
      (Number(token.maxTimestamp) < now || Number(token.expirationTimestamp) < now)) {
      return failure(delegationTokenExpired);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    return this.serializeDelegationTokenMutation(async () => {
      const expiryTimestampMs = request.expiryTimePeriodMs < 0n
        ? BigInt(now)
        : BigInt(Math.min(
          Number(token.maxTimestamp),
          now + Number(request.expiryTimePeriodMs),
        ));
      const record: KafkaDelegationTokenRecord | KafkaRemoveDelegationTokenRecord =
        request.expiryTimePeriodMs < 0n
          ? { type: 'remove-delegation-token', tokenId: token.tokenId }
          : { ...token, expirationTimestamp: expiryTimestampMs };
      try {
        const status = await this.requireLogManager().alterDelegationTokenRecords([record]);
        return encodeExpireDelegationTokenResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: status === 'updated' ? 0 : requestTimedOut,
          expiryTimestampMs: status === 'updated' ? expiryTimestampMs : 0n,
        });
      } catch {
        return failure(kafkaStorageError);
      }
    });
  }

  describeDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Uint8Array {
    let request;
    try {
      request = decodeDescribeDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeDescribeDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        tokens: [],
      });
    }
    const failure = (errorCode: number): Uint8Array => encodeDescribeDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      tokens: [],
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    if (!this.isAuthorized(
      session.principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.describeTokens,
    )) {
      return failure(delegationTokenAuthorizationFailed);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    if (request.owners?.some(({ principalType, principalName }) =>
      principalType.length === 0 || principalName.length === 0)) {
      return failure(invalidPrincipalType);
    }
    const ownerFilter = request.owners === null ? undefined : new Set(request.owners.map(({ principalType, principalName }) =>
      `${principalType}:${principalName}`));
    const now = Date.now();
    const tokens = this.requireLogManager().getDelegationTokens()
      .filter((token) => Number(token.expirationTimestamp) >= now && Number(token.maxTimestamp) >= now &&
        (ownerFilter === undefined || ownerFilter.has(token.owner)))
      .map((token) => {
        const owner = kafkaPrincipalParts(token.owner);
        const requester = kafkaPrincipalParts(token.requester);
        return {
          ...owner,
          ...(apiVersion >= 3 ? {
            requesterPrincipalType: requester.principalType,
            requesterPrincipalName: requester.principalName,
          } : {}),
          issueTimestamp: token.issueTimestamp,
          expiryTimestamp: token.expirationTimestamp,
          maxTimestamp: token.maxTimestamp,
          tokenId: token.tokenId,
          hmac: this.delegationTokenHmac(token.tokenId) ?? new Uint8Array(0),
          renewers: token.renewers.map((renewer) => kafkaPrincipalParts(renewer)),
        };
      });
    return encodeDescribeDelegationTokenResponse(apiVersion, { throttleTimeMs: 0, errorCode: 0, tokens });
  }

  delegationTokenHmac(tokenId: string): Buffer | undefined {
    if (this.delegationTokenSecretKey === undefined) {
      return undefined;
    }
    return createHmac('sha512', this.delegationTokenSecretKey).update(tokenId, 'utf8').digest();
  }

  delegationTokenForHmac(hmac: Uint8Array): KafkaDelegationTokenRecord | undefined {
    const logManager = this.requireLogManager();
    for (const token of logManager.getDelegationTokens()) {
      const expected = this.delegationTokenHmac(token.tokenId);
      if (expected && expected.byteLength === hmac.byteLength && timingSafeEqual(expected, hmac)) {
        return token;
      }
    }
    return undefined;
  }

  delegationTokenChannelAllowed(session: KafkaSaslSession): boolean {
    return session.authenticated && session.selectedMechanism !== undefined && !session.tokenAuthenticated;
  }

  describeUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Uint8Array {
    let request;
    try {
      request = decodeDescribeUserScramCredentialsRequest(0, body);
    } catch {
      return encodeDescribeUserScramCredentialsResponse(0, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'DescribeUserScramCredentials request is malformed.',
        results: [],
      });
    }
    if (!authorized) {
      return encodeDescribeUserScramCredentialsResponse(0, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe SCRAM credentials.',
        results: [],
      });
    }
    const requestedUsers = request.users === null || request.users.length === 0
      ? undefined
      : [...new Set(request.users)];
    const credentials = this.requireLogManager().getScramCredentials(requestedUsers);
    const credentialsByUser = new Map<string, typeof credentials[number][]>();
    for (const credential of credentials) {
      let userCredentials = credentialsByUser.get(credential.name);
      if (!userCredentials) {
        userCredentials = [];
        credentialsByUser.set(credential.name, userCredentials);
      }
      userCredentials.push(credential);
    }
    const users = requestedUsers ?? [...credentialsByUser.keys()].sort((left, right) => left.localeCompare(right));
    const results = users.map((user) => {
      const userCredentials = credentialsByUser.get(user) ?? [];
      return {
        user,
        errorCode: userCredentials.length === 0 && requestedUsers !== undefined ? resourceNotFound : 0,
        errorMessage: userCredentials.length === 0 && requestedUsers !== undefined
          ? `SCRAM credentials for user '${user}' were not found.`
          : null,
        credentialInfos: userCredentials.map((credential) => ({
          mechanism: credential.mechanism,
          iterations: credential.iterations,
        })),
      };
    });
    return encodeDescribeUserScramCredentialsResponse(0, {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      results,
    });
  }

  async alterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    const operation = this.scramCredentialAlterationTail.then(() =>
      this.performAlterUserScramCredentialsResponse(body, authorized));
    this.scramCredentialAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performAlterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    const request = decodeAlterUserScramCredentialsRequest(0, body);
    const users = [...new Set([
      ...request.deletions.map(({ name }) => name),
      ...request.upsertions.map(({ name }) => name),
    ])];
    if (!authorized) {
      return encodeAlterUserScramCredentialsResponse(0, {
        throttleTimeMs: 0,
        results: users.map((user) => ({
          user,
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to alter SCRAM credentials.',
        })),
      });
    }
    const results = new Map<string, KafkaAlterUserScramCredentialsResult>();
    const fail = (user: string, errorCode: number, errorMessage: string): void => {
      if (!results.has(user)) {
        results.set(user, { user, errorCode, errorMessage });
      }
    };
    const controller = this.requireController();
    if (!controller.isLeader && controller.leaderId >= 0) {
      const leader = this.brokerAddresses().find((broker) => broker.nodeId === controller.leaderId);
      if (leader) {
        return this.forwardScramAlterRequest(body, leader);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      for (const user of users) {
        fail(user, notController, 'This node is not the active Kafka controller.');
      }
    } else {
      const logManager = this.requireLogManager();
      const seen = new Set<string>();
      const records: Array<KafkaUserScramCredentialRecord | KafkaRemoveUserScramCredentialRecord> = [];
      for (const deletion of request.deletions) {
        if (results.has(deletion.name)) {
          continue;
        }
        if (seen.has(deletion.name)) {
          fail(deletion.name, duplicateResource, 'A user credential cannot be altered twice in the same request.');
          continue;
        }
        seen.add(deletion.name);
        const mechanism = scramMechanismId(deletion.mechanism);
        if (!validScramUsername(deletion.name)) {
          fail(deletion.name, unacceptableCredential, 'SCRAM user name must not be empty or contain a NUL character.');
        } else if (mechanism === undefined) {
          fail(deletion.name, 33, `SCRAM mechanism ${deletion.mechanism} is not supported.`);
        } else if (!logManager.getScramCredential(deletion.name, mechanism)) {
          fail(deletion.name, resourceNotFound, 'The SCRAM credential to delete does not exist.');
        } else {
          records.push({
            type: 'remove-user-scram-credential',
            name: deletion.name,
            mechanism,
          });
        }
      }
      for (const upsertion of request.upsertions) {
        try {
          if (results.has(upsertion.name)) {
            continue;
          }
          if (seen.has(upsertion.name)) {
            fail(upsertion.name, duplicateResource,
              'A user credential cannot be altered twice in the same request.');
            continue;
          }
          seen.add(upsertion.name);
          const mechanism = scramMechanismId(upsertion.mechanism);
          if (!validScramUsername(upsertion.name)) {
            fail(upsertion.name, unacceptableCredential,
              'SCRAM user name must not be empty or contain a NUL character.');
          } else if (mechanism === undefined) {
            fail(upsertion.name, 33, `SCRAM mechanism ${upsertion.mechanism} is not supported.`);
          } else if (!Number.isSafeInteger(upsertion.iterations) ||
            upsertion.iterations < scramMinimumIterations || upsertion.iterations > scramMaximumIterations ||
            upsertion.salt.byteLength === 0) {
            fail(upsertion.name, unacceptableCredential, 'The SCRAM credential parameters are unacceptable.');
          } else {
            records.push(createScramCredentialRecord(upsertion.name, mechanism, upsertion.salt,
              upsertion.saltedPassword, upsertion.iterations));
          }
        } finally {
          upsertion.saltedPassword.fill(0);
        }
      }
      const validRecords = records.filter((record) => !results.has(record.name));
      if (validRecords.length > 0) {
        try {
          const result = await logManager.alterScramCredentialRecords(validRecords);
          if (result === 'timeout') {
            for (const record of validRecords) {
              fail(record.name, requestTimedOut, 'Timed out waiting for SCRAM credentials to commit.');
            }
          }
        } catch (cause) {
          for (const record of validRecords) {
            fail(record.name, kafkaStorageError,
              cause instanceof Error ? cause.message : 'SCRAM credential update failed.');
          }
        }
      }
    }
    return encodeAlterUserScramCredentialsResponse(0, {
      throttleTimeMs: 0,
      results: users.map((user) => results.get(user) ?? { user, errorCode: 0, errorMessage: null }),
    });
  }
}
