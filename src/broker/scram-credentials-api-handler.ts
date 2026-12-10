import { createHash, createHmac } from 'node:crypto';
import {
  clusterAuthorizationFailed,
  duplicateResource,
  invalidRequest,
  kafkaStorageError,
  notController,
  requestTimedOut,
  resourceNotFound,
  unacceptableCredential,
} from '../protocol/error-codes.js';
import {
  decodeAlterUserScramCredentialsRequest,
  decodeDescribeUserScramCredentialsRequest,
  encodeAlterUserScramCredentialsResponse,
  encodeDescribeUserScramCredentialsResponse,
  type KafkaAlterUserScramCredentialsResult,
  type KafkaScramMechanism,
} from '../protocol/scram-admin.js';
import type {
  KafkaRemoveUserScramCredentialRecord,
  KafkaUserScramCredentialRecord,
} from '../protocol/metadata-record.js';
import type { KafkaSecurityApiHandlerContext } from './security-api-handler.js';
import type { KafkaBrokerServerAddress } from './server.js';

type KafkaScramCredentialsApiHandlerContext = Pick<KafkaSecurityApiHandlerContext,
  | 'requireLogManager'
  | 'requireController'
  | 'brokerAddresses'
  | 'forwardScramAlterRequest'
>;

const scramMinimumIterations = 4_096;
const scramMaximumIterations = 16_384;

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

export class KafkaScramCredentialsApiHandler {
  private scramCredentialAlterationTail: Promise<void> = Promise.resolve();

  constructor(private readonly context: KafkaScramCredentialsApiHandlerContext) {}

  private requireLogManager() { return this.context.requireLogManager(); }
  private requireController() { return this.context.requireController(); }
  private brokerAddresses(): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    return this.context.brokerAddresses();
  }
  private forwardScramAlterRequest(
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    return this.context.forwardScramAlterRequest(body, broker);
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
