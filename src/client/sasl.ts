import {
  createHash,
  createHmac,
  pbkdf2,
  randomBytes,
  timingSafeEqual,
} from 'node:crypto';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import {
  decodeSaslAuthenticateResponseV0,
  decodeSaslHandshakeResponse,
  encodeSaslAuthenticateRequestV0,
  encodeSaslHandshakeRequest,
  saslAuthenticateApiKey,
  saslHandshakeApiKey,
} from '../protocol/sasl.js';
import { negotiateApiVersion, type KafkaApiVersion } from '../protocol/api-versions.js';
import type { KafkaConnection } from '../network/kafka-connection.js';

export type KafkaSASLOptions =
  | {
    readonly mechanism: 'plain';
    readonly username: string;
    readonly password: string;
  }
  | {
    readonly mechanism: 'oauthbearer';
    readonly token: string;
    readonly authorizationId?: string;
    readonly extensions?: Readonly<Record<string, string>>;
  }
  | {
    readonly mechanism: 'scram-sha-256' | 'scram-sha-512';
    readonly username: string;
    readonly password: string;
    readonly tokenAuth?: boolean;
  };

interface ScramMechanism {
  readonly name: 'SCRAM-SHA-256' | 'SCRAM-SHA-512';
  readonly digest: 'sha256' | 'sha512';
  readonly keyLength: number;
}

interface ScramExchange {
  readonly clientFirstBare: string;
  readonly clientNonce: string;
}

const plainMechanism = 'PLAIN';
const oauthBearerMechanism = 'OAUTHBEARER';
const minimumScramIterations = 4_096;
const maximumScramIterations = 16_384;
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder('utf-8', { fatal: true });

export async function authenticateKafkaConnection(
  connection: KafkaConnection,
  apiVersions: readonly KafkaApiVersion[],
  options: KafkaSASLOptions | undefined,
): Promise<void> {
  if (!options) {
    return;
  }
  if (options.mechanism === 'oauthbearer') {
    validateOAuthBearerOptions(options);
  } else {
    if (typeof options.username !== 'string' || options.username.length === 0 ||
      typeof options.password !== 'string' || options.username.includes('\0') ||
      options.password.includes('\0')) {
      throw new KafkaProtocolError('Kafka SASL credentials must contain a username and no NUL characters');
    }
    if ('tokenAuth' in options && options.tokenAuth !== undefined && typeof options.tokenAuth !== 'boolean') {
      throw new KafkaProtocolError('Kafka SCRAM tokenAuth must be a boolean');
    }
  }

  const mechanism = mechanismName(options);
  const handshakeVersion = negotiateApiVersion(apiVersions, saslHandshakeApiKey, {
    minimum: 1,
    maximum: 1,
  });
  const handshakeResponse = await connection.request({
    apiKey: saslHandshakeApiKey,
    apiVersion: handshakeVersion,
    body: encodeSaslHandshakeRequest(mechanism),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  });
  const handshake = decodeSaslHandshakeResponse(handshakeResponse.body);
  if (handshake.errorCode !== 0) {
    throw new KafkaBrokerError(
      handshake.errorCode,
      `Kafka SASL handshake failed with error code ${handshake.errorCode}`,
    );
  }
  if (!handshake.mechanisms.includes(mechanism)) {
    throw new KafkaProtocolError(`Kafka broker does not offer SASL mechanism ${mechanism}`);
  }

  const authenticateVersion = negotiateApiVersion(apiVersions, saslAuthenticateApiKey, {
    minimum: 0,
    maximum: 0,
  });
  if (options.mechanism === 'plain') {
    const authBytes = Buffer.concat([
      Buffer.from([0]),
      Buffer.from(options.username, 'utf8'),
      Buffer.from([0]),
      Buffer.from(options.password, 'utf8'),
    ]);
    try {
      await authenticate(connection, authenticateVersion, authBytes);
    } finally {
      authBytes.fill(0);
    }
    return;
  }
  if (options.mechanism === 'oauthbearer') {
    const authBytes = encodeOAuthBearerClientResponse(options);
    let challenge: Uint8Array;
    try {
      challenge = await authenticate(connection, authenticateVersion, authBytes);
    } finally {
      authBytes.fill(0);
    }
    if (challenge.byteLength === 0) {
      return;
    }
    await authenticate(connection, authenticateVersion, Uint8Array.of(1));
    throw new KafkaProtocolError('Kafka OAUTHBEARER authentication returned an unexpected final response');
  }

  const scram = scramMechanism(options.mechanism);
  const exchange = createScramClientFirst(options.username, options.tokenAuth ?? false);
  const serverFirstBytes = await authenticate(
    connection,
    authenticateVersion,
    textEncoder.encode(`n,,${exchange.clientFirstBare}`),
  );
  const serverFirst = decodeScramMessage(serverFirstBytes, 'server-first');
  const serverFirstAttributes = parseScramAttributes(serverFirst);
  const serverNonce = requiredScramAttribute(serverFirstAttributes, 'r', 'server-first');
  if (!serverNonce.startsWith(exchange.clientNonce) || serverNonce.length <= exchange.clientNonce.length) {
    throw new KafkaProtocolError('Kafka SCRAM server nonce does not extend the client nonce');
  }
  const salt = decodeScramSalt(requiredScramAttribute(serverFirstAttributes, 's', 'server-first'));
  const iterations = Number(requiredScramAttribute(serverFirstAttributes, 'i', 'server-first'));
  if (!Number.isSafeInteger(iterations) || iterations < minimumScramIterations ||
    iterations > maximumScramIterations) {
    throw new KafkaProtocolError('Kafka SCRAM server selected an unsupported iteration count');
  }

  const clientFinalWithoutProof = `c=biws,r=${serverNonce}`;
  const authMessage = `${exchange.clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;
  const proof = await createScramProof(options.password, salt, iterations, scram, authMessage);
  let serverFinalBytes: Uint8Array;
  try {
    serverFinalBytes = await authenticate(
      connection,
      authenticateVersion,
      textEncoder.encode(`${clientFinalWithoutProof},p=${proof.clientProof.toString('base64')}`),
    );
  } finally {
    proof.clientProof.fill(0);
  }

  let signatureMatches: boolean;
  try {
    const serverFinal = decodeScramMessage(serverFinalBytes, 'server-final');
    const serverFinalAttributes = parseScramAttributes(serverFinal);
    const serverError = serverFinalAttributes.get('e');
    if (serverError) {
      throw new KafkaProtocolError(`Kafka SCRAM authentication failed: ${serverError}`);
    }
    const serverSignature = decodeScramSalt(
      requiredScramAttribute(serverFinalAttributes, 'v', 'server-final'),
    );
    signatureMatches = serverSignature.byteLength === proof.expectedServerSignature.byteLength &&
      timingSafeEqual(serverSignature, proof.expectedServerSignature);
  } finally {
    proof.expectedServerSignature.fill(0);
  }
  if (!signatureMatches) {
    throw new KafkaProtocolError('Kafka SCRAM server signature did not match');
  }
}

async function authenticate(
  connection: KafkaConnection,
  apiVersion: number,
  authBytes: Uint8Array,
): Promise<Uint8Array> {
  const response = await connection.request({
    apiKey: saslAuthenticateApiKey,
    apiVersion,
    body: encodeSaslAuthenticateRequestV0(authBytes),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  });
  const decoded = decodeSaslAuthenticateResponseV0(response.body);
  if (decoded.errorCode !== 0) {
    const details = decoded.errorMessage ? `: ${decoded.errorMessage}` : '';
    throw new KafkaBrokerError(
      decoded.errorCode,
      `Kafka SASL authentication failed with error code ${decoded.errorCode}${details}`,
    );
  }
  return decoded.authBytes;
}

function mechanismName(options: KafkaSASLOptions): string {
  if (options.mechanism === 'plain') {
    return plainMechanism;
  }
  if (options.mechanism === 'oauthbearer') {
    return oauthBearerMechanism;
  }
  return options.mechanism === 'scram-sha-256' ? 'SCRAM-SHA-256' : 'SCRAM-SHA-512';
}

function validateOAuthBearerOptions(options: Extract<KafkaSASLOptions, { mechanism: 'oauthbearer' }>): void {
  if (typeof options.token !== 'string' || !/^[A-Za-z0-9._~+/-]+=*$/u.test(options.token)) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER token must use the bearer token character set');
  }
  if (options.authorizationId !== undefined && !isOAuthSaslName(options.authorizationId)) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER authorization ID is invalid');
  }
  if (options.extensions !== undefined && (typeof options.extensions !== 'object' ||
    options.extensions === null || Array.isArray(options.extensions))) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER extensions must be a string map');
  }
  for (const [name, value] of Object.entries(options.extensions ?? {})) {
    if (!/^[A-Za-z]+$/u.test(name) || name === 'auth' || typeof value !== 'string' ||
      !/^[\x21-\x7e\t\r\n]+$/u.test(value)) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER extensions contain an invalid name or value');
    }
  }
}

function isOAuthSaslName(value: string): boolean {
  return [...value].every((character) => {
    const code = character.charCodeAt(0);
    return code >= 1 && code <= 0x7f;
  });
}

function encodeOAuthBearerClientResponse(
  options: Extract<KafkaSASLOptions, { mechanism: 'oauthbearer' }>,
): Uint8Array {
  const authorizationId = options.authorizationId
    ? `a=${options.authorizationId.replace(/=/gu, '=3D').replace(/,/gu, '=2C')}`
    : '';
  const extensions = Object.entries(options.extensions ?? {})
    .map(([name, value]) => `${name}=${value}`)
    .join('\u0001');
  return textEncoder.encode(
    `n,${authorizationId},\u0001auth=Bearer ${options.token}` +
      `${extensions.length === 0 ? '' : `\u0001${extensions}`}\u0001\u0001`,
  );
}

function scramMechanism(mechanism: 'scram-sha-256' | 'scram-sha-512'): ScramMechanism {
  return mechanism === 'scram-sha-256'
    ? { name: 'SCRAM-SHA-256', digest: 'sha256', keyLength: 32 }
    : { name: 'SCRAM-SHA-512', digest: 'sha512', keyLength: 64 };
}

function createScramClientFirst(username: string, tokenAuth: boolean): ScramExchange {
  const clientNonce = randomBytes(24).toString('base64');
  const saslName = username.replace(/=/gu, '=3D').replace(/,/gu, '=2C');
  const clientFirstBare = `n=${saslName},r=${clientNonce}${tokenAuth ? ',tokenauth=true' : ''}`;
  return { clientFirstBare, clientNonce };
}

async function createScramProof(
  password: string,
  salt: Uint8Array,
  iterations: number,
  mechanism: ScramMechanism,
  authMessage: string,
): Promise<{ clientProof: Buffer; expectedServerSignature: Buffer }> {
  const saltedPassword = await deriveScramSaltedPassword(
    Buffer.from(password, 'utf8'),
    salt,
    iterations,
    mechanism,
  );
  const clientKey = hmac(mechanism.digest, saltedPassword, 'Client Key');
  const storedKey = createHash(mechanism.digest).update(clientKey).digest();
  const clientSignature = hmac(mechanism.digest, storedKey, authMessage);
  const clientProof = Buffer.alloc(clientKey.byteLength);
  for (let index = 0; index < clientKey.byteLength; index += 1) {
    clientProof[index] = (clientKey[index] ?? 0) ^ (clientSignature[index] ?? 0);
  }
  const serverKey = hmac(mechanism.digest, saltedPassword, 'Server Key');
  const expectedServerSignature = hmac(mechanism.digest, serverKey, authMessage);
  saltedPassword.fill(0);
  clientKey.fill(0);
  storedKey.fill(0);
  clientSignature.fill(0);
  serverKey.fill(0);
  return { clientProof, expectedServerSignature };
}

function deriveScramSaltedPassword(
  password: Buffer,
  salt: Uint8Array,
  iterations: number,
  mechanism: ScramMechanism,
): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    pbkdf2(password, salt, iterations, mechanism.keyLength, mechanism.digest, (error, derivedKey) => {
      password.fill(0);
      if (error) {
        reject(error);
        return;
      }
      resolve(derivedKey);
    });
  });
}

function hmac(digest: string, key: Uint8Array, message: string): Buffer {
  return createHmac(digest, key).update(message, 'utf8').digest();
}

function decodeScramMessage(bytes: Uint8Array, label: string): string {
  try {
    return textDecoder.decode(bytes);
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka SCRAM ${label} message has invalid UTF-8`, { cause });
  }
}

function parseScramAttributes(message: string): Map<string, string> {
  const attributes = new Map<string, string>();
  for (const pair of message.split(',')) {
    const separator = pair.indexOf('=');
    if (separator !== 1) {
      throw new KafkaProtocolError('Kafka SCRAM message has a malformed attribute');
    }
    const name = pair[0];
    if (name === undefined || attributes.has(name)) {
      throw new KafkaProtocolError('Kafka SCRAM message repeats an attribute');
    }
    attributes.set(name, pair.slice(2));
  }
  if (attributes.has('m')) {
    throw new KafkaProtocolError('Kafka SCRAM message includes an unsupported mandatory extension');
  }
  return attributes;
}

function requiredScramAttribute(attributes: ReadonlyMap<string, string>, name: string, label: string): string {
  const value = attributes.get(name);
  if (value === undefined || value.length === 0) {
    throw new KafkaProtocolError(`Kafka SCRAM ${label} message is missing attribute ${name}`);
  }
  return value;
}

function decodeScramSalt(value: string): Buffer {
  if (!/^[A-Za-z0-9+/]*={0,2}$/u.test(value) || value.length % 4 === 1 ||
    value.includes('=') && value.length % 4 !== 0) {
    throw new KafkaProtocolError('Kafka SCRAM message has invalid Base64 data');
  }
  const decoded = Buffer.from(value, 'base64');
  const normalized = value.padEnd(Math.ceil(value.length / 4) * 4, '=');
  if (decoded.byteLength === 0 || decoded.toString('base64') !== normalized) {
    throw new KafkaProtocolError('Kafka SCRAM message has invalid Base64 data');
  }
  return decoded;
}
