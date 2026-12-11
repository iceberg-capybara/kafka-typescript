# Secure a broker

TLS encrypts network traffic. SCRAM, PLAIN, and OAUTHBEARER authenticate
clients, and ACLs control which actions each principal can take. This guide
covers broker client connections and controller peer connections. The
[local quickstart](../README.md#quickstart) configures TLS for its controller.

On this page

- [Encrypt connections with TLS](#encrypt-connections-with-tls)
- [Authenticate broker clients](#authenticate-broker-clients)
- [Authenticate controller peers](#authenticate-controller-peers)
- [TLS client certificates](#tls-client-certificates)
- [SCRAM authentication](#scram-authentication)
- [PLAIN authentication](#plain-authentication)
- [OAUTHBEARER authentication](#oauthbearer-authentication)
- [Authorize requests with ACLs](#authorize-requests-with-acls)
- [Issue delegation tokens](#issue-delegation-tokens)
- [Manage client quotas](#manage-client-quotas)

## Encrypt connections with TLS

Supply the broker certificate and key as PEM files. Set the CA file to the
authority used to verify peers. For a separate controller certificate, pass
the matching controller files. The controller uses the broker's TLS
settings by default.

| File | Broker CLI option | Controller CLI option |
| --- | --- | --- |
| Certificate | `--tls-cert-file` | `--controller-tls-cert-file` |
| Private key | `--tls-key-file` | `--controller-tls-key-file` |
| CA certificate | `--tls-ca-file` | `--controller-tls-ca-file` |

Use `KAFKA_TLS_CERT_FILE`, `KAFKA_TLS_KEY_FILE`, and `KAFKA_TLS_CA_FILE` for
the broker, and the corresponding `KAFKA_CONTROLLER_TLS_*` variables for the
controller. Broker TLS also applies to replica fetches and share-state
coordinator traffic. Controller TLS applies to KRaft peer traffic.

## Authenticate broker clients

The broker listener binds to `127.0.0.1` by default. For remote clients, bind
to a non-loopback address and configure SASL or mutual TLS with a
`tlsClientPrincipalMapper`. The server validates this identity configuration
when it starts. SCRAM-SHA-256 and SCRAM-SHA-512 use credentials stored in KRaft
metadata; PLAIN and OAUTHBEARER use their configured authenticators over TLS.

## Authenticate controller peers

The controller listener binds to `127.0.0.1` by default and requires mutual TLS
on every bind address. Configure a controller TLS certificate, private key,
and trusted CA. Each peer certificate common name maps to a `User:<CN>`
principal for ACL checks. A TypeScript server can set
`controllerTlsClientPrincipalMapper` to provide a custom mapping. For an
embedded server, set `controllerTls.requestCert: true` and provide the
controller CA; the CLI enables client certificate verification when its
controller CA file is supplied.

Internal broker-to-controller connections present the configured controller
certificate, and the verified certificate supplies their controller principal.
Use certificates issued by a shared cluster CA for multi-node deployments. The
[local quickstart](../README.md#quickstart) includes a localhost certificate
setup for a single-node broker.

Grant the controller principals the cluster actions used by KRaft forwarding,
or include them in the configured super users.

For example, connect with a private CA and a hostname that matches the
broker certificate.

```js
import { readFile } from 'node:fs/promises';
import { KafkaClient } from 'kafka-typescript/client';

const kafka = new KafkaClient({
  brokers: ['broker.example.com:9092'],
  tls: { ca: await readFile('./ca.pem') },
});

await kafka.connect();
kafka.disconnect();
```

## TLS client certificates

For mutual TLS authentication, configure a trusted client CA, enable
`requestCert`, and provide a `tlsClientPrincipalMapper`. The mapper receives
the verified peer certificate and client host, then returns the Kafka
principal used by ACL checks.

```js
import { KafkaBrokerServer } from 'kafka-typescript';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  tls: {
    key: brokerPrivateKey,
    cert: brokerCertificate,
    ca: trustedClientCa,
    requestCert: true,
  },
  tlsClientPrincipalMapper: ({ subject }) => `User:${subject.CN}`,
});

await server.start();
```

Use this principal mapping on a TLS listener with SASL mechanisms disabled.

## SCRAM authentication

The broker implements SCRAM-SHA-256 and SCRAM-SHA-512. Configure
`--sasl-mechanisms` or `KAFKA_SASL_MECHANISMS` to enable the broker listener.
SCRAM credentials are stored in the KRaft metadata log as Kafka
`UserScramCredentialRecord` entries, so configured credentials are available
throughout the cluster.

With the local broker running in its default configuration, set
`KAFKA_APPLICATION_PASSWORD` and run this script from the checkout to store
a user's SCRAM keys in the KRaft metadata log.

```js
import { KafkaClient } from 'kafka-typescript/client';

const password = process.env.KAFKA_APPLICATION_PASSWORD;
if (!password) throw new Error('Set KAFKA_APPLICATION_PASSWORD');

const admin = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
try {
  const result = await admin.alterUserScramCredentials({
    upsertions: [{
      name: 'application',
      mechanism: 'SCRAM-SHA-512',
      password,
    }],
  });
  for (const user of result.results) {
    if (user.errorCode !== 0) {
      throw new Error(`SCRAM credential update failed (${user.errorCode})`);
    }
  }
} finally {
  admin.disconnect();
}
```

To connect `KafkaClient` to an existing SCRAM-SHA-512 listener, pass
`sasl: { mechanism: 'scram-sha-512', username: 'application', password }`.
Add `tls` when connecting to an encrypted listener.

The inter-broker SCRAM options configure authentication for replica and
share-state connections. Add TLS settings to encrypt those connections.

## PLAIN authentication

PLAIN is available through the embedded `KafkaBrokerServer` API. Configure
broker TLS, enable `PLAIN`, and provide an async authenticator that checks the
credentials and returns the Kafka principal for an accepted user. Returning
`null` or `undefined` rejects the credentials. The callback receives the
authorization ID and client host along with the username and password.

```js
import { KafkaBrokerServer } from 'kafka-typescript';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  tls: { key: brokerPrivateKey, cert: brokerCertificate },
  saslMechanisms: ['PLAIN'],
  plainSaslAuthenticator: async ({ username, password }) => {
    const principal = await authenticateApplicationUser(username, password);
    return principal ?? null;
  },
});

await server.start();
```

Clients connect with `sasl: { mechanism: 'plain', username, password }` and
the matching TLS CA settings. The same `PLAIN` callback and TLS configuration
also support PLAIN credentials in `interBrokerSasl` for multi-broker clusters.

## OAUTHBEARER authentication

OAUTHBEARER uses an async `oauthBearerAuthenticator` callback to validate the
client's bearer token and return its Kafka principal. The callback receives
the token, authorization ID, SASL extensions, and client host. Validate the
token's signature, issuer, audience, expiration, and required scopes with
your identity provider or token service. Configure broker TLS to protect
tokens while they travel to the broker.

```js
import { KafkaBrokerServer } from 'kafka-typescript';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  tls: { key: brokerPrivateKey, cert: brokerCertificate },
  saslMechanisms: ['OAUTHBEARER'],
  oauthBearerAuthenticator: async ({ token }) => {
    const identity = await validateAccessToken(token);
    return identity ? `User:${identity.subject}` : null;
  },
});

await server.start();
```

```js
import { readFile } from 'node:fs/promises';
import { KafkaClient } from 'kafka-typescript/client';

const kafka = new KafkaClient({
  brokers: ['broker.example.com:9092'],
  tls: { ca: await readFile('./ca.pem') },
  sasl: { mechanism: 'oauthbearer', tokenProvider: getAccessToken },
});
```

The same mechanism works for inter-broker connections when each broker has a
valid token and the `oauthBearerAuthenticator` callback is configured on every
broker. Set `interBrokerPrincipal` to the Kafka principal representing the
local broker for ACL checks.

The client uses the broker's advertised session lifetime to re-authenticate
before sending its next request on an expiring connection. `tokenProvider` is
called for each OAUTHBEARER authentication. The broker option
`connectionsMaxReauthMs` (CLI: `--connections-max-reauth-ms`, environment:
`KAFKA_CONNECTIONS_MAX_REAUTH_MS`) caps SASL session lifetime; its default of
`0` leaves re-authentication disabled. An OAuth authenticator may return a
shorter lifetime with `{ principal, sessionLifetimeMs }` when credentials have
their own expiry.

SASL listeners limit unauthenticated request frames to 1 MiB by default. Set
`maxUnauthenticatedRequestBytes` or `--max-unauthenticated-request-bytes` to
choose another limit; `KAFKA_MAX_UNAUTHENTICATED_REQUEST_BYTES` sets it from
the environment. Set this value at or below `maxRequestBytes`.

| CLI option | Environment variable |
| --- | --- |
| `--inter-broker-sasl-mechanism` | `KAFKA_INTER_BROKER_SASL_MECHANISM` |
| `--inter-broker-sasl-username` | `KAFKA_INTER_BROKER_SASL_USERNAME` |
| `--inter-broker-sasl-password` | `KAFKA_INTER_BROKER_SASL_PASSWORD` |

## Authorize requests with ACLs

Configure ACL checks with `--acl-authorizer` and administrative principals
with `--super-users`. The matching environment variables are
`KAFKA_ACL_AUTHORIZER=true` and `KAFKA_SUPER_USERS`. The principal that
registers the broker and sends controller heartbeats needs the cluster
`CLUSTER_ACTION` permission.

SCRAM authenticates clients as `User:<username>`. PLAIN uses the principal
returned by its authenticator. A connection without SASL uses
`User:ANONYMOUS`. Super users can administer the cluster and bypass ACL checks.
Set multiple super users with a value such as `'User:admin;User:broker'`.

An ACL must grant access under the default policy. To allow access to a
resource with no ACL entries, enable `--allow-everyone-if-no-acl-found` or
`KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true`. ACLs are stored in the KRaft
metadata log. [Grant write access to a topic](protocol.md#acl-administration)

## Issue delegation tokens

Delegation tokens depend on an active SCRAM listener. Set the same
`KAFKA_DELEGATION_TOKEN_SECRET_KEY` on each broker that signs tokens. The
corresponding CLI flag is `--delegation-token-secret-key`.

| Setting | Default | Environment variable |
| --- | --- | --- |
| Maximum token lifetime | 7 days | `KAFKA_DELEGATION_TOKEN_MAX_LIFETIME_MS` |
| Renewal lifetime | 24 hours | `KAFKA_DELEGATION_TOKEN_EXPIRY_TIME_MS` |
| Expiry check interval | 1 hour | `KAFKA_DELEGATION_TOKEN_EXPIRY_CHECK_INTERVAL_MS` |

The client example assumes a running broker that accepts delegation tokens.
Issue tokens from an authenticated SCRAM connection. With ACL authorization
enabled, a principal creating a token for itself needs cluster `CreateTokens`
permission. Creating a token for another user requires `CreateTokens` on that
user resource, so delegation can be granted to selected token owners.
Listing tokens as an administrator requires `DescribeTokens` permission.

```js
import { KafkaClient } from 'kafka-typescript/client';

const brokers = ['127.0.0.1:9092'];
const password = process.env.KAFKA_ADMIN_PASSWORD;
if (!password) throw new Error('Set KAFKA_ADMIN_PASSWORD');

const admin = new KafkaClient({
  brokers,
  sasl: { mechanism: 'scram-sha-512', username: 'admin', password },
});
const token = await admin
  .createDelegationToken({ renewers: [], maxLifetimeMs: -1n })
  .finally(() => admin.disconnect());

const application = new KafkaClient({
  brokers,
  sasl: {
    mechanism: 'scram-sha-512',
    username: token.tokenId,
    password: Buffer.from(token.hmac).toString('base64'),
    tokenAuth: true,
  },
});

try {
  await application.connect();
  // Use the token-authenticated client here.
} finally {
  application.disconnect();
}
```

Use `renewDelegationToken()`, `expireDelegationToken()`, and
`describeDelegationTokens()` to manage issued tokens. Token state survives
broker restarts. [Delegation token protocol](protocol.md#delegation-tokens)

## Manage client quotas

Use `describeClientQuotas()` and `alterClientQuotas()` to set user, client
ID, and IP quotas. The broker stores changes in KRaft metadata and enforces
byte rates, request processing time, controller mutation rates, and
connection creation rates.
[Quota keys and request examples](protocol.md#client-quota-administration)
