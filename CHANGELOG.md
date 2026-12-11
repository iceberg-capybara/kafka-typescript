# Changelog

Release notes follow package versions and highlight user-facing capabilities.

## Unreleased

- Adds a typed Kafka Connect REST client for worker and connector management.
- Verifies Apache Kafka Connect source and sink workers against the broker.
- Improves Kafka 4.4 protocol and broker compatibility across transactions,
  consumer groups, share groups, security, offsets, and storage.
- Includes producer transactions, classic and modern consumer groups, share and
  Streams groups, broker administration, TLS, SASL, ACLs, quotas, and telemetry.
- Binds the broker to loopback by default. Remote listeners require SASL or
  verified client-certificate identity; per-IP memory budgets protect broker
  request and response buffers.
- Uses a 1 ms default append sync window and accepts KafkaJS non-idempotent
  batches with unused producer metadata fields.
- Identifies the default client and broker-internal connections as
  `kafka-typescript` in Kafka client metadata.

## Previous kafka-typescript GitHub releases

### 0.2.0

- Add producer-side record batching with configurable batch sizes.
- Expose structured request metrics and broker and client warning callbacks.
- Improve storage recovery, retention cleanup, and follower fetch recovery.
- Add Java wire-reference vectors and decoder fuzz coverage for Kafka APIs.
- Reduce record-batch and protocol-decoder allocations.

### 0.1.1

- Configure the classic consumer group's initial rebalance delay through broker
  options, a command-line flag, or an environment variable.
- Retry temporary bootstrap connection failures during Produce until the
  configured delivery deadline.
- Bound stalled bootstrap connections by the remaining delivery time.

### 0.1.0

- Introduced the TypeScript Kafka client and broker for producing, consuming,
  and operating Kafka clusters.
- Added KRaft metadata management and durable partition logs.
- Added transactions, consumer groups, security, quotas, telemetry, and cluster
  administration.
