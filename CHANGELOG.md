# Changelog

Release notes follow package versions and highlight user-facing capabilities.

## 0.1.1

- Configure the classic consumer group's initial rebalance delay through broker
  options, a command-line flag, or an environment variable.
- Retry temporary bootstrap connection failures during Produce until the
  configured delivery deadline.
- Bound stalled bootstrap connections by the remaining delivery time.

## 0.1.0

- Introduced the TypeScript Kafka client and broker for producing, consuming,
  and operating Kafka clusters.
- Added KRaft metadata management and durable partition logs.
- Added transactions, consumer groups, security, quotas, telemetry, and cluster
  administration.
