# Kafka native monitoring evidence — 4 December 2026

Existing synthetic single-broker Kafka 3.9.1 lab was executed on 4 Dec: 24 messages, 22 accepted events, one rejected event and replay observed after durable SQLite write before offset commit. Sink reconciled. After workstation restart, the same broker was reopened and queried using Kafka CLI and read-only Kafka UI v0.7.2. Both partitions show committed/current offset 12, end offset 12 and lag 0. Group state EMPTY, zero active members: completed consumer, not evidence of a continuously active stream. Screenshot is direct live UI, not the hosted 100k Spark streaming run or multi-broker HA.

Source commit: 092b4814b83a97ecd29c27324b105a28da526326. AI-assisted synthetic local lab. No real customer data or cloud resources. Broker readiness initially failed during startup; retry after readiness succeeded. The original data and offsets were retained, not recreated.

![Actual read-only Kafka consumer group UI](kafka-group-ui.png)

[Machine-readable lab and UI result](result.json)

## Reproduce

Run labs/telecom/kafka_lab.py in an isolated lab against a local Kafka broker, then inspect consumer group offsets with kafka-consumer-groups.sh --describe or a read-only Kafka UI. Verify current and end offsets match and no active consumer remains after completion.

## SHA-256
- kafka-group-ui.png: c0c02ebdc0b7d43ec65eb71a99dd9eec66737e61c0db2b60abf3b7dca22fb642
- result.json: f5cdd5944c841ca4787a74b78afb85d6c0f79db8d2fae6f7afa10c5dfc97b871
