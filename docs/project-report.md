# Project 064 — Event Streaming Pipeline

## Implemented scope

Implemented a bounded Kafka-compatible laboratory using the genuine Redpanda broker and maintained confluent-kafka Python client. Schema-versioned synthetic events carry stable event/order IDs, UTC timestamps and exact integer-cent values. A deterministic order-key hash selects one of two partitions. The consumer transactionally persists business events, delivery receipts, hash-only invalid-event quarantine and local positions in owned SQLite storage.

## Consistency and recovery

Producer idempotence and acknowledgements improve publication behavior within a producer session; they do not establish global exactly-once delivery. The consumer disables automatic offset commits and storage. It commits an explicit next offset synchronously only after the SQLite transaction succeeds. A crash between these operations causes replay, and persisted receipts/event fingerprints prevent duplicate business effects. Conflicting event IDs or mismatched persisted delivery bytes fail without checkpoint advancement. Partition-local ordering is verified; cross-partition total ordering is not promised.

## Evidence and operational scope

Local tests and the storage-only demo verify schema handling, transactions, deduplication, rollback, persistence, bounded invalid handling and client-call boundaries. Mocked client tests are not broker evidence. The separate Linux CI harness starts the actual isolated broker through the owned stack helper, publishes to two partitions, injects failure after durable processing but before offset commit, restarts the same group, verifies ordered replay/deduplication and checks a conflict leaves offsets unchanged. It produces assertion-backed runtime JSON and transcript artifacts. Publication records supply the actual matching CI result; pending runtime execution must not be represented as complete.

The broker is pinned and resource-limited, publishes only a loopback port and uses project-owned labeled resources. The development broker mode bypasses fsync and is not a production durability configuration. The always-run cleanup verifies and removes only the current project's container, network and volume; shared image cache is retained. Image scan findings are recorded separately and must not be described as clean unless the actual scan supports that claim.

## Draft résumé evidence

Built a Kafka-compatible streaming laboratory with stable partition keys, transactional SQLite receipts, event deduplication, explicit post-processing offset commits and a real-broker restart/replay verification harness.

## Learning status

Documentation review, personal walkthrough and independent practice remain pending. A bounded dead-letter topic with explicit synthetic replay and idempotency verification remains reserved and unimplemented. Local hash-only quarantine is not a dead-letter topic.
