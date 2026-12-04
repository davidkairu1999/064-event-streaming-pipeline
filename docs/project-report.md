# Project 064 — Event Streaming Pipeline

## Implemented scope

Implemented a bounded Kafka-compatible laboratory using the genuine Redpanda broker and maintained confluent-kafka Python client. Schema-versioned synthetic events carry stable event/order IDs, UTC timestamps and exact integer-cent values. A deterministic order-key hash selects one of two partitions. The consumer transactionally persists business events, delivery receipts, hash-only invalid-event quarantine and local positions in owned SQLite storage.

## Consistency and recovery

Producer idempotence and acknowledgements improve publication behavior within a producer session; they do not establish global exactly-once delivery. The consumer disables automatic offset commits and storage. It commits an explicit next offset synchronously only after the SQLite transaction succeeds. A crash between these operations causes replay, and persisted receipts/event fingerprints prevent duplicate business effects. Conflicting event IDs or mismatched persisted delivery bytes fail without checkpoint advancement. Partition-local ordering is verified; cross-partition total ordering is not promised.

## Evidence and operational scope

Local tests and the storage-only demo verify schema handling, transactions, deduplication, rollback, persistence, bounded invalid handling and client-call boundaries. Mocked client tests are not broker evidence. The separate Linux CI harness starts the actual isolated broker through the owned stack helper, publishes to two partitions, injects failure after durable processing but before offset commit, restarts the same group, verifies ordered replay/deduplication and checks a conflict leaves offsets unchanged. It produces assertion-backed runtime JSON and transcript artifacts. The earlier Linux run 47262083246 passed those runtime checks and owned cleanup using the unmodified pinned base image. Its scan found 486 vulnerability/package occurrences, including 71 fixable HIGH occurrences, so the complete release gate failed. That runtime evidence remains scoped to that base-image run. The first derived-image run 47263478638 then passed runtime, cleanup and the fixable HIGH/CRITICAL scan gate after six exact package upgrades; its scan retained 395 findings (57 HIGH, 144 MEDIUM, 182 LOW, 12 UNKNOWN) across 184 advisory IDs. These are measured findings for that six-package image, not the latest recipe.

The broker is resource-limited, publishes only a loopback port and uses project-owned labeled resources. Its derived image starts from the digest-pinned Redpanda 26.3.1 base and requests eleven exact Debian package updates from signed official trixie main and trixie-security metadata. The six initial Kerberos/zstd fixes are joined by libc-bin and libc6 at 2.41-12+deb13u5, libnghttp2-14 at 1.64.0-1.1+deb13u2, and login.defs/passwd at 1:4.17.4-2+deb13u1. A simulated install-plan allowlist permits only the eleven selected packages, forbids removals and asserts installed versions. Each instance uses its own local image tag; the image is not published to a registry. The development broker mode bypasses fsync and is not a production durability configuration. The always-run cleanup verifies and removes only the current project's container, network, volume and derived image tag; shared base-image/build/advisory caches are retained. The final eleven-package derived-image build, actual runtime, image scan and cleanup are pending at this authoring checkpoint. Scan findings are recorded separately; applying package upgrades does not establish a clean image or a successful release gate.

## Draft résumé evidence

Built a Kafka-compatible streaming laboratory with stable partition keys, transactional SQLite receipts, event deduplication, explicit post-processing offset commits and a real-broker restart/replay verification harness.

## Learning status

Documentation review, personal walkthrough and independent practice remain pending. A bounded dead-letter topic with explicit synthetic replay and idempotency verification remains reserved and unimplemented. Local hash-only quarantine is not a dead-letter topic.
