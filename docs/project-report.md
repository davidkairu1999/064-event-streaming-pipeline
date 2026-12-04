# Project 064 — Event Streaming Pipeline

## Implemented scope

Implemented a bounded Kafka-compatible laboratory using the genuine Redpanda broker and maintained confluent-kafka Python client. Schema-versioned synthetic events carry stable event/order IDs, UTC timestamps and exact integer-cent values. A deterministic order-key hash selects one of two partitions. The consumer transactionally persists business events, delivery receipts, hash-only invalid-event quarantine and local positions in owned SQLite storage.

## Consistency and recovery

Producer idempotence and acknowledgements improve publication behavior within a producer session; they do not establish global exactly-once delivery. The consumer disables automatic offset commits and storage. It commits an explicit next offset synchronously only after the SQLite transaction succeeds. A crash between these operations causes replay, and persisted receipts/event fingerprints prevent duplicate business effects. Conflicting event IDs or mismatched persisted delivery bytes fail without checkpoint advancement. Partition-local ordering is verified; cross-partition total ordering is not promised.

## Verified evidence and operational scope

The final eleven-package derived image passed real Linux broker verification in
[run 47264373752](https://github.com/davidkairu1999/064-event-streaming-pipeline/actions/runs/47264373752)
for source `3e6e84bcf7016d0ffe41868152e43fbbb565888c`.
The harness observed six unique events, eight receipts, one rejection and 1200
cents; both partitions preserved expected event payload order. A forced failure
after SQLite commit left broker offsets uncommitted; same-group restart replayed
one receipt without another business effect. Final committed next offsets were 4
for each partition. A conflicting event ID left the sink and offsets unchanged.
The runtime harness measured 2.325 seconds; this is elapsed verification time, not
a throughput or scalability benchmark.

The same Linux run passed 154 tests, with 379/384 statements covered (98.70%) and
149/154 branches (96.75%), 98.14% combined. Forty locked Python distributions had
zero known audit findings. Source/wheel builds, source-archive content checks,
clean installed-wheel imports/demonstration and temporary-environment cleanup
passed. Mocked transport/lifecycle tests remain distinct from actual broker
runtime evidence.

The derived image uses the digest-pinned Redpanda base and eleven exact Debian
updates from signed official main/security repositories. The scan matched the
runtime image and retained 364 vulnerability/package occurrences: 57 HIGH,
117 MEDIUM, 178 LOW and 12 UNKNOWN, across 168 advisory IDs. None had a listed fixed
version at scan time, so the configured fixable HIGH/CRITICAL gate passed. These
remaining findings are disclosed in [security review](security-review.md); the
image is not clean and native dependency detection is incomplete.

Owned container, network, volume and derived image tag were removed and verified
absent. Shared base-image/build/advisory caches and evidence were retained. The
authoring Mac's demonstration remains storage-only; actual Linux runtime, scan
and cleanup evidence is linked in [runtime-evidence.json](runtime-evidence.json)
and copied with its source SHA into [demo.txt](demo.txt). Earlier scans of the
unmodified and first derived images are historical attempts, not final metrics.
The development broker bypasses fsync and is not a production durability or
availability configuration.

## Draft résumé evidence

Built a Kafka-compatible streaming laboratory with stable partition keys, transactional SQLite receipts, event deduplication, explicit post-processing offset commits and a real-broker restart/replay verification harness.

## Learning status

Documentation review, personal walkthrough and independent practice remain pending. A bounded dead-letter topic with explicit synthetic replay and idempotency verification remains reserved and unimplemented. Local hash-only quarantine is not a dead-letter topic.
