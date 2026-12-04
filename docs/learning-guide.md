# Learning guide — pending personal study

Personal documentation review, source walkthrough and independently implemented change remain **pending**. Passing implementation tests does not establish personal mastery.

Read in this order: `fixtures/events.json`; schema, canonicalization and `partition_for` in `streamlab/core.py`; SQLite initialization and `process`; producer settings and `_consume` in `streamlab/transport.py`; CLI parsing; then `tests/test_storage.py`, `tests/test_transport.py`, and `scripts/verify_runtime.py`. Read `compose.yaml` and `scripts/stack.py` before starting the owned broker stack. Distinguish the local storage demonstration from actual Linux broker evidence.

## Trace the delivery boundary

A valid synthetic event receives a stable order key and deterministic partition. SQLite stores its business effect, immutable delivery receipt and next local partition position in one transaction. Only after that transaction commits does the consumer synchronously commit offset + 1 to the broker. If processing fails, neither sink state nor broker progress should advance. If the consumer fails after sink commit but before broker commit, a later consumer receives the delivery again; the durable receipt prevents a second business effect.

The broker and SQLite do not share a distributed transaction. Delivery is at least once. This bounded sink provides event deduplication and receipt replay under its explicit ownership/history assumptions; that is not a universal exactly-once guarantee. Broker ordering is partition-local, and the application makes no global ordering claim across partitions.

## Prediction and debugging exercises

1. Hash several order IDs with `partition_for`. Predict which events share a partition and explain which order comparisons are meaningful across partitions.
2. Process one event twice at the same offset, then once at a new offset. Predict receipt count, business-event count and revenue for each step.
3. Change a quantity while retaining the event ID. Explain why a conflict stops processing instead of silently rewriting the business effect.
4. Inject a storage failure and compare it with `--fail-before-commit` during broker consumption. Trace which transaction has completed in each case and why the replay paths differ.
5. Deliver malformed JSON. Inspect the hash-only quarantine record and explain why a durable explicit rejection can permit offset advancement without storing raw malformed values.
6. Reach the invalid-event limit, exhaust commit retries, or create a noncontiguous offset. Predict the stop condition and which checkpoints remain durable.
7. Read actual Linux runtime evidence: identify the first uncommitted delivery, same-group replay, partition-local offsets, deduplicated event count and final committed offsets. Verify owned cleanup evidence separately from successful processing.

## Interview questions

- Why must automatic offset commits and automatic offset storage both be disabled here?
- Why is the committed broker offset the next offset rather than the processed offset?
- How do delivery identity and business-event identity differ?
- What happens if a Kafka group resumes from a position that is incompatible with a new empty sink?
- Why does producer idempotence not remove the need for sink-side deduplication?
- How does bounded quarantine differ from silently dropping invalid events?
- Which guarantees are limited by a single-node broker, local SQLite and finite receipt retention?
- What changes would be needed for multiple consumers sharing one sink or distributed transactions?

## Reserved independent learner challenge

**Unimplemented:** Add a bounded dead-letter topic with explicit synthetic replay and idempotency verification. Specify ownership, message-size and retention limits, replay authorization, retry bounds and duplicate/conflict semantics. Keep the current hash-only local rejection behavior and evidence truthful until the new feature is independently implemented and tested.

Do not mark documentation review, personal walkthrough or independent practice complete until each has actually been verified with the learner.
