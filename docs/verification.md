# Verification

## Evidence scopes

The local Python suite exercises real SQLite persistence, transactions, canonical event validation, replay, deduplication, hash-only rejection storage and CLI subprocesses. Its transport boundary tests use explicitly mocked Kafka clients to verify configuration, retry bounds, durable-write-before-commit ordering, synchronous offset + 1 commits, injected failure and client closure. Those mocked checks do **not** establish that a broker started or delivered a message. Stack unit checks likewise do not replace actual Docker runtime checks.

The authoring computer has no usable local Docker runtime. `scripts/demo.py` is intentionally a storage-only demonstration and labels that limitation. Genuine Kafka-compatible runtime evidence comes from the isolated Linux workflow running the pinned owned Compose broker and `scripts/verify_runtime.py`. At this authoring checkpoint, that Linux runtime verification is pending; the publication process must record its actual result before a full release PASS is claimed.

## Actual authoring test run

A local Python 3.12.2 run completed **131 tests passed** in **1.82 seconds**. Coverage for `streamlab` measured **376/381 statements (98.69%)** and **149/154 branches (96.75%)**, or **98.13% combined**. Ruff lint and formatting passed for the test files. These are observed authoring results, not a prediction of final Linux CI results; final release quality/audit/packaging measurements are recorded separately by the release process.

The suite covers strict schemas, malformed JSON/nonfinite values, invalid UTC dates/offsets, exact integer cents, stable partitioning, contiguous partition histories, same-offset replay, conflicting receipt/event IDs, persisted restart, transaction rollback, invalid-record and delivery-envelope caps, metadata ownership, source/database alias protection, source preservation, configuration bounds and CLI error codes. Mocked transport tests cover bounded producer failures, consumer polling errors, commit retries, deadline behavior, durable-before-commit failure and rejected-topic settings.

## Actual broker integration contract

The Linux harness must assert actual publication and consumption across exactly two partitions, stable partition-local offsets, one failure after SQLite durability but before broker commit, same-group close/restart replay, duplicate prevention, bounded invalid-event quarantine and unchanged checkpoints after a conflicting event ID. It records results in `evidence/runtime.json` and the actual transcript in `evidence/runtime-demo.txt`. The expected synthetic result is six unique business events, eight durable receipts, one rejection and 1200 cents; these values are assertions to verify, not substitutes for a successful run.

The runtime harness has a 230-second overall alarm and bounded client operations. It removes only its uniquely created temporary sink. Broker/container/network/volume cleanup is a separate always-run owned-stack step, recorded by the stack helper. Successful processing does not by itself prove infrastructure cleanup; inspect that evidence too.

## Reproduce and assess

Use the exact installation, pytest, Ruff, dependency-audit, build and clean-wheel commands in README. Use a unique `P100_PROJECT` when running the owned stack. The release workflow records source/wheel builds, installed-package execution, dependency consistency, Python vulnerability audit and applicable broker-image scans. Review scan results and unresolved findings directly; a successful test run or dependency audit is not a clean-image claim.

No cloud account, private records or public service is needed. Runtime observations establish this small single-broker laboratory only. There is no distributed exactly-once, production durability, throughput or scalability certification. Personal learning remains pending, and the dead-letter-topic challenge remains unimplemented.

## Recorded authoring verification — 2026-12-03 (America/New_York)

The full quality runner passed: Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel demonstration.

- Tests: 131 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 376/381 (98.69%).
- Branches: 149/154 (96.75%).
- Combined coverage: 98.13%.
- Dependency audit: 40 distributions, 0 known findings at audit time.
- Installed wheel: verified package import from isolated environment; real synthetic demo passed; temporary wheel environment removed.

Machine-readable measurements: [quality.json](quality.json). Actual captured demonstration: [demo.txt](demo.txt). This authoring evidence is distinct from Linux GitHub Actions; the batch release checkpoint records the matching published SHA and successful CI run. Dependency audit coverage does not constitute a complete native-library or container image security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
