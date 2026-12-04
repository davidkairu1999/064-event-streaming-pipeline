# Verification

## Evidence scopes

The authoring Mac has no Docker runtime. Local tests use real SQLite and CLI
subprocesses, while transport/lifecycle boundary tests explicitly mock Kafka and
Docker clients. The native client construction test creates and closes an actual
confluent-kafka Consumer with compatible message/fetch/receive limits but does not
subscribe or poll. None of these local checks establish broker delivery.

Actual broker evidence was captured on Linux in [run 47264373752](https://github.com/davidkairu1999/064-event-streaming-pipeline/actions/runs/47264373752)
for immutable source `3e6e84bcf7016d0ffe41868152e43fbbb565888c`.
The run built the final derived broker with eleven exact Debian package updates
and passed startup isolation checks, actual streaming/restart verification,
configured image scan gate and owned-resource cleanup. The released documentation
can refer to this proof without changing which source/image was actually tested.

## Actual Linux quality and packaging

Python 3.12.16 ran **154 tests**, with zero failures, errors or skips, in 1.820
seconds. Statement coverage was **379/384 (98.70%)**; branch coverage was
**149/154 (96.75%)**; combined coverage was **98.14%**. Ruff lint/format and dependency
consistency passed. The locked Python dependency audit covered 40 distributions
and reported zero known findings at audit time. This does not assess all native
library or broker-image vulnerabilities.

Both source and wheel distributions built. The source archive contents were
checked, and a clean environment imported the installed package, ran its actual
storage demonstration and was removed afterward. These observations come from
the run's tests, coverage, audit, build and installed-wheel artifacts, whose
hashes are recorded in [runtime-evidence.json](runtime-evidence.json).

## Actual broker and recovery results

The actual Redpanda broker published six valid events across two partitions, then
one duplicate and one malformed delivery. A forced failure occurred after the
first SQLite commit and before broker offset commit. The group had no committed
offsets at that point. After close/restart, exactly one stored receipt replayed;
expected payload sequences and offsets 0,1,2,3 were observed within both partitions.

The sink contained six unique events, eight receipts, one hash-only rejection and
1200 cents. Both committed next offsets reached 4. A subsequent conflicting event
ID failed without advancing either broker checkpoint or changing persisted sink
state. Runtime assertions and sink cleanup passed. The harness took 2.325 seconds;
this is one verification duration, not a performance benchmark.

The combined [demo.txt](demo.txt) preserves the original Darwin storage-only
transcript and the actual Linux `runtime-demo.txt` separately, with the immutable
source SHA and workflow URL. The local transcript is also retained verbatim in
[local-storage-demo.txt](local-storage-demo.txt).

## Actual image scan and cleanup

Trivy 0.77.0 scanned the actual runtime image ID:

```text
sha256:f177e6e64b2d9ee8499d7744b30128853c712481b91e17e555d6ff6b8956904c
```

The inventory detected 116 package occurrences and 364 vulnerability/package
occurrences: **57 HIGH, 117 MEDIUM, 178 LOW, 12 UNKNOWN**, across **168** advisory
IDs. No listed fixed versions remained at any severity, and the configured
fixable HIGH/CRITICAL gate passed. This is **not a clean image**. Review the
[residual security assessment](security-review.md); scanner inventory does not
establish complete native C++ dependency coverage. Earlier base/derived-image
scan attempts have different inventories and are not final results.

Cleanup reported PASS with empty remaining-container, network, volume and derived
image-tag lists. The uniquely owned runtime sink and installed-wheel temporary
environment were also removed. Shared base-image/build caches, scanner advisory
cache and evidence were intentionally retained. Actual startup, runtime, scan and
cleanup outputs and source artifact hashes are in `runtime-evidence.json`.

## Reproduce and assess

Use README's exact quality and runtime commands with a fresh `P100_PROJECT`.
Consumer timeouts are cooperative poll budgets; runtime verification additionally
has a 230-second alarm and external 240-second subprocess deadline. The separate
always-run cleanup step inspects ownership before deleting resources.

No private records, cloud account or public endpoint is used. The small synthetic
single-broker experiment does not establish production durability, distributed
exactly-once delivery, availability, throughput or scalability. Personal learning
and the dead-letter-topic challenge remain pending.

## Recorded authoring verification — 2026-12-03 (America/New_York)

The full quality runner passed: Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel demonstration.

- Tests: 154 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 379/384 (98.70%).
- Branches: 149/154 (96.75%).
- Combined coverage: 98.14%.
- Dependency audit: 40 distributions, 0 known findings at audit time.
- Installed wheel: verified package import from isolated environment; real synthetic demo passed; temporary wheel environment removed.

Machine-readable measurements: [quality.json](quality.json). Actual captured demonstration: [demo.txt](demo.txt). This authoring evidence is distinct from Linux GitHub Actions; the batch release checkpoint records the matching published SHA and successful CI run. Dependency audit coverage does not constitute a complete native-library or container image security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
