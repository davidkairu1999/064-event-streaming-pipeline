# Project 064 — Event Streaming Pipeline

A small Kafka-compatible streaming laboratory with a real Redpanda broker, a
Python producer/consumer, and a transactional SQLite sink. Events have stable
identities and partition keys; durable sink receipts make consumer replay safe.
This project is intended for synthetic data and one local broker.

The authoring Mac has no Docker runtime. Local demonstrations exercise the actual
installed package and SQLite storage only. The GitHub Actions workflow separately
starts the real broker on an isolated Linux runner, checks delivery/restart
behavior, builds and scans a derived broker image, and cleans its owned resources. See
[verification](docs/verification.md) for actual results; the presence of a workflow
or test harness is not evidence that its runtime checks have passed.

## Install

Use Python 3.12. Runtime dependencies and development tools are pinned with hashes.
No cloud account or cloud credentials are needed.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip check
.venv/bin/python -m build --no-isolation
.venv/bin/python -m pip install --no-index --no-deps dist/*.whl
.venv/bin/streamlab --help
```

For runtime-only installation, create the same virtual environment, install
`requirements-runtime.txt` with `--require-hashes`, then install the built wheel
with `--no-index --no-deps`. The source archive includes setup instructions,
fixtures, lifecycle scripts, tests and learning documentation.

## Storage demonstration without Docker

```sh
.venv/bin/python scripts/demo.py
```

The script invokes the installed CLI in separate processes and checks a successful
receipt, replay of the same offset, duplicate event delivery at a new offset,
hash-only invalid-event quarantine, conflicting-ID refusal, persistence, source
hashes/mtimes and temporary-directory cleanup. Its first synthetic event is worth
125 cents. This demonstration does not publish to Kafka or test broker offsets.

## Run the actual broker locally

This requires an available local Docker daemon and Docker Compose v2. Linux CI
runs the same stack. The fixed Kafka endpoint is `127.0.0.1:19064`; startup refuses
an occupied port or existing target resources. Each run needs a unique lowercase
`p100-064-` instance name. The helper inspects `P100_DOCKER_CONTEXT` (default:
`default`), accepts only a local Unix socket, and rejects ambient Docker endpoint
or configuration overrides. Public image pulls use a project-owned empty Docker
configuration, without the operator's credential helpers. Startup builds an
instance-specific broker image from the digest-pinned Redpanda base, applying eleven
exact Debian package upgrades from signed official `trixie` main and
`trixie-security` repository metadata. The simulated install plan permits only
those eleven package changes and no removals; installed versions are asserted.
The derived image is tagged `${P100_PROJECT}-broker:1.0.0`; it is not published to
a registry. See the architecture document for package versions and scan scope.

Run this complete subshell to ensure the stack is cleaned after success or error:

```sh
(
  set -eu
  export P100_PROJECT="p100-064-local-$(date -u +%Y%m%d%H%M%S)"
  export P100_DOCKER_CONTEXT=default
  trap '.venv/bin/python scripts/stack.py down' EXIT
  .venv/bin/python scripts/stack.py up
  mkdir -p .scratch
  mkdir ".scratch/$P100_PROJECT"
  sink=".scratch/$P100_PROJECT/sink.sqlite"
  topic="$P100_PROJECT-orders"
  group="$P100_PROJECT-consumer"
  .venv/bin/streamlab init --db "$sink"
  .venv/bin/streamlab topic --topic "$topic"
  .venv/bin/streamlab produce --topic "$topic" --input fixtures/events.json
  .venv/bin/streamlab consume --db "$sink" --topic "$topic" --group "$group" --max-records 3 --timeout 40
  .venv/bin/streamlab status --db "$sink"
  .venv/bin/streamlab produce --topic "$topic" --input fixtures/events.json
  .venv/bin/streamlab consume --db "$sink" --topic "$topic" --group "$group" --max-records 3 --timeout 40
  .venv/bin/streamlab status --db "$sink"
)
```

The three fixture events total 750 cents. Re-publication uses the same event IDs:
the second delivery adds receipts but must leave three unique events and 750 cents.
The explicit local sink directory remains available for inspection. The exit trap
removes only this instance's broker container, network, volume and verified derived
image tag; it retains the shared base-image and build caches. A new broker instance needs its own new sink, topic and group.

For the complete crash-window/restart demonstration, use a **fresh** instance and
run `scripts/verify_runtime.py` after `scripts/stack.py up`. The harness requires
empty partitions, creates its own temporary sink, and exercises a failure after
SQLite commit but before Kafka offset commit. The CI workflow wraps it in an
external 240-second subprocess deadline and always runs `scripts/stack.py down`.

## Command contract

| Command | Purpose |
| --- | --- |
| `init --db PATH` | Exclusively create a versioned owned SQLite sink; existing files are refused. |
| `topic --topic NAME` | Create or validate two partitions, replication factor one and a 65,536-byte topic message limit. |
| `produce --topic NAME --input FILE` | Validate a bounded JSON array completely, then publish events using stable order keys. |
| `consume --db PATH --topic NAME --group NAME --max-records N` | Persist deliveries, then commit each processed partition offset synchronously. |
| `status --db PATH` | Read unique-event, receipt and rejection counts, partition positions and exact integer-cent revenue. |
| `process --db PATH --topic NAME --partition P --offset N --event FILE --key ORDER_ID` | Exercise sink behavior directly without a broker; this is explicitly a storage operation. |

Consumer options include `--timeout` (1–60 seconds), `--max-invalid` (1–100), and
the controlled demonstration switch `--fail-before-commit`. Exit 0 indicates the
requested operation succeeded, exit 1 indicates the configured invalid-delivery
limit was reached, and exit 2 indicates validation/runtime failure. Errors contain
fixed reason codes, not raw invalid event contents. A producer failure can mean
partial delivery; stable event IDs make deliberate retries safe at the sink.

The consumer timeout is checked between blocking operations, not enforced as a
hard wall-clock deadline. SQLite may wait up to five seconds for locks; synchronous
Kafka commits and consumer close can outlast the remaining poll budget. Network
requests use a three-second socket setting, while coordinator waits can use the
six-second group session timeout. There are at most three application commit
attempts. Use the external runtime wrapper when a hard process deadline is needed.

## Event schema and guarantees

Each event contains exactly these fields:

```json
{
  "version": 1,
  "event_id": "event-0",
  "order_id": "order-0",
  "quantity": 1,
  "unit_cents": 125,
  "occurred_at": "2026-01-01T00:00:00Z"
}
```

IDs contain 1–64 ASCII letters, digits, underscores or hyphens. Quantity is an
integer from 1 through 10,000; unit price is integer cents from 0 through
100,000,000. Booleans are not integers. Timestamps include seconds and an explicit
UTC offset and are normalized to UTC. Missing, null, extra or incorrectly typed
fields fail validation; zero cents is valid. Duplicate JSON keys and nonfinite
tokens are invalid. No external datasets or private records are used.

Application events are limited to 4,096 bytes; bounded malformed deliveries up to
65,536 bytes can be quarantined. Kafka's topic limit is also configured to 65,536
bytes; Kafka applies it to record batches, including protocol overhead. The client
fetch limits alone are not a hard message-size boundary. Keys are capped at 256
bytes. Inputs contain at most 1,000 events/1 MiB. The sink caps unique events at
10,000, receipts at 20,000, and rejections at 1,000. Consumer prefetch is explicitly
limited to 8 MiB (plus library/batch overhead); these settings do not constitute a
hard process-memory sandbox.

The partition is the first eight bytes of SHA-256(order ID), interpreted as an
unsigned big-endian integer, modulo two. Events for the same order therefore use
one stable partition. Processing preserves order within each partition; there is
no global order across partitions. A single SQLite transaction stores the event
effect, delivery receipt, optional rejection and next local offset. Only after
that commit succeeds is the broker offset advanced.

Delivery is **at least once**, with repeat-safe sink effects. Identical canonical
event IDs do not add revenue twice; conflicting valid payloads with the same ID
stop processing without advancing either checkpoint. Invalid bounded records are
explicitly rejected, stored as reason/hash metadata, and then acknowledged. The
same delivery offset with different bytes is an error. Retention gaps, out-of-order
offsets, unsupported schemas and resource-cap exhaustion fail closed.

## Verify and inspect evidence

```sh
.venv/bin/ruff check streamlab tests scripts
.venv/bin/ruff format --check streamlab tests scripts
.venv/bin/pytest --cov=streamlab --cov-branch --cov-report=term-missing --cov-report=json:evidence/coverage.json
.venv/bin/python -m pip check
.venv/bin/python -m pip_audit -r requirements-dev.txt --require-hashes --disable-pip
.venv/bin/python -m build --no-isolation
.venv/bin/python scripts/verify_wheel.py
```

Create `evidence/` before the coverage command if it does not exist. Installed-wheel
verification creates a clean environment, confirms imports come from that
environment, runs the storage demonstration and removes its temporary files.
Mocked transport/lifecycle tests remain separate from actual broker integration.

On Linux amd64, `scripts/scan.py` scans the actual derived broker image ID using
checksum-verified Trivy 0.77.0. It writes the complete inventory to
`evidence/image-scan.json`, counts and inventory hash to
`evidence/image-scan-summary.json`, and scanner state to `evidence/scan-status.json`.
Unavailable scans exit 2; fixable HIGH/CRITICAL findings exit 3. Unfixed findings
remain visible for review and are never relabeled as a clean image. Native C++
dependency detection is limited by scanner inventory coverage.

CI artifacts also contain `startup.json`, `runtime.json`, `runtime-demo.txt`,
`cleanup.json`, test/coverage/audit results and package archives. Cleanup verifies
zero remaining resources carrying this instance's ownership labels; no global
pruning or shared-base-image deletion occurs. The per-instance derived image tag
is removed only after its image identity and ownership have been verified. See [architecture](docs/architecture.md),
[verification](docs/verification.md), [captured demonstration](docs/demo.txt),
[project report](docs/project-report.md), and [learning guide](docs/learning-guide.md).

## Verified Linux runtime and image scan

[Linux run 47264373752](https://github.com/davidkairu1999/064-event-streaming-pipeline/actions/runs/47264373752)
successfully verified source commit `3e6e84bcf7016d0ffe41868152e43fbbb565888c`
with the final eleven-package derived image. The actual broker run persisted six
unique events, eight receipts and one rejection totaling 1200 cents. It verified
payload order in both partitions, failure after the durable write but before
commit, same-group restart/replay, duplicate prevention and unchanged broker
checkpoints after a conflicting event. Both committed next offsets reached 4.

The scanner examined the same image ID that ran. It found **364**
vulnerability/package occurrences: **57 HIGH, 117 MEDIUM, 178 LOW and 12 UNKNOWN**,
across **168** advisory IDs. No listed fixed versions remained, so the configured
fixable HIGH/CRITICAL gate passed. The image still has known findings; it is not
clean. Review [remaining security findings](docs/security-review.md) and the
[compact runtime, scan and cleanup proof](docs/runtime-evidence.json).

Cleanup verified empty lists for this instance's container, network, volume and
derived image tag. Shared base-image/build/advisory caches and evidence were
retained. The [combined demonstration](docs/demo.txt) clearly separates the local
Darwin storage-only transcript from actual Linux broker output and cites its
immutable source SHA and workflow.

Earlier runs are historical evidence only: the original base image's scan failed
with 71 fixable HIGH occurrences; the first six-upgrade image passed the configured
gate while retaining 395 findings. Those inventories do not describe the final
eleven-upgrade image. The final source publication may add documentation while
retaining this explicitly identified runtime proof; matching release CI is
recorded by the publication checkpoint.

## Deliberate limits and pending learning

Redpanda is a single development broker with replication factor one.
`--mode=dev-container` enables fsync bypass and write caching. This laboratory does
not promise broker survival after power loss, high availability, distributed
exactly-once transactions or production durability. The SQLite sink transaction
is separate from Kafka offset storage, and the documented crash gap is deliberate.
Fresh owned topics start at offset zero; compacted topics, transactional control
record gaps, sink deletion, broker replacement and retained-offset migration are
outside the supported recovery contract.

The reserved learner challenge is **a bounded dead-letter topic with explicit
synthetic replay and idempotency verification**. It is unimplemented. Existing
hash-only SQLite quarantine is not that challenge. Personal documentation review,
code walkthrough and independent practice remain pending.
