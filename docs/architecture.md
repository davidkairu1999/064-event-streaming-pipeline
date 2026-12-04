# Architecture and data contracts

The application has three independently inspectable layers: fixed event/schema
logic in `streamlab/core.py`, real Kafka transport in `streamlab/transport.py`, and
an argparse/JSON command interface in `streamlab/__main__.py`. Infrastructure
helpers manage the broker lifecycle separately from business processing.

```mermaid
flowchart LR
    A[Synthetic JSON array] --> B[Validate all events]
    B --> C[Producer: key and explicit partition]
    C --> D[Redpanda: two partitions]
    D --> E[Consumer: one delivered record]
    E --> F[SQLite transaction]
    F --> G[Event effect and receipt]
    F --> H[Hash-only rejection when invalid]
    F --> I[Local next offset]
    G --> J[SQLite commit]
    H --> J
    I --> J
    J --> K[Synchronous Kafka offset+1 commit]
```

The arrows describe code behavior. Actual broker runtime evidence is recorded
separately by Linux CI; local storage demonstrations do not prove those arrows
that cross Kafka.

## Input and output schemas

The producer reads an explicit regular, nonsymlinked JSON file of at most 1 MiB,
containing 1–1,000 complete event objects. It rejects the complete producer input
before sending when any event fails the fixed schema. Source bytes are never
written. Each version-1 event has exactly `event_id`, `order_id`, `quantity`,
`unit_cents`, `occurred_at` and `version`. IDs are bounded ASCII identifiers;
quantities and cents are bounded native integers. Timezone-aware second-resolution
timestamps normalize to UTC. Canonical JSON uses sorted keys and compact
separators; semantically identical UTC timestamps therefore deduplicate.

The transport chooses a stable partition from SHA-256(order ID) modulo two and
uses the order ID's bytes as the Kafka key. The sink validates both the key and
partition. `order_id` is a partitioning key, not a unique business constraint:
distinct event IDs may legitimately refer to the same order. Event IDs are unique
throughout a sink database, including when the database sees multiple topics.

CLI success results are JSON: producer results list delivered partition/offset
pairs, consumer results list statuses and next offsets, and status reports counts,
partition positions and revenue cents. Storage reads sort partition positions;
producer receipts are sorted by partition/offset. Consumer delivery order reflects
actual partition interleaving and is not presented as a deterministic global
ordering. Revenue uses integer multiplication and summation only, with a maximum
of 10,000 unique events × 10,000 units × 100,000,000 cents, below signed 64-bit range.

## SQLite model

| Table | Grain and purpose |
| --- | --- |
| `metadata` | One row with the application format/version; SQLite application ID and user version supply additional ownership markers. |
| `events` | One row per unique event ID, with canonical event JSON, SHA-256 fingerprint and revenue cents. |
| `receipts` | One row per `(topic, partition, offset)`, recording delivery fingerprint, accepted/duplicate/rejected status and optional event reference. |
| `rejections` | One row per rejected receipt, with a fixed reason and payload SHA-256; no raw invalid payload. |
| `positions` | One next expected offset per `(topic, partition)`. |

Initialization uses exclusive file creation and never adopts or overwrites an
existing file. Business operations require the format/version markers. Foreign
keys connect accepted receipts to events and rejection metadata to receipts. SQL
values are bound parameters; callers cannot submit arbitrary SQL. Connections
close explicitly. Status uses a read transaction for one consistent snapshot.

`process()` starts `BEGIN IMMEDIATE`. For an already-recorded delivery, it compares
the fingerprint of the framed key plus payload. Exact replay returns the existing
receipt and performs no new business operation. A different payload/key at an
existing offset is a fatal conflict. For new deliveries, the offset must equal
the partition's recorded next offset, starting at zero.

A valid new event is inserted once. Reuse of a canonical event ID at another
offset creates a duplicate receipt without adding revenue. Reuse with different
valid contents raises a conflict and rolls back the entire transaction. Bounded
malformed records, invalid keys and invalid key/partition combinations create
explicit rejection metadata. Events, receipts, rejections and positions all
commit together; injected storage failure rolls them all back.

## Offset and recovery guarantees

Both `enable.auto.commit` and `enable.auto.offset.store` are false. The consumer
calls the durable processing function before synchronously committing a
`TopicPartition` containing `offset + 1`. Every returned partition error is
checked. Application commit retries are capped at three; failure stops processing
with the durable receipt retained. It never deliberately commits past failed work.

There is an unavoidable gap between the SQLite commit and broker commit. A
controlled `--fail-before-commit` failure exercises that gap. The consumer closes
without automatic offset commit. On same-group restart, Kafka redelivers the
record; the stored receipt prevents a second business effect, then the offset can
be committed. This is at-least-once transport with idempotent sink effects, not a
distributed transaction or a universal exactly-once guarantee.

Invalid bounded deliveries are acknowledged only after their rejection receipt
is committed. The per-consumption invalid limit stops the loop explicitly; there
is no silent discard or unbounded dead-letter collection. Payloads beyond the
hard delivery limit, oversized keys, tombstones, exhausted state caps and
conflicting IDs stop without checkpoint advancement. Operators must investigate
the source or select a fresh owned instance; there is no automatic checkpoint
skip or destructive repair operation.

Recovery assumes the same owned topic log and intact sink. The laboratory creates
fresh, noncompacted topics and uses nontransactional production. It requires
contiguous offsets starting at zero. Broker replacement, Kafka retention gaps,
transactional control records, deleted sink state and arbitrary external
producers are outside that contract and may cause an explicit offset mismatch.

## Bounds and infrastructure ownership

Application schema size is 4,096 bytes; delivery size is at most 65,536 bytes and
key size at most 256 bytes. The owned topic sets `max.message.bytes=65536`, verified
through the broker configuration API; Kafka applies that setting to record batches
with protocol overhead. Individual fetch caps are soft in Kafka and are not the
only defense against oversized data. Native consumer message/fetch/receive limits are explicitly compatible at 65,536,
131,072 and 262,144 bytes respectively. An actual constructor/close smoke test
checks these settings without claiming broker delivery.
Consumer prefetch is set to 8 MiB with one
minimum queued message, plus native library/batch overhead. State caps are 10,000
events, 20,000 receipts and 1,000 rejections. The producer queue is also bounded.

The topic has two partitions and replication factor one; its creation requests
8 MiB retention bytes per partition and a one-hour retention interval. Retention
is asynchronous and is not a hard disk quota. Small deterministic fixtures and
short-lived owned volumes provide the operational bound for this experiment.

The broker build starts from this version- and SHA-256-pinned Redpanda base:

```text
docker.io/redpandadata/redpanda:v26.3.1@sha256:260532f70fd840bf2159106bd4ef900f199c1f5ca2a23cb362642320513b90f5
```

The stack builds an instance-specific derived image tagged
`${P100_PROJECT}-broker:1.0.0`. It keeps the Redpanda version and applies only these
eleven explicit Debian package upgrades:

| Package | Exact requested version | Official repository |
| --- | --- | --- |
| `krb5-locales` | `1.21.3-5+deb13u2` | `trixie-security` |
| `libgssapi-krb5-2` | `1.21.3-5+deb13u2` | `trixie-security` |
| `libk5crypto3` | `1.21.3-5+deb13u2` | `trixie-security` |
| `libkrb5-3` | `1.21.3-5+deb13u2` | `trixie-security` |
| `libkrb5support0` | `1.21.3-5+deb13u2` | `trixie-security` |
| `libzstd1` | `1.5.7+dfsg-1+deb13u1` | `trixie-security` |
| `libc-bin` | `2.41-12+deb13u5` | `trixie` main |
| `libc6` | `2.41-12+deb13u5` | `trixie` main |
| `libnghttp2-14` | `1.64.0-1.1+deb13u2` | `trixie` main |
| `login.defs` | `1:4.17.4-2+deb13u1` | `trixie-security` |
| `passwd` | `1:4.17.4-2+deb13u1` | `trixie-security` |

Package installation uses only official Debian `trixie` main and
`trixie-security` sources with signed metadata; no private registry or cloud
credentials are supplied. A simulated installation plan is allowlisted to these
eleven packages with no package removals before changes are made, and their
installed versions are asserted afterward. Exact version availability is a build
prerequisite; unavailable versions fail rather than silently resolving to other
versions. This is a bounded package update, not a general distribution upgrade.
Build-time package changes are separate from runtime permissions: the broker runs
as UID/GID 101 afterward. The actual derived image ID and package inventory,
rather than a tag alone, identify the image examined by runtime checks and
scanning. The image is local to the owned instance and is not pushed to a registry.

One nonroot broker runs with one CPU, 768M Seastar memory, a 1,200 MiB container
memory cap and 128 PIDs. It drops Linux capabilities and enables no-new-privileges.
Only Kafka port `127.0.0.1:19064` is published. No private host directory,
credential file or Docker socket is mounted into the broker. Data uses one named
volume, and the stack uses one project-specific network. The container root
filesystem remains writable for the image's normal generated broker
configuration; this is not a hardened production container baseline.

`scripts/stack.py` rejects remote Docker endpoints, ambient Docker overrides,
resource-name collisions and an occupied Kafka port. It inspects a selected local
Unix-socket context and uses an empty project Docker configuration for image
pulls and the bounded derived-image build. Startup verifies the actual derived
image ID, health, user, mounts, published port and resource limits. Startup has
separate pull/build/Compose deadlines; the derived-image build has a 300-second
deadline. Shutdown stops
the exact inspected container ID before removing it, then removes the exact
verified network ID and volume name. Mission, instance and Compose ownership
labels are required before resource removal. After the owned containers are
removed, cleanup removes the verified per-instance derived image tag. Verification
checks its ID, tag, mission/instance/base-image labels and runtime user before any
deletion. Cleanup reports the tag in `removed.image_tag` and checks
`remaining.image_tag` is empty. It never
prunes globally or removes shared base images.

Normal cleanup verifies no remaining discovered instance resources or owned
derived image tag. Shared base-image/build caches, scanner advisory cache and
evidence files are retained and reported as
such. Temporary runtime sink and wheel-test environments are removed by their
own context managers. A refused ownership check leaves resources for inspection.
The cooperative single-operator model does not defend against a hostile process
with the same operating-system account or Docker-daemon privileges.

## Durability, deadlines and evidence limits

The broker deliberately uses Redpanda's development-container mode, which enables
fsync bypass and write caching. Acknowledgment and consumer restart tests do not
establish broker power-loss durability. A single replica provides no broker
failover. SQLite commits provide the tested sink transaction boundary under the
local filesystem's normal semantics, not a production durability certification.

Consumer timeout is a cooperative loop budget. Synchronous commit, SQLite lock
wait and consumer close can exceed its remaining duration. Socket requests are
configured for three seconds; a classic-group coordinator wait can use the
six-second session timeout. The actual integration job adds a 230-second Python
alarm and an external 240-second subprocess timeout. The external wrapper is the
hard process-level deadline; cleanup runs as a separate always-run CI step.

Local tests cover schema validation, transaction failures, replay/conflicts,
offset boundaries, invalid-delivery limits and mocked transport/lifecycle error
paths. `scripts/verify_runtime.py` separately checks real two-partition publication,
partition-local order, durable-before-commit failure, same-group restart/replay,
persisted counts/revenue, conflicting-ID refusal and unchanged broker checkpoints.
Only recorded execution receipts establish those results.

`scripts/scan.py` downloads a pinned, SHA-256-verified Trivy archive, scans the
actual derived local image ID, and retains full package and vulnerability inventories.
Its summary records `image`, `base_image`, `image_id` and `runtime_image_match` so
the scanned image can be matched to the broker that actually ran.
Missing scanner/database/package inventory is an unavailable result. Fixable
HIGH/CRITICAL findings fail its gate; remaining findings require explicit review.
No clean-image or complete native C++ vulnerability-coverage claim is made.

The final eleven-package image was built and exercised in Linux run
[47264373752](https://github.com/davidkairu1999/064-event-streaming-pipeline/actions/runs/47264373752)
from source `3e6e84bcf7016d0ffe41868152e43fbbb565888c`.
Its runtime and scan image IDs matched:
`sha256:f177e6e64b2d9ee8499d7744b30128853c712481b91e17e555d6ff6b8956904c`.
The scan recorded 364 vulnerability/package occurrences: 57 HIGH, 117 MEDIUM,
178 LOW and 12 UNKNOWN across 168 advisory IDs, with no listed fixed versions.
The configured fixable HIGH/CRITICAL gate passed; no clean-image claim follows.
See [security review](security-review.md) for the residual scope and
[runtime proof](runtime-evidence.json) for actual evidence and artifact hashes.

That run verified publication, per-partition payload order, durable-before-commit
failure, restart/replay, deduplication and conflict checkpoint preservation.
Cleanup reported no remaining owned container, network, volume or derived image
tag. Earlier scans of the unmodified base (486 occurrences, 71 fixable HIGH) and
first six-upgrade image (395 occurrences) are historical and do not establish the
final image's inventory.

The reserved dead-letter-topic/replay challenge remains unimplemented. Personal
review, walkthrough and independent practice remain pending.
