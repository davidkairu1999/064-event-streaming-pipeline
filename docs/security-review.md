# Broker image security review

This review accepts the measured image only for the trusted, short-lived synthetic
laboratory described in [architecture.md](architecture.md). It identifies no
demonstrated remaining material blocker within that scope. It does **not** certify
a clean image, production readiness, or complete vulnerability coverage.

## Measured evidence

[CI run 47264373752](https://github.com/davidkairu1999/064-event-streaming-pipeline/actions/runs/47264373752)
tested source commit `3e6e84bcf7016d0ffe41868152e43fbbb565888c`. The actual broker
runtime, ownership/isolation checks, image scan and cleanup passed. The scan's
image ID matches the broker startup receipt. Cleanup left no owned containers,
networks, volumes or derived image tag; shared upstream/build caches were retained.

| Measurement | Result |
| --- | ---: |
| Detected package occurrences | 116 |
| Vulnerability/package occurrences | 364 |
| Unique advisory IDs | 168 |
| HIGH / MEDIUM / LOW / UNKNOWN occurrences | 57 / 117 / 178 / 12 |
| CRITICAL occurrences | 0 |
| Occurrences with a listed fixed version | 0 |

```text
Runtime/scanned image ID:
sha256:f177e6e64b2d9ee8499d7744b30128853c712481b91e17e555d6ff6b8956904c
Full image-scan.json SHA-256:
a7609ae164dfa49fd03b14c2597191f35cf6f96b51dcba2ff00c1f0c45d491a7
```

The image retains the exact Redpanda base digest and adds eleven exact Debian
package updates from signed `trixie` main and `trixie-security` repositories.
The build rejects unrelated upgrades/removals and asserts installed versions.
Compared with the six-package image in run 47263478638, exactly 31 previously
fixable occurrences disappeared; no new advisory/package identities appeared.
Another 34 retained occurrences changed only their installed package version.

## Residual findings and scope assessment

All 168 residual advisory IDs were reconciled with the
[Debian Security Tracker](https://security-tracker.debian.org/tracker/data/json).
They remain open for Debian trixie. The scan labels 320 occurrences `affected`
and 44 `fix_deferred`. Missing fix versions, deferred fixes and vendor “minor”
classifications do not establish safety. UNKNOWN findings remain unclassified.

The 57 HIGH occurrences represent 15 unique advisory IDs:

| Source package | HIGH occurrences | Relevant prerequisites assessed |
| --- | ---: | --- |
| [util-linux](https://security-tracker.debian.org/tracker/source-package/util-linux) | 36 | Privileged mount/nsenter operations, fstab entries or root cgroup authority. |
| [OpenSSL](https://security-tracker.debian.org/tracker/source-package/openssl) | 6 | Malicious QUIC peers and retained protocol state. |
| [curl](https://security-tracker.debian.org/tracker/source-package/curl) | 4 | SFTP/SCP URL handling or Negotiate-authenticated connection reuse. |
| [ncurses](https://security-tracker.debian.org/tracker/source-package/ncurses) | 4 | Crafted terminal descriptions processed by `infocmp`. |
| [SQLite](https://security-tracker.debian.org/tracker/source-package/sqlite3) | 3 | Crafted FTS5 data or session-extension changesets. |
| [systemd](https://security-tracker.debian.org/tracker/source-package/systemd) | 2 | A running `systemd-homed` service and managed attacker account. |
| [acl](https://security-tracker.debian.org/tracker/source-package/acl) | 1 | Privileged pathname-based ACL changes involving attacker-controlled symlinks. |
| [Perl](https://security-tracker.debian.org/tracker/source-package/perl) | 1 | Parsing attacker-controlled tar entry sizes. |

The exercise starts Redpanda as UID/GID 101, drops all capabilities, enables
no-new-privileges and applies CPU, memory and PID limits. Only the loopback Kafka
TCP port is published. It mounts its own data volume, without private host binds
or credentials. Its fixtures do not request the privileged operations or optional
protocol/tool features above. The broker-image SQLite findings are distinct from
the host Python sink; this scan does not certify host SQLite. All MEDIUM, LOW and
UNKNOWN findings remain recorded across 31 source-package groups.

This assessment assumes a trusted host and Docker peers. Loopback is not
authentication; Kafka TLS/authentication are absent. The root filesystem is
writable, the host kernel is outside this scan, and no exploit test or complete
native-library reachability audit was performed. Public exposure, confidential
data, hostile workloads or privileged administration require a new assessment.
Single-node development mode also bypasses broker fsync and provides no
power-loss durability guarantee.

## Repeating the review

The CI artifact retains full inventory and receipts for its configured retention
period. A later run requires fresh evidence binding even after documentation-only
changes: verify inventory SHA-256 and runtime image identity, recalculate every
severity/fixability count, compare all advisory/package identities and versions,
and review additions or changed severity/status against vendor sources. Preserve
Debian epochs and revisions when comparing package versions. Missing scanner
evidence fails verification; fixable HIGH/CRITICAL findings fail the existing gate.
