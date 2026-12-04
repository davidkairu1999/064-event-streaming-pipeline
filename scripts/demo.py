"""Storage-only installed-package demonstration; no local Kafka runtime is claimed."""

import hashlib
import json
import platform
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from streamlab.core import partition_for


def main():
    root = Path(__file__).resolve().parents[1]
    scratch = root / ".scratch"
    scratch.mkdir(exist_ok=True)
    fixture = root / "fixtures/events.json"
    before = (hashlib.sha256(fixture.read_bytes()).hexdigest(), fixture.stat().st_mtime_ns)
    print(f"Project 064 local storage-only demonstration ({platform.system()})")
    print(
        "No broker is started or tested here. "
        "Genuine Kafka integration is separately verified in Linux CI."
    )
    event = json.loads(fixture.read_text())[0]
    topic = "p100-064-storage-demo-orders"
    partition = partition_for(event["order_id"])
    with TemporaryDirectory(prefix="stream-storage-demo-", dir=scratch) as directory:
        database = Path(directory) / "sink.sqlite"
        payload = Path(directory) / "event.json"
        payload.write_text(json.dumps(event))

        def invoke(label, arguments, expected=0):
            process = subprocess.run(
                [sys.executable, "-I", "-m", "streamlab", *arguments, "--db", str(database)],
                cwd=directory,
                text=True,
                capture_output=True,
                timeout=10,
                check=False,
            )
            assert process.returncode == expected, process.stderr
            result = json.loads(process.stdout if expected == 0 else process.stderr)
            print(f"\n$ {label}\n{json.dumps(result, indent=2, sort_keys=True)}")
            return result

        invoke("streamlab init --db <owned-temp>/sink.sqlite", ["init"])
        base = [
            "process",
            "--topic",
            topic,
            "--partition",
            str(partition),
            "--event",
            str(payload),
            "--key",
            event["order_id"],
        ]
        first = invoke("streamlab process --offset 0 (local storage)", [*base, "--offset", "0"])
        assert first["status"] == "accepted"
        replay = invoke(
            "streamlab process --offset 0 (same receipt replay)", [*base, "--offset", "0"]
        )
        assert replay["replayed"]
        duplicate = invoke(
            "streamlab process --offset 1 (duplicate event)", [*base, "--offset", "1"]
        )
        assert duplicate["status"] == "duplicate"
        payload.write_text('{"bad":')
        rejected = invoke(
            "streamlab process --offset 2 (hash-only quarantine)", [*base, "--offset", "2"]
        )
        assert rejected["status"] == "rejected"
        payload.write_text(json.dumps({**event, "quantity": 2}))
        invoke("streamlab process --offset 3 (conflicting ID; exit 2)", [*base, "--offset", "3"], 2)
        persisted = invoke("streamlab status (separate-process persistence)", ["status"])
        assert (
            persisted["events"],
            persisted["receipts"],
            persisted["rejections"],
            persisted["revenue_cents"],
        ) == (1, 3, 1, 125)
    assert before == (hashlib.sha256(fixture.read_bytes()).hexdigest(), fixture.stat().st_mtime_ns)
    assert not Path(directory).exists()
    print(
        "\nVERIFIED locally: storage transactions, receipt replay, event deduplication, quarantine,"
    )
    print(
        "conflict refusal, persisted 125 cents, unchanged source hashes/mtimes "
        "and owned temporary cleanup."
    )
    print(
        "Broker delivery, offset commits and consumer restart "
        "are not claimed by this local demonstration."
    )


if __name__ == "__main__":
    main()
