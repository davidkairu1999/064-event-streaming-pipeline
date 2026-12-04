"""Actual local storage CLI checks; these do not claim a running Kafka broker."""

import json
import subprocess
import sys
from pathlib import Path

from streamlab.core import partition_for

ROOT = Path(__file__).resolve().parents[1]
EVENT = {
    "version": 1,
    "event_id": "event1",
    "order_id": "order1",
    "quantity": 3,
    "unit_cents": 125,
    "occurred_at": "2026-01-01T00:00:00Z",
}


def invoke(*args):
    return subprocess.run(
        [sys.executable, "-m", "streamlab", *map(str, args)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=10,
        check=False,
    )


def test_real_cli_storage_replay_and_source_preservation(tmp_path):
    db = tmp_path / "state.sqlite"
    source = tmp_path / "event.json"
    source.write_text(json.dumps(EVENT))
    before = source.read_bytes(), source.stat().st_mtime_ns
    assert invoke("init", "--db", db).returncode == 0
    args = [
        "process",
        "--db",
        db,
        "--topic",
        "p100-064-cli-orders",
        "--partition",
        partition_for("order1"),
        "--offset",
        0,
        "--event",
        source,
        "--key",
        "order1",
    ]
    first = invoke(*args)
    assert first.returncode == 0, first.stderr
    assert json.loads(first.stdout)["status"] == "accepted"
    replay = invoke(*args)
    assert replay.returncode == 0, replay.stderr
    assert json.loads(replay.stdout)["replayed"]
    final = invoke("status", "--db", db)
    assert final.returncode == 0, final.stderr
    assert json.loads(final.stdout)["revenue_cents"] == 375
    assert (source.read_bytes(), source.stat().st_mtime_ns) == before


def test_cli_failure_no_traceback(tmp_path):
    result = invoke("status", "--db", tmp_path / "missing.sqlite")
    assert result.returncode == 2
    assert "error" in json.loads(result.stderr)
    assert "Traceback" not in result.stderr


def test_cli_help_and_usage():
    assert invoke("--help").returncode == 0
    result = invoke("unknown")
    assert result.returncode == 2 and "usage" in result.stderr


def test_inprocess_storage_cli_paths_and_errors(tmp_path, capsys):
    from streamlab.__main__ import main

    db = tmp_path / "state.sqlite"
    source = tmp_path / "event.json"
    source.write_text(json.dumps(EVENT))
    assert main(["init", "--db", str(db)]) == 0
    assert json.loads(capsys.readouterr().out)["version"] == 1
    assert (
        main(
            [
                "process",
                "--db",
                str(db),
                "--topic",
                "p100-064-cli-orders",
                "--partition",
                str(partition_for("order1")),
                "--offset",
                "0",
                "--event",
                str(source),
                "--key",
                "order1",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["status"] == "accepted"
    assert main(["status", "--db", str(db)]) == 0
    assert json.loads(capsys.readouterr().out)["events"] == 1
    assert main(["status", "--db", str(tmp_path / "missing")]) == 2
    assert "error" in json.loads(capsys.readouterr().err)


def test_local_cli_refuses_database_input_alias_and_hardlink(tmp_path):
    from streamlab.core import initialize

    db = tmp_path / "sink.sqlite"
    initialize(db)
    linked = tmp_path / "input.json"
    linked.hardlink_to(db)
    before = db.read_bytes()
    for source in (db, linked):
        result = invoke(
            "process",
            "--db",
            db,
            "--topic",
            "p100-064-cli-orders",
            "--partition",
            partition_for("order1"),
            "--offset",
            0,
            "--event",
            source,
            "--key",
            "order1",
        )
        assert result.returncode == 2
        assert "alias" in json.loads(result.stderr)["error"]
        assert db.read_bytes() == before


def test_mocked_broker_cli_branches_are_separate_from_runtime_evidence(
    tmp_path, monkeypatch, capsys
):
    import streamlab.__main__ as cli

    topic = "p100-064-cli-orders"
    source = tmp_path / "events.json"
    source.write_text(json.dumps([EVENT]))
    before = source.read_bytes(), source.stat().st_mtime_ns
    monkeypatch.setattr(cli, "ensure_topic", lambda chosen: {"topic": chosen, "partitions": 2})
    assert cli.main(["topic", "--topic", topic]) == 0
    assert json.loads(capsys.readouterr().out)["partitions"] == 2
    monkeypatch.setattr(cli, "publish", lambda events, chosen: [{"partition": 0, "offset": 0}])
    assert cli.main(["produce", "--topic", topic, "--input", str(source)]) == 0
    assert len(json.loads(capsys.readouterr().out)["deliveries"]) == 1
    monkeypatch.setattr(
        cli, "consume", lambda *args: {"deliveries": [], "stop_reason": "invalid_limit"}
    )
    assert (
        cli.main(
            [
                "consume",
                "--db",
                str(tmp_path / "unused.sqlite"),
                "--topic",
                topic,
                "--group",
                "p100-064-cli-consumer",
                "--max-records",
                "1",
            ]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["stop_reason"] == "invalid_limit"
    assert (source.read_bytes(), source.stat().st_mtime_ns) == before


def test_malformed_producer_files_fail_before_broker_creation(tmp_path, monkeypatch, capsys):
    import streamlab.__main__ as cli

    def forbidden(*args):
        raise AssertionError("malformed source must never reach broker")

    monkeypatch.setattr(cli, "publish", forbidden)
    source = tmp_path / "events.json"
    malformed = [
        b"{",
        b"[]",
        b"null",
        b"\xff",
        json.dumps([EVENT]).replace('"version": 1', '"version": 1, "version": 1').encode(),
        b'[{"quantity":NaN}]',
        b'[{"quantity":' + b"9" * 5000 + b"}]",
    ]
    for payload in malformed:
        source.write_bytes(payload)
        assert cli.main(["produce", "--topic", "p100-064-cli-orders", "--input", str(source)]) == 2
        assert "error" in json.loads(capsys.readouterr().err)


def test_missing_and_oversized_source_have_controlled_cli_errors(tmp_path, capsys):
    from streamlab.__main__ import main

    path = tmp_path / "missing.json"
    assert main(["produce", "--topic", "p100-064-cli-orders", "--input", str(path)]) == 2
    assert "error" in json.loads(capsys.readouterr().err)
    path.write_bytes(b"x" * (1024 * 1024 + 1))
    assert main(["produce", "--topic", "p100-064-cli-orders", "--input", str(path)]) == 2
    assert "error" in json.loads(capsys.readouterr().err)
