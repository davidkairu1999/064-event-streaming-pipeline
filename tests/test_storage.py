"""Actual SQLite storage and deterministic event contracts; no broker simulated here."""

import hashlib
import json
import sqlite3
from datetime import UTC, datetime

import pytest

from streamlab.core import (
    StreamError,
    decode_event,
    encode_event,
    initialize,
    partition_for,
    process,
    status,
)

TOPIC = "p100-064-test-orders"
EVENT = {
    "version": 1,
    "event_id": "e1",
    "order_id": "order1",
    "quantity": 2,
    "unit_cents": 1234,
    "occurred_at": "2026-01-01T02:30:00+02:00",
}


def owned(tmp_path):
    db = tmp_path / "events.sqlite"
    initialize(db)
    return db


def deliver(db, event=None, offset=0, **options):
    event = EVENT if event is None else event
    return process(
        db,
        TOPIC,
        partition_for(event["order_id"]),
        offset,
        encode_event(event),
        event["order_id"].encode(),
        **options,
    )


def test_canonical_encoding_utc_and_stable_partition():
    encoded = encode_event(EVENT)
    decoded = decode_event(encoded)
    assert decoded["event_id"] == "e1"
    assert datetime.fromisoformat(decoded["occurred_at"]) == datetime(2026, 1, 1, 0, 30, tzinfo=UTC)
    equivalent = {**EVENT, "occurred_at": "2026-01-01T00:30:00Z"}
    assert encode_event(equivalent) == encoded
    assert encode_event(dict(reversed(list(EVENT.items())))) == encoded
    expected = int.from_bytes(hashlib.sha256(b"order1").digest()[:8], "big") % 2
    assert partition_for("order1") == expected
    assert partition_for("order1") in (0, 1)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("version", 2),
        ("version", True),
        ("event_id", ""),
        ("event_id", "../outside"),
        ("event_id", "a" * 65),
        ("order_id", None),
        ("quantity", 0),
        ("quantity", -1),
        ("quantity", 10001),
        ("quantity", True),
        ("quantity", 1.5),
        ("quantity", "2"),
        ("unit_cents", -1),
        ("unit_cents", 100000001),
        ("unit_cents", False),
        ("unit_cents", 1.5),
        ("occurred_at", "2026-01-01"),
        ("occurred_at", "2026-01-01T00:00:00"),
        ("occurred_at", "2026-02-30T00:00:00Z"),
        ("occurred_at", "2026-01-01T00:00:00+00:60"),
        ("occurred_at", "2026-01-01T00:00:00+24:00"),
        ("occurred_at", "\ud800"),
    ],
)
def test_invalid_schema_values_rejected(field, value):
    with pytest.raises(StreamError):
        encode_event({**EVENT, field: value})
    with pytest.raises(StreamError):
        decode_event(json.dumps({**EVENT, field: value}).encode())


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"{",
        b"[]",
        b"null",
        b"\xff",
        b'{"version":1,"version":1}',
        b'{"quantity":NaN}',
        b'{"quantity":Infinity}',
        b'{"quantity":-Infinity}',
        b'{"quantity":' + b"9" * 5000 + b"}",
    ],
)
def test_malformed_serializations_are_controlled_errors(payload):
    with pytest.raises(StreamError):
        decode_event(payload)


def test_unknown_and_missing_fields_are_not_silently_accepted():
    with pytest.raises(StreamError):
        encode_event({**EVENT, "extra": "x"})
    missing = dict(EVENT)
    del missing["quantity"]
    with pytest.raises(StreamError):
        encode_event(missing)


def test_zero_price_is_valid_exact_integer_arithmetic(tmp_path):
    db = owned(tmp_path)
    deliver(db, {**EVENT, "unit_cents": 0})
    assert status(db)["revenue_cents"] == 0
    assert status(db)["events"] == 1


def test_persisted_accept_duplicate_and_offset_replay(tmp_path):
    db = owned(tmp_path)
    first = deliver(db)
    assert first == {"status": "accepted", "replayed": False, "next_offset": 1, "event_id": "e1"}
    replay = deliver(db)
    assert replay["replayed"] is True and replay["next_offset"] == 1
    duplicate = deliver(db, offset=1)
    assert duplicate["status"] == "duplicate" and duplicate["replayed"] is False
    result = status(db)
    assert result["events"] == 1 and result["receipts"] == 2 and result["rejections"] == 0
    assert result["revenue_cents"] == 2468
    assert result["positions"] == [
        {"topic": TOPIC, "partition": partition_for("order1"), "next_offset": 2}
    ]
    # Every API call opens and closes SQLite; this status is a genuine reopen.
    assert status(db) == result


def test_semantically_identical_event_with_different_json_bytes_is_duplicate(tmp_path):
    db = owned(tmp_path)
    deliver(db)
    payload = json.dumps({**EVENT, "occurred_at": "2026-01-01T00:30:00Z"}, indent=2).encode()
    result = process(db, TOPIC, partition_for("order1"), 1, payload, b"order1")
    assert result["status"] == "duplicate"
    assert status(db)["events"] == 1


def test_conflicting_event_id_does_not_advance_checkpoint(tmp_path):
    db = owned(tmp_path)
    deliver(db)
    before = status(db)
    with pytest.raises(StreamError):
        deliver(db, {**EVENT, "quantity": 3}, offset=1)
    assert status(db) == before


def test_existing_offset_conflict_cannot_rewrite_receipt(tmp_path):
    db = owned(tmp_path)
    deliver(db)
    before = status(db)
    with pytest.raises(StreamError):
        deliver(db, {**EVENT, "event_id": "e2"}, offset=0)
    with pytest.raises(StreamError):
        process(db, TOPIC, partition_for("order1"), 0, encode_event(EVENT), b"different")
    assert status(db) == before


def test_offset_gap_and_negative_offset_fail_without_effects(tmp_path):
    db = owned(tmp_path)
    for offset in (-1, 1, 100, True):
        with pytest.raises(StreamError):
            deliver(db, offset=offset)
    assert status(db)["receipts"] == 0


def test_partition_streams_have_independent_contiguous_positions(tmp_path):
    db = owned(tmp_path)
    orders = {partition_for(f"order{i}"): f"order{i}" for i in range(20)}
    assert set(orders) == {0, 1}
    for partition, order in orders.items():
        event = {**EVENT, "event_id": f"e{partition}", "order_id": order}
        deliver(db, event)
    result = status(db)
    assert result["events"] == 2 and result["receipts"] == 2
    assert [position["partition"] for position in result["positions"]] == [0, 1]
    assert all(position["next_offset"] == 1 for position in result["positions"])


@pytest.mark.parametrize(
    "payload,key,partition",
    [
        (b"not-json-secret-value", b"order1", None),
        (None, b"wrong-key", None),
        (None, b"order1", "wrong"),
    ],
)
def test_invalid_events_are_durably_quarantined_without_raw_values(
    tmp_path, payload, key, partition
):
    db = owned(tmp_path)
    selected = partition_for("order1")
    if partition == "wrong":
        selected = 1 - selected
    payload = encode_event(EVENT) if payload is None else payload
    outcome = process(db, TOPIC, selected, 0, payload, key)
    assert outcome["status"] == "rejected" and outcome["next_offset"] == 1
    state = status(db)
    assert (state["events"], state["receipts"], state["rejections"]) == (0, 1, 1)
    assert process(db, TOPIC, selected, 0, payload, key)["replayed"] is True
    with sqlite3.connect(db) as connection:
        tables = [
            row[0]
            for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
        ]
        stored = repr(
            [connection.execute(f'SELECT * FROM "{table}"').fetchall() for table in tables]
        )
    assert "not-json-secret-value" not in stored
    assert "wrong-key" not in stored


def test_injected_failure_rolls_back_events_receipts_and_positions(tmp_path):
    db = owned(tmp_path)
    before = status(db)
    with pytest.raises(StreamError):
        deliver(db, fail_after_insert=True)
    assert status(db) == before
    assert deliver(db)["status"] == "accepted"


def test_injected_rejection_failure_also_rolls_back(tmp_path):
    db = owned(tmp_path)
    before = status(db)
    with pytest.raises(StreamError):
        process(db, TOPIC, 0, 0, b"invalid", b"key", fail_after_insert=True)
    assert status(db) == before


@pytest.mark.parametrize("name", ["MAX_EVENTS", "MAX_RECEIPTS", "MAX_REJECTIONS"])
def test_storage_limits_fail_without_checkpoint_advancement(tmp_path, monkeypatch, name):
    import streamlab.core as core

    db = owned(tmp_path)
    monkeypatch.setattr(core, name, 0)
    with pytest.raises(StreamError):
        if name == "MAX_REJECTIONS":
            process(db, TOPIC, 0, 0, b"invalid", b"key")
        else:
            deliver(db)
    state = status(db)
    assert state["events"] == state["receipts"] == state["rejections"] == 0
    assert state["positions"] == []


def test_record_byte_limit(tmp_path, monkeypatch):
    import streamlab.core as core

    monkeypatch.setattr(core, "MAX_RECORD_BYTES", 10)
    with pytest.raises(StreamError):
        decode_event(json.dumps(EVENT).encode())
    with pytest.raises(StreamError):
        encode_event(EVENT)


@pytest.mark.parametrize(
    "topic,partition", [("unrelated-topic", 0), (TOPIC, -1), (TOPIC, 2), (TOPIC, True)]
)
def test_invalid_stream_metadata_is_fatal(tmp_path, topic, partition):
    db = owned(tmp_path)
    with pytest.raises(StreamError):
        process(db, topic, partition, 0, encode_event(EVENT), b"order1")
    assert status(db)["receipts"] == 0


def test_initialization_refuses_existing_and_unowned_files(tmp_path):
    db = owned(tmp_path)
    before = db.read_bytes()
    with pytest.raises(StreamError):
        initialize(db)
    assert db.read_bytes() == before
    unrelated = tmp_path / "unrelated.sqlite"
    with sqlite3.connect(unrelated) as connection:
        connection.execute("CREATE TABLE keep(value TEXT)")
        connection.execute("INSERT INTO keep VALUES ('untouched')")
    before = unrelated.read_bytes()
    with pytest.raises(StreamError):
        status(unrelated)
    with pytest.raises(StreamError):
        deliver(unrelated)
    assert unrelated.read_bytes() == before


def test_missing_database_is_never_implicitly_created(tmp_path):
    db = tmp_path / "missing.sqlite"
    with pytest.raises(StreamError):
        status(db)
    with pytest.raises(StreamError):
        deliver(db)
    assert not db.exists()


def test_wrong_database_version_and_symlink_fail(tmp_path):
    db = owned(tmp_path)
    with sqlite3.connect(db) as connection:
        connection.execute("PRAGMA user_version=99")
    before = db.read_bytes()
    with pytest.raises(StreamError):
        status(db)
    assert db.read_bytes() == before
    linked = tmp_path / "linked.sqlite"
    linked.symlink_to(db)
    with pytest.raises(StreamError):
        status(linked)
    with pytest.raises(StreamError):
        initialize(linked)
    assert db.read_bytes() == before


@pytest.mark.parametrize("payload", [None, "text", {}, [1]])
def test_nonbyte_event_payloads_fail_cleanly(payload):
    with pytest.raises(StreamError):
        decode_event(payload)


@pytest.mark.parametrize(
    "payload,key", [(b"x" * 65537, b"k"), (b"{}", b"k" * 257), ("text", b"k"), (b"{}", "text")]
)
def test_delivery_envelope_caps_do_not_mutate_sink(tmp_path, payload, key):
    db = owned(tmp_path)
    with pytest.raises(StreamError):
        process(db, TOPIC, 0, 0, payload, key)
    assert status(db)["receipts"] == 0


def test_missing_key_is_hash_only_rejection(tmp_path):
    db = owned(tmp_path)
    result = process(db, TOPIC, partition_for("order1"), 0, encode_event(EVENT), None)
    assert result["status"] == "rejected"
    assert status(db)["rejections"] == 1


def test_metadata_tamper_and_corrupt_file_fail_closed(tmp_path):
    db = owned(tmp_path)
    with sqlite3.connect(db) as connection:
        connection.execute("UPDATE metadata SET format='unrelated'")
    before = db.read_bytes()
    with pytest.raises(StreamError):
        deliver(db)
    assert db.read_bytes() == before
    corrupt = tmp_path / "corrupt.sqlite"
    corrupt.write_bytes(b"not a database")
    before = corrupt.read_bytes()
    with pytest.raises(StreamError):
        status(corrupt)
    assert corrupt.read_bytes() == before


def test_initialization_missing_parent_is_controlled(tmp_path):
    db = tmp_path / "missing" / "state.sqlite"
    with pytest.raises(StreamError):
        initialize(db)
    assert not db.exists()


def test_maximum_offset_bound_fails_cleanly(tmp_path):
    db = owned(tmp_path)
    with pytest.raises(StreamError):
        deliver(db, offset=2**63 - 1)
    assert status(db)["positions"] == []


def test_input_reader_refuses_symlinks_and_preserves_source(tmp_path):
    from streamlab.core import read_events, read_file

    path = tmp_path / "events.json"
    path.write_text(json.dumps([EVENT]))
    before = path.read_bytes(), path.stat().st_mtime_ns
    assert read_events(path)[0]["event_id"] == "e1"
    assert read_file(path, 4096) == before[0]
    linked = tmp_path / "linked.json"
    linked.symlink_to(path)
    with pytest.raises(StreamError):
        read_events(linked)
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before


def test_input_reader_oserror_is_controlled(tmp_path, monkeypatch):
    from pathlib import Path

    from streamlab.core import read_file

    path = tmp_path / "input.json"
    path.write_text("{}")

    def denied(*args, **kwargs):
        raise PermissionError("synthetic denial")

    monkeypatch.setattr(Path, "open", denied)
    with pytest.raises(StreamError):
        read_file(path, 4096)
