"""Transactional receipts, event deduplication and hash-only invalid-event quarantine."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

MAX_RECORD_BYTES = 4096
MAX_DELIVERY_BYTES = 65536
MAX_EVENTS = 10000
MAX_RECEIPTS = 20000
MAX_REJECTIONS = 1000
APPLICATION_ID = 64001064
FORMAT = "project100-streamlab"
VERSION = 1
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
TOPIC = re.compile(r"p100-064-[a-z0-9-]{1,80}-orders\Z")
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})\Z")
SCHEMA = """
CREATE TABLE metadata (singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    format TEXT NOT NULL, version INTEGER NOT NULL);
CREATE TABLE events (event_id TEXT PRIMARY KEY, canonical TEXT NOT NULL,
    fingerprint TEXT NOT NULL, revenue_cents INTEGER NOT NULL);
CREATE TABLE receipts (topic TEXT NOT NULL, partition INTEGER NOT NULL,
    offset INTEGER NOT NULL, fingerprint TEXT NOT NULL, status TEXT NOT NULL,
    event_id TEXT REFERENCES events(event_id), PRIMARY KEY(topic,partition,offset));
CREATE TABLE rejections (topic TEXT NOT NULL, partition INTEGER NOT NULL,
    offset INTEGER NOT NULL, reason TEXT NOT NULL, payload_sha256 TEXT NOT NULL,
    PRIMARY KEY(topic,partition,offset),
    FOREIGN KEY(topic,partition,offset) REFERENCES receipts(topic,partition,offset));
CREATE TABLE positions (topic TEXT NOT NULL, partition INTEGER NOT NULL,
    next_offset INTEGER NOT NULL, PRIMARY KEY(topic,partition));
"""


class StreamError(ValueError):
    """Predictable schema, ordering, ownership, conflict or resource-bound failure."""


def _path(value):
    p = Path(os.path.abspath(value))
    if p != p.resolve() or p.is_symlink():
        raise StreamError("symbolic-link paths are not permitted")
    return p


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise StreamError("duplicate_json_key")
        result[key] = value
    return result


def _constant(value):
    raise StreamError("nonfinite_json_token")


def _identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise StreamError("invalid_identifier")
    return value


def _event(event):
    fields = {"version", "event_id", "order_id", "quantity", "unit_cents", "occurred_at"}
    if not isinstance(event, dict) or set(event) != fields:
        raise StreamError("event_schema")
    if type(event["version"]) is not int or event["version"] != VERSION:
        raise StreamError("event_version")
    quantity, cents = event["quantity"], event["unit_cents"]
    if type(quantity) is not int or not 1 <= quantity <= 10000:
        raise StreamError("invalid_quantity")
    if type(cents) is not int or not 0 <= cents <= 100000000:
        raise StreamError("invalid_cents")
    timestamp = event["occurred_at"]
    if not isinstance(timestamp, str) or not TIMESTAMP.fullmatch(timestamp):
        raise StreamError("invalid_timestamp")
    if not timestamp.endswith("Z") and (int(timestamp[-5:-3]) > 23 or int(timestamp[-2:]) > 59):
        raise StreamError("invalid_timestamp")
    try:
        timestamp = datetime.fromisoformat(timestamp).astimezone(UTC).isoformat()
    except (ValueError, OverflowError) as exc:
        raise StreamError("invalid_timestamp") from exc
    return {
        "version": VERSION,
        "event_id": _identifier(event["event_id"]),
        "order_id": _identifier(event["order_id"]),
        "quantity": quantity,
        "unit_cents": cents,
        "occurred_at": timestamp,
    }


def encode_event(event):
    value = _event(event)
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_RECORD_BYTES:
        raise StreamError("event_byte_limit")
    return payload


def decode_event(payload):
    if not isinstance(payload, bytes) or len(payload) > MAX_RECORD_BYTES:
        raise StreamError("event_byte_limit")
    try:
        raw = json.loads(
            payload.decode("utf-8"), object_pairs_hook=_object, parse_constant=_constant
        )
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise StreamError("event_syntax") from exc
    return _event(raw)


def partition_for(order_id):
    value = _identifier(order_id)
    return int.from_bytes(hashlib.sha256(value.encode()).digest()[:8], "big") % 2


def validate_topic(topic):
    if not isinstance(topic, str) or not TOPIC.fullmatch(topic):
        raise StreamError("topic must be an explicitly owned p100-064 namespace")
    return topic


def initialize(database):
    p = _path(database)
    try:
        fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
    except OSError as exc:
        raise StreamError("initialization requires a new database path") from exc
    try:
        with closing(sqlite3.connect(p, timeout=5)) as connection, connection:
            connection.executescript(SCHEMA)
            connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
            connection.execute(f"PRAGMA user_version={VERSION}")
            connection.execute("INSERT INTO metadata VALUES (1,?,?)", (FORMAT, VERSION))
    except sqlite3.Error as exc:
        raise StreamError("initialization failed; incomplete file retained") from exc
    return {"format": FORMAT, "version": VERSION}


@contextmanager
def _connection(database, writable=False):
    p = _path(database)
    if not p.is_file():
        raise StreamError("sink must be explicitly initialized")
    connection = None
    try:
        connection = sqlite3.connect(
            p.as_uri() + ("?mode=rw" if writable else "?mode=ro"), uri=True, timeout=5
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        if (
            connection.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
            or connection.execute("PRAGMA user_version").fetchone()[0] != VERSION
        ):
            raise StreamError("unowned or unsupported sink")
        rows = connection.execute("SELECT singleton,format,version FROM metadata").fetchall()
        if [tuple(row) for row in rows] != [(1, FORMAT, VERSION)]:
            raise StreamError("invalid sink ownership metadata")
        yield connection
    except sqlite3.Error as exc:
        raise StreamError("sink operation failed") from exc
    finally:
        if connection is not None:
            connection.close()


def process(database, topic, partition, offset, payload, key, fail_after_insert=False):
    """Persist a delivery atomically; the caller may then commit offset+1 to Kafka."""
    validate_topic(topic)
    if type(partition) is not int or partition not in (0, 1):
        raise StreamError("partition must be 0 or 1")
    if type(offset) is not int or not 0 <= offset < 2**63 - 1:
        raise StreamError("invalid offset")
    if not isinstance(payload, bytes) or len(payload) > MAX_DELIVERY_BYTES:
        raise StreamError("delivery byte limit; no checkpoint advanced")
    if key is not None and (not isinstance(key, bytes) or len(key) > 256):
        raise StreamError("key byte limit; no checkpoint advanced")
    key_bytes = b"\x00" if key is None else b"\x01" + len(key).to_bytes(4, "big") + key
    fingerprint = hashlib.sha256(key_bytes + payload).hexdigest()
    with _connection(database, writable=True) as connection, connection:
        connection.execute("BEGIN IMMEDIATE")
        prior = connection.execute(
            "SELECT fingerprint,status,event_id FROM receipts "
            "WHERE topic=? AND partition=? AND offset=?",
            (topic, partition, offset),
        ).fetchone()
        if prior:
            if prior["fingerprint"] != fingerprint:
                raise StreamError("conflicting delivery at persisted offset")
            return {
                "status": prior["status"],
                "event_id": prior["event_id"],
                "replayed": True,
                "next_offset": offset + 1,
            }
        position = connection.execute(
            "SELECT next_offset FROM positions WHERE topic=? AND partition=?", (topic, partition)
        ).fetchone()
        expected = position[0] if position else 0
        if offset != expected:
            raise StreamError("noncontiguous partition offset")
        if connection.execute("SELECT count(*) FROM receipts").fetchone()[0] >= MAX_RECEIPTS:
            raise StreamError("receipt limit reached")
        event, rejection = None, None
        try:
            event = decode_event(payload)
            if key != event["order_id"].encode():
                raise StreamError("invalid_partition_key")
            if partition_for(event["order_id"]) != partition:
                raise StreamError("partition_key_mismatch")
        except StreamError as exc:
            event, rejection = None, str(exc)
        event_id = event["event_id"] if event else None
        result_status = "rejected"
        if event:
            canonical = encode_event(event).decode()
            event_hash = hashlib.sha256(canonical.encode()).hexdigest()
            existing = connection.execute(
                "SELECT fingerprint FROM events WHERE event_id=?", (event_id,)
            ).fetchone()
            if existing:
                if existing[0] != event_hash:
                    raise StreamError("conflicting event identifier")
                result_status = "duplicate"
            else:
                if connection.execute("SELECT count(*) FROM events").fetchone()[0] >= MAX_EVENTS:
                    raise StreamError("event limit reached")
                connection.execute(
                    "INSERT INTO events VALUES (?,?,?,?)",
                    (event_id, canonical, event_hash, event["quantity"] * event["unit_cents"]),
                )
                result_status = "accepted"
        elif connection.execute("SELECT count(*) FROM rejections").fetchone()[0] >= MAX_REJECTIONS:
            raise StreamError("rejection limit reached")
        connection.execute(
            "INSERT INTO receipts VALUES (?,?,?,?,?,?)",
            (topic, partition, offset, fingerprint, result_status, event_id),
        )
        if rejection:
            connection.execute(
                "INSERT INTO rejections VALUES (?,?,?,?,?)",
                (topic, partition, offset, rejection, hashlib.sha256(payload).hexdigest()),
            )
        connection.execute(
            "INSERT INTO positions VALUES (?,?,?) ON CONFLICT(topic,partition) "
            "DO UPDATE SET next_offset=excluded.next_offset",
            (topic, partition, offset + 1),
        )
        if fail_after_insert:
            raise StreamError("injected storage failure")
        return {
            "status": result_status,
            "event_id": event_id,
            "replayed": False,
            "next_offset": offset + 1,
        }


def status(database):
    with _connection(database) as connection:
        connection.execute("BEGIN")
        result = {
            table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("events", "receipts", "rejections")
        }
        result["positions"] = [
            dict(row)
            for row in connection.execute(
                "SELECT topic,partition,next_offset FROM positions ORDER BY topic,partition"
            )
        ]
        result["revenue_cents"] = connection.execute(
            "SELECT coalesce(sum(revenue_cents),0) FROM events"
        ).fetchone()[0]
        return result


def read_file(path, limit, database=None):
    p = _path(path)
    if database is not None:
        db = _path(database)
        if p == db or (p.exists() and db.exists() and os.path.samefile(p, db)):
            raise StreamError("input cannot alias sink database")
    try:
        if not p.is_file() or p.stat().st_size > limit:
            raise StreamError("input must be a bounded regular file")
        with p.open("rb") as stream:
            data = stream.read(limit + 1)
        if len(data) > limit:
            raise StreamError("input byte limit")
        return data
    except OSError as exc:
        raise StreamError("input cannot be read") from exc


def read_events(path):
    raw = read_file(path, 1024 * 1024)
    try:
        events = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_object, parse_constant=_constant
        )
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise StreamError("invalid producer input syntax") from exc
    if not isinstance(events, list) or not 1 <= len(events) <= 1000:
        raise StreamError("producer requires 1 through 1000 events")
    return [_event(event) for event in events]
