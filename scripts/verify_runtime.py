"""Actual broker integration; CI starts the owned stack and always cleans it afterward."""

import json
import os
import platform
import signal
import time
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from confluent_kafka import Consumer, Producer, TopicPartition, libversion

from streamlab.core import StreamError, encode_event, initialize, partition_for, status
from streamlab.transport import (
    BOOTSTRAP,
    InjectedBeforeCommit,
    consume,
    consumer_settings,
    ensure_topic,
    publish,
)


def timeout_handler(_signal, _frame):
    raise TimeoutError("runtime integration exceeded 230 seconds")


def main():
    started = time.monotonic()
    signal.signal(signal.SIGALRM, timeout_handler)
    signal.alarm(230)
    root = Path(__file__).resolve().parents[1]
    evidence = root / "evidence"
    scratch = root / ".scratch"
    evidence.mkdir(exist_ok=True)
    scratch.mkdir(exist_ok=True)
    project = os.environ["P100_PROJECT"]
    topic = project + "-orders"
    group = project + "-consumer"
    assert os.environ.get("P100_TOPIC", topic) == topic
    settings = consumer_settings(topic, group)
    lines = [
        "Project 064 actual Linux broker integration",
        f"Platform: {platform.system()}",
        f"confluent-kafka: {version('confluent-kafka')}; librdkafka: {libversion()[0]}",
    ]
    result = {
        "status": "FAIL",
        "platform": platform.system(),
        "python": platform.python_version(),
        "confluent_kafka": version("confluent-kafka"),
        "librdkafka": libversion()[0],
        "bootstrap": BOOTSTRAP,
        "topic": topic,
        "group": group,
    }

    def record(label, value):
        result[label] = value
        lines.append(f"{label}: {json.dumps(value, sort_keys=True)}")

    def raw_publish(deliveries):
        producer = Producer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "enable.idempotence": True,
                "acks": "all",
                "message.send.max.retries": 3,
                "delivery.timeout.ms": 15000,
                "request.timeout.ms": 3000,
                "socket.timeout.ms": 3000,
            }
        )
        sent, errors = [], []

        def callback(error, message):
            if error:
                errors.append(error.code())
            else:
                sent.append({"partition": message.partition(), "offset": message.offset()})

        for partition, key, payload in deliveries:
            producer.produce(
                topic, value=payload, key=key, partition=partition, on_delivery=callback
            )
        remaining = producer.flush(20)
        assert remaining == 0 and not errors and len(sent) == len(deliveries)
        return sorted(sent, key=lambda row: (row["partition"], row["offset"]))

    def committed_offsets():
        client = Consumer(settings)
        try:
            offsets = client.committed([TopicPartition(topic, p) for p in (0, 1)], timeout=5)
            assert len(offsets) == 2 and all(not item.error for item in offsets)
            return {str(item.partition): item.offset for item in offsets}
        finally:
            client.close()

    directory = None
    try:
        record("topic_definition", ensure_topic(topic))
        keys = {}
        for number in range(100):
            key = f"order-{number}"
            keys.setdefault(partition_for(key), key)
        assert set(keys) == {0, 1}
        events = [
            {
                "version": 1,
                "event_id": f"event-p{p}-{n}",
                "order_id": keys[p],
                "quantity": 1,
                "unit_cents": (n + 1) * 100,
                "occurred_at": "2026-01-01T00:00:00Z",
            }
            for n in range(3)
            for p in (0, 1)
        ]
        record("published", publish(events, topic))
        assert result["published"] == [
            {"partition": p, "offset": n} for p in (0, 1) for n in range(3)
        ]
        extras = raw_publish(
            [
                (0, keys[0].encode(), encode_event(events[0])),
                (1, keys[1].encode(), b'{"malformed":'),
            ]
        )
        record("duplicate_and_invalid_publication", extras)
        assert extras == [{"partition": 0, "offset": 3}, {"partition": 1, "offset": 3}]
        with TemporaryDirectory(prefix="stream-runtime-", dir=scratch) as directory:
            database = Path(directory) / "sink.sqlite"
            initialize(database)
            try:
                consume(database, topic, group, max_records=1, timeout=40, fail_before_commit=True)
            except InjectedBeforeCommit as injected:
                record("durable_before_commit_failure", injected.delivery)
            else:
                raise AssertionError("injected failure was not observed")
            first = status(database)
            assert first["events"] == 1 and first["receipts"] == 1
            before_offsets = committed_offsets()
            record("broker_offsets_before_restart", before_offsets)
            assert all(offset < 0 for offset in before_offsets.values())
            resumed = consume(database, topic, group, max_records=8, timeout=40, max_invalid=3)
            assert resumed["stop_reason"] == "requested_count"
            deliveries = resumed["deliveries"]
            record("restart_deliveries", deliveries)
            assert sum(row["replayed"] for row in deliveries) == 1
            assert sum(row["status"] == "duplicate" for row in deliveries) == 1
            assert sum(row["status"] == "rejected" for row in deliveries) == 1
            observed = {
                str(p): [row["offset"] for row in deliveries if row["partition"] == p]
                for p in (0, 1)
            }
            record("partition_local_order", observed)
            assert observed == {"0": [0, 1, 2, 3], "1": [0, 1, 2, 3]}
            event_order = {
                str(p): [row["event_id"] for row in deliveries if row["partition"] == p]
                for p in (0, 1)
            }
            record("partition_local_event_order", event_order)
            assert event_order == {
                "0": ["event-p0-0", "event-p0-1", "event-p0-2", "event-p0-0"],
                "1": ["event-p1-0", "event-p1-1", "event-p1-2", None],
            }
            persisted = status(database)
            record("persisted_sink", persisted)
            assert persisted["events"] == 6 and persisted["receipts"] == 8
            assert persisted["rejections"] == 1 and persisted["revenue_cents"] == 1200
            offsets = committed_offsets()
            record("broker_offsets_after_restart", offsets)
            assert offsets == {"0": 4, "1": 4}
            conflict = {**events[0], "quantity": 2}
            assert raw_publish([(0, keys[0].encode(), encode_event(conflict))]) == [
                {"partition": 0, "offset": 4}
            ]
            try:
                consume(database, topic, group, max_records=1, timeout=30)
            except StreamError as exc:
                assert str(exc) == "conflicting event identifier"
            else:
                raise AssertionError("conflicting event was accepted")
            assert status(database) == persisted
            assert committed_offsets() == offsets
            record("conflict_no_checkpoint_advance", True)
        record("owned_sink_cleanup", not Path(directory).exists())
        result["status"] = "PASS"
        record("duration_seconds", round(time.monotonic() - started, 3))
        lines.append(
            "VERIFIED: real broker publication, two-partition order, durable-before-commit failure,"
        )
        lines.append(
            "same-group restart/replay, deduplication, bounded quarantine "
            "and conflict checkpoint preservation."
        )
        lines.append(
            "Broker/container/network/volume cleanup is verified separately "
            "by the CI always-run stack cleanup."
        )
    finally:
        if directory is not None:
            result["owned_sink_cleanup"] = not Path(directory).exists()
        (evidence / "runtime.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        (evidence / "runtime-demo.txt").write_text("\n".join(lines) + "\n")
        print("\n".join(lines))
        signal.alarm(0)
    assert result["status"] == "PASS"


if __name__ == "__main__":
    main()
