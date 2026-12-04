"""Mocked client boundary tests only; actual broker evidence is a separate Linux harness."""

from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from streamlab import transport
from streamlab.core import StreamError, encode_event, initialize, partition_for, status

TOPIC = "p100-064-test-orders"
GROUP = "p100-064-test-consumer"
EVENT = {
    "version": 1,
    "event_id": "e1",
    "order_id": "order1",
    "quantity": 2,
    "unit_cents": 125,
    "occurred_at": "2026-01-01T00:00:00Z",
}


class Message:
    def __init__(self, offset=0, payload=None, error=None, topic=TOPIC):
        self._offset, self._payload, self._error, self._topic = offset, payload, error, topic

    def topic(self):
        return self._topic

    def partition(self):
        return partition_for("order1")

    def offset(self):
        return self._offset

    def value(self):
        return encode_event(EVENT) if self._payload is None else self._payload

    def key(self):
        return b"order1"

    def error(self):
        return self._error


class Consumer:
    def __init__(self, messages, db=None, failures=0, error_response=False):
        self.messages = iter(messages)
        self.db = db
        self.failures = failures
        self.error_response = error_response
        self.commits = []
        self.closed = False
        self.subscribed = None

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout):
        assert 0 < timeout <= 0.25
        return next(self.messages, None)

    def commit(self, offsets, asynchronous):
        assert asynchronous is False
        if self.db:
            assert status(self.db)["receipts"] >= 1, "offset committed before durable SQLite write"
        self.commits.append(offsets)
        if len(self.commits) <= self.failures:
            if self.error_response:
                return [SimpleNamespace(error=KafkaError(KafkaError._TIMED_OUT))]
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))
        return [SimpleNamespace(error=None)]

    def close(self):
        self.closed = True


def install_consumer(monkeypatch, consumer):
    configurations = []

    def factory(settings):
        configurations.append(settings)
        return consumer

    monkeypatch.setattr(transport, "Consumer", factory)
    return configurations


def test_real_storage_precedes_mocked_sync_commit_and_client_is_closed(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    consumer = Consumer([Message()], db)
    configurations = install_consumer(monkeypatch, consumer)
    result = transport.consume(db, TOPIC, GROUP, max_records=1)
    assert result["stop_reason"] == "requested_count"
    assert result["deliveries"][0]["status"] == "accepted"
    assert consumer.closed and consumer.subscribed == [TOPIC]
    assert len(consumer.commits) == 1
    committed = consumer.commits[0][0]
    assert (committed.topic, committed.partition, committed.offset) == (
        TOPIC,
        partition_for("order1"),
        1,
    )
    config = configurations[0]
    assert config["enable.auto.commit"] is False
    assert config["enable.auto.offset.store"] is False
    assert config["auto.offset.reset"] == "earliest"


def test_failure_before_commit_preserves_storage_and_restart_replays(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    first = Consumer([Message()], db)
    install_consumer(monkeypatch, first)
    with pytest.raises(transport.InjectedBeforeCommit) as caught:
        transport.consume(db, TOPIC, GROUP, max_records=1, fail_before_commit=True)
    assert caught.value.delivery["offset"] == 0
    assert first.commits == [] and first.closed
    assert status(db)["events"] == 1
    second = Consumer([Message()], db)
    install_consumer(monkeypatch, second)
    result = transport.consume(db, TOPIC, GROUP, max_records=1)
    assert result["deliveries"][0]["replayed"] is True
    assert status(db)["events"] == status(db)["receipts"] == 1
    assert len(second.commits) == 1 and second.closed


@pytest.mark.parametrize("error_response", [False, True])
def test_commit_retries_are_bounded_and_never_repeat_business_effect(
    tmp_path, monkeypatch, error_response
):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    consumer = Consumer([Message()], db, failures=2, error_response=error_response)
    install_consumer(monkeypatch, consumer)
    transport.consume(db, TOPIC, GROUP, max_records=1)
    assert len(consumer.commits) == 3
    assert status(db)["events"] == status(db)["receipts"] == 1


def test_exhausted_commit_retries_leave_durable_receipt_and_close(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    consumer = Consumer([Message()], db, failures=10)
    install_consumer(monkeypatch, consumer)
    with pytest.raises(StreamError, match="commit retry limit"):
        transport.consume(db, TOPIC, GROUP, max_records=1)
    assert len(consumer.commits) == transport.COMMIT_ATTEMPTS == 3
    assert consumer.closed and status(db)["receipts"] == 1


def test_storage_conflict_prevents_any_commit(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    first = Consumer([Message()], db)
    install_consumer(monkeypatch, first)
    transport.consume(db, TOPIC, GROUP, max_records=1)
    conflicting = Message(offset=1, payload=encode_event({**EVENT, "quantity": 3}))
    second = Consumer([conflicting], db)
    install_consumer(monkeypatch, second)
    with pytest.raises(StreamError, match="conflicting event"):
        transport.consume(db, TOPIC, GROUP, max_records=1)
    assert second.commits == [] and second.closed
    assert status(db)["receipts"] == 1


def test_invalid_event_limit_commits_durable_hash_only_quarantine(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    consumer = Consumer([Message(payload=b"malformed")], db)
    install_consumer(monkeypatch, consumer)
    result = transport.consume(db, TOPIC, GROUP, max_records=2, max_invalid=1)
    assert result["stop_reason"] == "invalid_limit"
    assert len(result["deliveries"]) == len(consumer.commits) == 1
    assert status(db)["events"] == 0 and status(db)["rejections"] == 1


def test_consumer_error_retry_limit_and_eof_handling(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    error = KafkaError(KafkaError._TRANSPORT)
    consumer = Consumer([Message(error=error)] * 3, db)
    install_consumer(monkeypatch, consumer)
    with pytest.raises(StreamError, match="error retry limit"):
        transport.consume(db, TOPIC, GROUP, max_records=1)
    assert consumer.closed and consumer.commits == []
    eof = Message(error=KafkaError(KafkaError._PARTITION_EOF))
    recovered = Consumer([None, eof, Message()], db)
    install_consumer(monkeypatch, recovered)
    assert transport.consume(db, TOPIC, GROUP, max_records=1)["stop_reason"] == "requested_count"


def test_consumer_deadline_is_bounded_and_client_closed(tmp_path, monkeypatch):
    consumer = Consumer([])
    install_consumer(monkeypatch, consumer)
    moments = iter([0, 2])
    monkeypatch.setattr(transport.time, "monotonic", lambda: next(moments))
    with pytest.raises(StreamError, match="deadline"):
        transport.consume(tmp_path / "unused.sqlite", TOPIC, GROUP, max_records=1, timeout=1)
    assert consumer.closed


def test_unexpected_delivery_topic_fails_without_commit(tmp_path, monkeypatch):
    consumer = Consumer([Message(topic="unrelated")])
    install_consumer(monkeypatch, consumer)
    with pytest.raises(StreamError, match="unexpected delivery"):
        transport.consume(tmp_path / "unused.sqlite", TOPIC, GROUP, max_records=1)
    assert consumer.closed and consumer.commits == []


@pytest.mark.parametrize(
    "options",
    [
        {"max_records": 0},
        {"max_records": True},
        {"max_records": 1001},
        {"timeout": 0},
        {"timeout": 61},
        {"timeout": float("nan")},
        {"max_invalid": 0},
        {"max_invalid": 101},
        {"max_invalid": True},
        {"bootstrap": "external.example:9092"},
    ],
)
def test_consumer_settings_and_operation_bounds_validate_before_client(
    tmp_path, monkeypatch, options
):
    def forbidden(settings):
        raise AssertionError("client created before validating settings")

    monkeypatch.setattr(transport, "Consumer", forbidden)
    with pytest.raises(StreamError):
        transport.consume(tmp_path / "unused.sqlite", TOPIC, GROUP, **options)


def test_wrong_group_and_topic_are_rejected():
    with pytest.raises(StreamError):
        transport.consumer_settings(TOPIC, "unrelated-group")
    with pytest.raises(StreamError):
        transport.consumer_settings("unrelated-topic", GROUP)


class Producer:
    def __init__(self, settings, failure=None):
        self.settings = settings
        self.failure = failure
        self.messages = []
        self.purged = False
        self.offsets = {0: 0, 1: 0}

    def produce(self, topic, value, key, partition, on_delivery):
        if self.failure == "buffer":
            raise BufferError("synthetic full queue")
        self.messages.append((topic, value, key, partition))
        offset = self.offsets[partition]
        self.offsets[partition] += 1
        error = KafkaError(KafkaError._MSG_TIMED_OUT) if self.failure == "delivery" else None
        message = SimpleNamespace(partition=lambda: partition, offset=lambda: offset)
        on_delivery(error, message)

    def poll(self, timeout):
        assert timeout == 0

    def flush(self, timeout):
        assert timeout == 20
        return 1 if self.failure == "pending" else 0

    def purge(self):
        self.purged = True


def test_producer_uses_deterministic_keys_partition_and_bounded_idempotence(monkeypatch):
    instances = []

    def factory(settings):
        producer = Producer(settings)
        instances.append(producer)
        return producer

    monkeypatch.setattr(transport, "Producer", factory)
    delivered = transport.publish([EVENT, {**EVENT, "event_id": "e2"}], TOPIC)
    producer = instances[0]
    assert producer.settings["enable.idempotence"] is True
    assert producer.settings["acks"] == "all"
    assert producer.settings["message.send.max.retries"] == 3
    assert delivered == [
        {"partition": partition_for("order1"), "offset": 0},
        {"partition": partition_for("order1"), "offset": 1},
    ]
    assert all(
        item[2] == b"order1" and item[3] == partition_for("order1") for item in producer.messages
    )


@pytest.mark.parametrize("failure", ["buffer", "pending", "delivery"])
def test_producer_failure_purges_owned_queue_and_raises(monkeypatch, failure):
    producer = Producer({}, failure)
    monkeypatch.setattr(transport, "Producer", lambda settings: producer)
    with pytest.raises(StreamError):
        transport.publish([EVENT], TOPIC)
    assert producer.purged


@pytest.mark.parametrize("events", [[], None, [EVENT] * 1001, [{**EVENT, "quantity": False}]])
def test_producer_validates_whole_event_batch_before_client(monkeypatch, events):
    monkeypatch.setattr(
        transport, "Producer", lambda settings: pytest.fail("client must not start")
    )
    with pytest.raises(StreamError):
        transport.publish(events, TOPIC)


def test_topic_creation_has_explicit_two_partition_single_replica_contract(monkeypatch):
    class Admin:
        def __init__(self):
            self.created = False

        def list_topics(self, topic=None, timeout=None):
            assert timeout == 10
            if not self.created:
                return SimpleNamespace(topics={})
            partitions = {index: SimpleNamespace(replicas=[0]) for index in (0, 1)}
            return SimpleNamespace(
                topics={TOPIC: SimpleNamespace(error=None, partitions=partitions)}
            )

        def describe_configs(self, resources, request_timeout):
            assert request_timeout == 10
            options = {"max.message.bytes": SimpleNamespace(value="65536")}
            return {resources[0]: SimpleNamespace(result=lambda timeout: options)}

        def create_topics(self, definitions, operation_timeout, request_timeout):
            definition = definitions[0]
            assert definition.topic == TOPIC
            assert definition.num_partitions == 2 and definition.replication_factor == 1
            assert operation_timeout == 10 and request_timeout == 12
            self.created = True
            return {TOPIC: SimpleNamespace(result=lambda timeout: None)}

    admin = Admin()
    monkeypatch.setattr(transport, "AdminClient", lambda settings: admin)
    assert transport.ensure_topic(TOPIC) == {
        "topic": TOPIC,
        "partitions": 2,
        "replication_factor": 1,
        "max_message_bytes": 65536,
    }


def test_incompatible_existing_topic_and_admin_timeout_fail(monkeypatch):
    bad = SimpleNamespace(
        topics={TOPIC: SimpleNamespace(error=None, partitions={0: SimpleNamespace(replicas=[0])})}
    )
    monkeypatch.setattr(
        transport, "AdminClient", lambda settings: SimpleNamespace(list_topics=lambda **kwargs: bad)
    )
    with pytest.raises(StreamError, match="exactly two"):
        transport.ensure_topic(TOPIC)

    def timeout(**kwargs):
        raise TimeoutError

    monkeypatch.setattr(
        transport, "AdminClient", lambda settings: SimpleNamespace(list_topics=timeout)
    )
    with pytest.raises(StreamError, match="administration failed"):
        transport.ensure_topic(TOPIC)


def test_deadline_before_commit_retains_receipt_without_commit(tmp_path, monkeypatch):
    db = tmp_path / "sink.sqlite"
    initialize(db)
    consumer = Consumer([Message()], db)
    install_consumer(monkeypatch, consumer)
    moments = iter([0, 0, 2])
    monkeypatch.setattr(transport.time, "monotonic", lambda: next(moments))
    with pytest.raises(StreamError, match="commit retry limit"):
        transport.consume(db, TOPIC, GROUP, max_records=1, timeout=1)
    assert consumer.commits == [] and consumer.closed
    assert status(db)["receipts"] == 1


def test_existing_topic_with_oversized_message_limit_is_rejected(monkeypatch):
    partitions = {index: SimpleNamespace(replicas=[0]) for index in (0, 1)}
    metadata = SimpleNamespace(topics={TOPIC: SimpleNamespace(error=None, partitions=partitions)})

    def describe(resources, request_timeout):
        options = {"max.message.bytes": SimpleNamespace(value="1048576")}
        return {resources[0]: SimpleNamespace(result=lambda timeout: options)}

    admin = SimpleNamespace(list_topics=lambda **kwargs: metadata, describe_configs=describe)
    monkeypatch.setattr(transport, "AdminClient", lambda settings: admin)
    with pytest.raises(StreamError, match="message"):
        transport.ensure_topic(TOPIC)


@pytest.mark.parametrize(
    "exception", [KafkaException(KafkaError(KafkaError._INVALID_ARG)), ValueError("invalid")]
)
def test_native_constructor_failure_is_a_controlled_error(monkeypatch, exception):
    def fail_constructor(_settings):
        raise exception

    monkeypatch.setattr(transport, "Consumer", fail_constructor)
    with pytest.raises(StreamError, match="consumer configuration failed"):
        transport.consume("not-opened.sqlite", TOPIC, GROUP, max_records=1)


def test_actual_native_consumer_configuration_constructs_and_closes_without_broker():
    """Native config compatibility only; no subscribe, poll, delivery or broker claim."""
    import subprocess
    import sys
    from pathlib import Path

    code = """
from confluent_kafka import Consumer
from streamlab.transport import consumer_settings
settings = consumer_settings('p100-064-native-test-orders', 'p100-064-native-test-consumer')
assert settings['message.max.bytes'] <= settings['fetch.max.bytes']
assert settings['receive.message.max.bytes'] >= settings['fetch.max.bytes'] + 512
settings['log_level'] = 0
client = Consumer(settings)
client.close()
print('native consumer constructed and closed; no broker interaction asserted')
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "native consumer constructed and closed" in result.stdout
    assert not result.stderr
