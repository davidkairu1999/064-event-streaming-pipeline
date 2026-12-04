"""Real confluent-kafka transport; durable processing precedes synchronous commits."""

from __future__ import annotations

import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType

from .core import StreamError, encode_event, partition_for, process, validate_topic

BOOTSTRAP = "127.0.0.1:19064"
MAX_MESSAGES = 1000
COMMIT_ATTEMPTS = 3


class InjectedBeforeCommit(StreamError):
    """Controlled crash-window demonstration after SQLite commit, before Kafka commit."""

    def __init__(self, delivery):
        self.delivery = delivery
        super().__init__("injected failure after durable sink, before offset commit")


def _settings(bootstrap):
    if bootstrap != BOOTSTRAP:
        raise StreamError("only the project loopback broker is permitted")
    return {
        "bootstrap.servers": bootstrap,
        "socket.timeout.ms": 3000,
        "socket.connection.setup.timeout.ms": 3000,
    }


def ensure_topic(topic, bootstrap=BOOTSTRAP):
    validate_topic(topic)
    client = AdminClient(_settings(bootstrap))
    try:
        metadata = client.list_topics(timeout=10)
        if topic not in metadata.topics:
            future = client.create_topics(
                [
                    NewTopic(
                        topic,
                        num_partitions=2,
                        replication_factor=1,
                        config={
                            "max.message.bytes": "65536",
                            "retention.bytes": "8388608",
                            "retention.ms": "3600000",
                        },
                    )
                ],
                operation_timeout=10,
                request_timeout=12,
            )[topic]
            future.result(timeout=15)
        metadata = client.list_topics(topic=topic, timeout=10)
        definition = metadata.topics[topic]
        if (
            definition.error
            or sorted(definition.partitions) != [0, 1]
            or any(len(p.replicas) != 1 for p in definition.partitions.values())
        ):
            raise StreamError(
                "owned topic requires exactly two partitions and replication factor one"
            )
        resource = ConfigResource(ResourceType.TOPIC, topic)
        options = client.describe_configs([resource], request_timeout=10)[resource].result(
            timeout=12
        )
        if options["max.message.bytes"].value != "65536":
            raise StreamError("owned topic message limit must be 65536 bytes")
    except (KafkaException, TimeoutError) as exc:
        raise StreamError("bounded topic administration failed") from exc
    return {"topic": topic, "partitions": 2, "replication_factor": 1, "max_message_bytes": 65536}


def publish(events, topic, bootstrap=BOOTSTRAP):
    validate_topic(topic)
    settings = _settings(bootstrap)
    if not isinstance(events, list) or not 1 <= len(events) <= MAX_MESSAGES:
        raise StreamError("producer requires 1 through 1000 synthetic events")
    encoded = [(encode_event(event), event["order_id"]) for event in events]
    settings.update(
        {
            "enable.idempotence": True,
            "acks": "all",
            "message.send.max.retries": 3,
            "delivery.timeout.ms": 15000,
            "request.timeout.ms": 3000,
            "retry.backoff.ms": 100,
            "queue.buffering.max.messages": MAX_MESSAGES,
            "queue.buffering.max.kbytes": 8192,
            "linger.ms": 0,
        }
    )
    producer = Producer(settings)
    delivered, errors = [], []

    def callback(error, message):
        if error:
            errors.append(str(error.code()))
        else:
            delivered.append({"partition": message.partition(), "offset": message.offset()})

    try:
        for payload, order_id in encoded:
            producer.produce(
                topic,
                value=payload,
                key=order_id.encode(),
                partition=partition_for(order_id),
                on_delivery=callback,
            )
            producer.poll(0)
        remaining = producer.flush(20)
    except (KafkaException, BufferError) as exc:
        producer.purge()
        producer.poll(0)
        raise StreamError("bounded publication failed") from exc
    if remaining or errors or len(delivered) != len(events):
        producer.purge()
        producer.poll(0)
        raise StreamError("publication did not deliver every event")
    return sorted(delivered, key=lambda item: (item["partition"], item["offset"]))


def consumer_settings(topic, group, bootstrap=BOOTSTRAP):
    validate_topic(topic)
    if group != topic.removesuffix("-orders") + "-consumer":
        raise StreamError("consumer group must belong to the selected project topic")
    return _settings(bootstrap) | {
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 6000,
        "max.poll.interval.ms": 30000,
        "message.max.bytes": 65536,
        "fetch.max.bytes": 131072,
        "receive.message.max.bytes": 262144,
        "max.partition.fetch.bytes": 65536,
        "queued.max.messages.kbytes": 8192,
        "queued.min.messages": 1,
        "enable.partition.eof": True,
    }


def _consume(
    consumer, database, topic, max_records, timeout, fail_before_commit=False, max_invalid=10
):
    deadline = time.monotonic() + timeout
    deliveries, invalid_count, errors = [], 0, 0
    consumer.subscribe([topic])
    while len(deliveries) < max_records:
        if time.monotonic() >= deadline:
            raise StreamError("consumer deadline reached before requested deliveries")
        message = consumer.poll(0.25)
        if message is None:
            continue
        error = message.error()
        if error:
            if error.code() == KafkaError._PARTITION_EOF:
                continue
            errors += 1
            if errors >= 3:
                raise StreamError("consumer error retry limit reached")
            continue
        if message.topic() != topic:
            raise StreamError("unexpected delivery topic")
        result = process(
            database, topic, message.partition(), message.offset(), message.value(), message.key()
        )
        delivery = {
            "topic": topic,
            "partition": message.partition(),
            "offset": message.offset(),
            **result,
        }
        if fail_before_commit:
            raise InjectedBeforeCommit(delivery)
        committed = False
        for _attempt in range(COMMIT_ATTEMPTS):
            if time.monotonic() >= deadline:
                break
            try:
                offsets = consumer.commit(
                    offsets=[TopicPartition(topic, message.partition(), result["next_offset"])],
                    asynchronous=False,
                )
                if not offsets or any(item.error for item in offsets):
                    continue
                committed = True
                break
            except KafkaException:
                continue
        if not committed:
            raise StreamError("offset commit retry limit reached; durable receipt retained")
        deliveries.append(delivery)
        if result["status"] == "rejected":
            invalid_count += 1
            if invalid_count >= max_invalid:
                return {"deliveries": deliveries, "stop_reason": "invalid_limit"}
    return {"deliveries": deliveries, "stop_reason": "requested_count"}


def consume(
    database,
    topic,
    group,
    max_records=100,
    timeout=30,
    fail_before_commit=False,
    max_invalid=10,
    bootstrap=BOOTSTRAP,
):
    settings = consumer_settings(topic, group, bootstrap)
    if type(max_records) is not int or not 1 <= max_records <= MAX_MESSAGES:
        raise StreamError("max_records must be 1 through 1000")
    if type(timeout) not in (int, float) or not 0 < timeout <= 60:
        raise StreamError("timeout must be positive and at most 60 seconds")
    if type(max_invalid) is not int or not 1 <= max_invalid <= 100:
        raise StreamError("max_invalid must be 1 through 100")
    try:
        consumer = Consumer(settings)
    except (KafkaException, ValueError) as exc:
        raise StreamError("consumer configuration failed") from exc
    try:
        return _consume(
            consumer, database, topic, max_records, timeout, fail_before_commit, max_invalid
        )
    finally:
        consumer.close()
