"""Kafka producer and at-least-once ledger consumer."""

import json
import logging
import os
import signal
from concurrent.futures import Future, wait
from contextlib import closing
from threading import Event as StopSignal
from threading import Thread
from time import monotonic

from confluent_kafka import Consumer, KafkaException, Producer

from payment.operational_log import record
from payment.store import Receipt, connect, ingest, refresh_due

LOG = logging.getLogger(__name__)
TOPIC = os.getenv("KAFKA_TOPIC", "payment-events")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def broker_config() -> dict:
    settings = {"bootstrap.servers": BOOTSTRAP}
    for variable, key in {
        "KAFKA_SECURITY_PROTOCOL": "security.protocol",
        "KAFKA_SASL_MECHANISM": "sasl.mechanism",
        "KAFKA_SASL_USERNAME": "sasl.username",
        "KAFKA_SASL_PASSWORD": "sasl.password",
        "KAFKA_SSL_CA_LOCATION": "ssl.ca.location",
    }.items():
        if os.getenv(variable):
            settings[key] = os.environ[variable]
    return settings


def broker_source(message) -> str | None:
    for key, value in message.headers() or ():
        if key == "source" and value in {b"payments", b"settlements"}:
            return value.decode("ascii")
    return None


class KafkaPublisher:
    def __init__(self):
        self.producer = Producer({
            **broker_config(),
            "enable.idempotence": True,
            "message.timeout.ms": 8000,
            "queue.buffering.max.messages": 1000,
        })
        self.stopping = StopSignal()
        self.thread = Thread(target=self._poll, daemon=True)
        self.thread.start()

    def _poll(self):
        while not self.stopping.is_set():
            self.producer.poll(0.2)

    def ready(self):
        topic = self.producer.list_topics(timeout=2).topics.get(TOPIC)
        return topic is not None and topic.error is None

    def send(self, source: str, key: str, body: bytes):
        return self._enqueue(source, key, body).result(timeout=9)

    def send_many(self, records: list[tuple[str, str, bytes]]):
        deliveries = [self._enqueue(*record) for record in records]
        _, pending = wait(deliveries, timeout=9)
        if pending:
            raise TimeoutError("Kafka delivery deadline exceeded")
        for delivery in deliveries:
            delivery.result()

    def _enqueue(self, source: str, key: str, body: bytes) -> Future:
        result = Future()

        def delivered(error, message):
            if error:
                result.set_exception(KafkaException(error))
            else:
                result.set_result({"partition": message.partition(), "offset": message.offset()})

        self.producer.produce(
            TOPIC, key=key, value=body, headers={"source": source}, on_delivery=delivered,
        )
        return result

    def close(self):
        self.stopping.set()
        self.thread.join()
        self.producer.flush(9)


def publish(events: list[dict]):
    producer = Producer({
        **broker_config(),
        "enable.idempotence": True,
        "message.timeout.ms": 15000,
    })
    errors = []

    def delivered(error, _message):
        if error:
            errors.append(error)

    for event in events:
        producer.produce(
            TOPIC, key=event["transaction_id"], value=json.dumps(event).encode(),
            on_delivery=delivered,
        )
    if producer.flush(20) or errors:
        raise RuntimeError(f"Kafka delivery failed ({len(errors)} errors)")


def consume(after_ledger_commit=None, session_timeout_ms: int = 45_000):
    stopping = False

    def stop(_signum, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer = Consumer({
        **broker_config(),
        "group.id": os.getenv("KAFKA_GROUP_ID", "ledger-v1"),
        "session.timeout.ms": session_timeout_ms,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    last_check = -float("inf")
    logging.basicConfig(level=logging.INFO)
    try:
        with closing(connect()) as conn:
            while not stopping:
                messages = consumer.consume(num_messages=250, timeout=1.0)
                receipts = []
                for message in messages:
                    if message.error():
                        raise KafkaException(message.error())
                    receipts.append(Receipt(
                        message.topic(), message.partition(), message.offset(), message.value(), broker_source(message),
                    ))
                if receipts:
                    dispositions = ingest(conn, receipts)
                    if after_ledger_commit is not None:
                        after_ledger_commit()
                    # Store only offsets whose data PostgreSQL has committed.
                    for message in messages:
                        consumer.store_offsets(message=message)
                    offsets = consumer.commit(asynchronous=False)
                    for offset in offsets or ():
                        if offset.error:
                            raise KafkaException(offset.error)
                    replayed = dispositions.count("replayed")
                    if replayed:
                        record("consumer", "offset_replay", receipts=replayed)
                    LOG.info("Committed %d receipts (%d replayed)", len(receipts), replayed)
                if monotonic() - last_check >= 10:
                    refresh_due(conn)
                    # Assignment confirms the consumer has joined the broker group.
                    if consumer.assignment():
                        with conn, conn.cursor() as cur:
                            cur.execute(
                                """INSERT INTO pipeline_health (check_name, ok) VALUES ('consumer', true)
                                   ON CONFLICT (check_name) DO UPDATE SET ok = true, checked_at = clock_timestamp()"""
                            )
                    last_check = monotonic()
    finally:
        consumer.close()
