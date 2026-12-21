"""Kafka producer and at-least-once ledger consumer."""

import json
import logging
import os
import signal
from contextlib import closing
from time import monotonic

from confluent_kafka import Consumer, KafkaException, Producer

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


def consume():
    stopping = False

    def stop(_signum, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer = Consumer({
        **broker_config(),
        "group.id": os.getenv("KAFKA_GROUP_ID", "ledger-v1"),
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
                    # Store only offsets whose data PostgreSQL has committed.
                    for message in messages:
                        consumer.store_offsets(message=message)
                    offsets = consumer.commit(asynchronous=False)
                    for offset in offsets or ():
                        if offset.error:
                            raise KafkaException(offset.error)
                    LOG.info("Committed %d receipts (%d replayed)", len(receipts), dispositions.count("replayed"))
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
