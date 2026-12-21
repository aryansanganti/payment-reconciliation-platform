"""Accept authenticated payment events and acknowledge Kafka delivery."""

import asyncio
import hmac
import os
from concurrent.futures import Future
from contextlib import asynccontextmanager
from threading import Event as StopSignal
from threading import Thread

from confluent_kafka import KafkaException, Producer
from fastapi import FastAPI, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from payment.events import Event, InvalidEvent
from payment.kafka_io import TOPIC, broker_config

MAX_PAYLOAD = 64 * 1024
FEEDS = {"payments": {"capture", "refund"}, "settlements": {"settlement", "refund_settlement"}}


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
        result = Future()

        def delivered(error, message):
            if error:
                result.set_exception(KafkaException(error))
            else:
                result.set_result({"partition": message.partition(), "offset": message.offset()})

        self.producer.produce(
            TOPIC, key=key, value=body, headers={"source": source}, on_delivery=delivered,
        )
        return result.result(timeout=9)

    def close(self):
        self.stopping.set()
        self.thread.join()
        self.producer.flush(9)


def create_app(publisher_factory=KafkaPublisher):
    @asynccontextmanager
    async def lifespan(app):
        tokens = {feed: os.getenv(f"INGEST_{feed.upper()}_TOKEN", "") for feed in FEEDS}
        if any(len(token) < 32 or not token.isascii() or not token.isalnum() for token in tokens.values()):
            raise RuntimeError("Configure each ingestion feed with an alphanumeric token of at least 32 characters")
        if len(set(tokens.values())) != len(tokens):
            raise RuntimeError("Configure a distinct token for each ingestion feed")
        app.state.tokens = {feed: token.encode("ascii") for feed, token in tokens.items()}
        app.state.publisher = publisher_factory()
        try:
            yield
        finally:
            await asyncio.to_thread(app.state.publisher.close)

    app = FastAPI(title="Payment event ingestion", lifespan=lifespan)

    @app.get("/readyz", include_in_schema=False)
    def ready():
        try:
            if not app.state.publisher.ready():
                raise HTTPException(503, "Kafka topic unavailable")
        except KafkaException as exc:
            raise HTTPException(503, "Kafka unavailable") from exc
        return {"status": "ready"}

    @app.post("/v1/events/{source}", status_code=202)
    async def receive(source: str, request: Request):
        if source not in FEEDS:
            raise HTTPException(404, "Unknown feed")
        scheme, _, credential = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not hmac.compare_digest(
            credential.encode(), app.state.tokens[source],
        ):
            raise HTTPException(401, "Invalid feed credentials", headers={"WWW-Authenticate": "Bearer"})
        content_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
        if content_type != "application/json":
            raise HTTPException(415, "Expected application/json")

        buffer = bytearray()
        try:
            async with asyncio.timeout(5):
                async for chunk in request.stream():
                    if len(buffer) + len(chunk) > MAX_PAYLOAD:
                        raise HTTPException(413, "Event exceeds 64 KiB")
                    buffer.extend(chunk)
        except TimeoutError as exc:
            raise HTTPException(408, "Request body timed out") from exc
        body = bytes(buffer)
        try:
            event = Event.parse(body)
        except InvalidEvent:
            key = source
        else:
            if event.kind not in FEEDS[source]:
                raise HTTPException(403, "Event kind belongs to a different feed")
            key = event.transaction_id

        try:
            position = await run_in_threadpool(app.state.publisher.send, source, key, body)
        except (KafkaException, BufferError, TimeoutError) as exc:
            raise HTTPException(503, "Kafka delivery unavailable. Retry with the same event ID.",
                                headers={"Retry-After": "2"}) from exc
        return {"status": "accepted", "source": source, "topic": TOPIC, **position}

    return app


app = create_app()
