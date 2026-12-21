"""Accept authenticated payment events and acknowledge Kafka delivery."""

import asyncio
import hmac
import os
from contextlib import asynccontextmanager

from confluent_kafka import KafkaException
from fastapi import FastAPI, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from payment.events import Event, InvalidEvent
from payment.kafka_io import TOPIC, KafkaPublisher

MAX_PAYLOAD = 64 * 1024
FEEDS = {"payments": {"capture", "refund"}, "settlements": {"settlement", "refund_settlement"}}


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
