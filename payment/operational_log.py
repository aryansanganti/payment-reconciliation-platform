"""Persist bounded, structured operational events without raw payloads."""

from contextlib import closing

from psycopg2.extras import Json

from payment.store import connect


def record(pipeline: str, event_type: str, **details):
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO pipeline_events (pipeline, event_type, details) VALUES (%s, %s, %s)",
            (pipeline, event_type, Json(details)),
        )
