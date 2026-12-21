"""Forward committed source outbox events to Kafka."""

import logging
import os
import select
import signal
from contextlib import closing
from threading import Event

import psycopg2
from confluent_kafka import KafkaException

from payment.kafka_io import KafkaPublisher

LOG = logging.getLogger(__name__)


def export_batch(conn, publisher, limit: int = 100) -> int:
    with conn, conn.cursor() as cur:
        cur.execute(
            """SELECT id, feed, transaction_id, payload::text
               FROM payment_outbox WHERE published_at IS NULL
               ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED""",
            (limit,),
        )
        rows = cur.fetchall()
        if not rows:
            return 0
        publisher.send_many([(feed, tx, payload.encode()) for _, feed, tx, payload in rows])
        cur.execute(
            "UPDATE payment_outbox SET published_at = clock_timestamp() WHERE id = ANY(%s)",
            ([row[0] for row in rows],),
        )
        return len(rows)


def main():
    logging.basicConfig(level=logging.INFO)
    stopping = Event()

    def stop(_signum, _frame):
        stopping.set()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    with closing(psycopg2.connect(os.environ["SOURCE_DATABASE_URL"], connect_timeout=5)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute("LISTEN payment_outbox")
        with closing(KafkaPublisher()) as publisher:
            while not stopping.is_set():
                try:
                    count = export_batch(conn, publisher)
                except (KafkaException, BufferError, TimeoutError):
                    LOG.warning("Kafka delivery interrupted. Leaving source rows pending.")
                    stopping.wait(2)
                    continue
                if count:
                    LOG.info("Extracted %d source events", count)
                else:
                    select.select([conn], [], [], 1)
                    conn.poll()
                    conn.notifies.clear()


if __name__ == "__main__":
    main()
