"""Expose ledger health metrics and receive Alertmanager notifications."""

import json
import logging
import os
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

import psycopg2

from payment.store import connect

LOG = logging.getLogger(__name__)


def collect() -> str:
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '3s'")
        cur.execute("SELECT status, count(*) FROM reconciliation GROUP BY status")
        counts = dict(cur)
        cur.execute(
            """SELECT count(*) FROM receipts
               WHERE disposition = 'quarantined' AND received_at >= now() - interval '1 hour'"""
        )
        quarantined = cur.fetchone()[0]
        cur.execute("SELECT check_name, ok, extract(epoch FROM checked_at)::bigint FROM pipeline_health")
        health = {name: (ok, checked) for name, ok, checked in cur}
    lines = ["# TYPE payment_transactions gauge"]
    for status in ("open", "pending", "matched"):
        lines.append(f'payment_transactions{{status="{status}"}} {counts.get(status, 0)}')
    lines.extend([
        "# TYPE payment_quarantined_last_hour gauge",
        f"payment_quarantined_last_hour {quarantined}",
        "# TYPE payment_check_ok gauge",
    ])
    for name in ("consumer", "dbt"):
        lines.append(f'payment_check_ok{{check="{name}"}} {int(health.get(name, (False, 0))[0])}')
    lines.append("# TYPE payment_check_timestamp_seconds gauge")
    for name in ("consumer", "dbt"):
        lines.append(f'payment_check_timestamp_seconds{{check="{name}"}} {health.get(name, (False, 0))[1]}')
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body=b"", mime="text/plain; charset=utf-8"):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self):
        if self.path != "/metrics":
            self.reply(404)
            return
        try:
            self.reply(200, collect().encode(), "text/plain; version=0.0.4; charset=utf-8")
        except psycopg2.Error:
            LOG.exception("Could not collect ledger metrics")
            self.reply(503)

    def do_POST(self):
        if self.path != "/alerts":
            self.reply(404)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 256_000:
                raise ValueError("invalid message size")
            body = self.rfile.read(size)
            message = json.loads(body)
            alerts = [alert["labels"]["alertname"] for alert in message["alerts"]]
        except (ValueError, KeyError, TypeError):
            self.reply(400)
            return
        LOG.info("Alertmanager %s: %s", message.get("status"), ", ".join(alerts))
        target = os.getenv("ALERT_WEBHOOK_URL")
        if target:
            try:
                with urlopen(Request(target, body, {"Content-Type": "application/json"}), timeout=5):
                    pass
            except (OSError, ValueError):
                LOG.warning("Alert webhook delivery failed")
                self.reply(502)
                return
        self.reply(204)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    ThreadingHTTPServer(("0.0.0.0", 9107), Handler).serve_forever()
