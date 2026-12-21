from fastapi.testclient import TestClient
import pytest

from payment.demo import sample_event
from payment.ingestion import MAX_PAYLOAD, create_app

PAYMENTS_TOKEN = "a" * 32
SETTLEMENTS_TOKEN = "b" * 32


class Broker:
    def __init__(self):
        self.messages = []
        self.unavailable = False

    def ready(self):
        return not self.unavailable

    def send(self, source, key, body):
        if self.unavailable:
            raise TimeoutError
        self.messages.append((source, key, body))
        return {"partition": 1, "offset": len(self.messages)}

    def close(self):
        pass


@pytest.fixture
def gateway(monkeypatch):
    monkeypatch.setenv("INGEST_PAYMENTS_TOKEN", PAYMENTS_TOKEN)
    monkeypatch.setenv("INGEST_SETTLEMENTS_TOKEN", SETTLEMENTS_TOKEN)
    broker = Broker()
    with TestClient(create_app(lambda: broker)) as client:
        yield client, broker


def test_authenticated_feed_waits_for_delivery(gateway):
    client, broker = gateway
    response = client.post("/v1/events/payments", json=sample_event("pay-1", "capture", 750),
                           headers={"Authorization": f"Bearer {PAYMENTS_TOKEN}"})
    assert response.status_code == 202
    assert response.json()["offset"] == 1
    assert broker.messages[0][:2] == ("payments", "pay-1")


def test_feed_credentials_and_size_are_checked_before_publish(gateway):
    client, broker = gateway
    url = "/v1/events/payments"
    event = sample_event("pay-1", "settlement", 750)
    payment_headers = {"Authorization": f"Bearer {PAYMENTS_TOKEN}"}
    assert client.post(url, json=event, headers={"Authorization": f"Bearer {SETTLEMENTS_TOKEN}"}).status_code == 401
    assert client.post(url, json=event, headers=payment_headers).status_code == 403
    assert client.post(url, content=b"text", headers=payment_headers).status_code == 415
    assert client.post(url, content=b"1" * (MAX_PAYLOAD + 1),
                       headers={**payment_headers, "Content-Type": "application/json"}).status_code == 413
    assert broker.messages == []


def test_malformed_records_reach_quarantine_and_outages_return_retry(gateway):
    client, broker = gateway
    headers = {"Authorization": f"Bearer {PAYMENTS_TOKEN}", "Content-Type": "application/json"}
    payload = b'{"schema_version":999}'
    assert client.post("/v1/events/payments", content=payload, headers=headers).status_code == 202
    assert broker.messages == [("payments", "payments", payload)]
    broker.unavailable = True
    response = client.post("/v1/events/payments", content=payload, headers=headers)
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "2"
    assert client.get("/readyz").status_code == 503
