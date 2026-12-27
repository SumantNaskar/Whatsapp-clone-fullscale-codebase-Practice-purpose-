"""Concepts: counters and rates, histograms, measuring from outside, missing is not zero."""
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import pytest
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from prometheus_client import REGISTRY
from app import metrics, models, monitor, outbox
from tests.conftest import connect
from tests.test_changes import say

def value(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0

def test_a_retry_is_not_counted_as_a_second_message(client, sessions):
    before = value("whatsapp_events_accepted_total", kind="MESSAGE")
    with connect(client, 1) as alice:
        for _ in range(3):
            say(alice, type="MESSAGE", content="hi", client_msg_id="same")
        assert value("whatsapp_open_sockets") == 1
    assert value("whatsapp_events_accepted_total", kind="MESSAGE") == before+1

def test_delivery_time_counts_from_accepting(monkeypatch):
    before = {le: value("whatsapp_delivery_seconds_bucket", le=le) for le in ("0.5", "1.0", "5.0")}
    sent_at = datetime.now(timezone.utc) - timedelta(seconds=2)
    metrics.record_delivery({"type": "MESSAGE", "sent_at": sent_at.isoformat()})
    metrics.record_delivery({"type": "TYPING"})
    grew = {le: value("whatsapp_delivery_seconds_bucket", le=le)-count for le, count in before.items()}
    assert grew == {"0.5": 0, "1.0": 0, "5.0": 1}

def test_a_clock_that_is_ahead_gives_zero_not_less():
    before = value("whatsapp_delivery_seconds_sum")
    metrics.record_delivery({"type": "MESSAGE", "sent_at": (datetime.now(timezone.utc) + timedelta(seconds=9)).isoformat()})
    assert value("whatsapp_delivery_seconds_sum") == before

def test_refusals_are_counted(client, sessions):
    before = value("whatsapp_rate_limited_total", limit="message"), value("whatsapp_rate_limited_total", limit="login")
    with connect(client, 1) as alice:
        refused = sum(say(alice, type="MESSAGE", content="x")["type"] == "ERROR" for _ in range(60))
    for _ in range(7):
        client.post("/auth/login", json={"username": "bob", "password": "wrong"})
    after = value("whatsapp_rate_limited_total", limit="message"), value("whatsapp_rate_limited_total", limit="login")
    assert refused > 0 and after == (before[0]+refused, before[1]+2)

def test_gateway_shows_its_metrics(client):
    answer = client.get("/metrics")
    assert answer.headers["content-type"].startswith("text/plain")
    assert 'whatsapp_rate_limited_total{limit="message"}' in answer.text

def test_outbox_age(sessions, monkeypatch):
    monkeypatch.setattr(monitor, "SessionLocal", sessions)
    assert monitor.outbox_backlog() == (0, 0)
    with sessions() as db:
        for text in ("old", "new"):
            outbox.enqueue_message(db, 1, 1, text)
        db.query(models.OutboxEvent).filter_by(content="old").update(
            {"sent_at": datetime.now(timezone.utc) - timedelta(seconds=30)})
        db.commit()
    waiting, age = monitor.outbox_backlog()
    assert waiting == 2 and 30 <= age < 32

def done(result):
    future = Future()
    future.set_result(result)
    return future

class FakeAdmin:
    """Two partitions with events 5 to 9 and 0 to 3. The group finished the first up to 7, and never began the second."""
    def list_topics(self, timeout):
        return SimpleNamespace(topics={"message-events": SimpleNamespace(partitions={0: None, 1: None})})
    def list_offsets(self, wanted, request_timeout):
        latest = type(next(iter(wanted.values()))).__name__ == "LatestSpec"
        return {p: done(SimpleNamespace(offset=(10, 4)[p.partition] if latest else (5, 0)[p.partition])) for p in wanted}
    def list_consumer_group_offsets(self, requests, request_timeout):
        return {r.group_id: done(ConsumerGroupTopicPartitions(r.group_id, [
            TopicPartition("message-events", 0, 7), TopicPartition("message-events", 1, -1001)])) for r in requests}

def test_lag_includes_partitions_the_group_never_began():
    assert monitor.consumer_lag(FakeAdmin()) == {"fan-out-consumer-group": 7, "offline-fan-out-consumer-group": 7}

@pytest.mark.parametrize("broken", ["outbox_backlog", "consumer_lag"])
def test_a_store_that_is_down_gives_no_number_instead_of_zero(sessions, monkeypatch, broken):
    def down(*args):
        raise ConnectionError("down")
    monkeypatch.setattr(monitor, "SessionLocal", sessions)
    monkeypatch.setattr(monitor, broken, down)
    names = {family.name for family in monitor.Monitor(FakeAdmin()).collect()}
    assert names == ({"whatsapp_consumer_lag"} if broken == "outbox_backlog" else {"whatsapp_outbox_waiting", "whatsapp_outbox_oldest_seconds"})
