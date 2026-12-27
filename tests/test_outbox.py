"""Concepts: dual writes, the transactional outbox, idempotency, last-write-wins."""
from datetime import datetime, timedelta, timezone
from uuid import UUID
import pytest
from app import cassandra_db, models, outbox
from app.transactional_outbox import run_demo

def pending(sessions):
    with sessions() as db:
        return db.query(models.OutboxEvent).filter(models.OutboxEvent.published_at.is_(None)).count()

def enqueue(sessions, content="hi", client_msg_id=None):
    with sessions() as db:
        return outbox.enqueue_message(db, 1, 1, content, client_msg_id)

def relay(sessions):
    with sessions() as db:
        return outbox.relay_batch(db)

def test_relay_stores_and_publishes_then_has_nothing_left(sessions, cassandra):
    enqueue(sessions)
    assert relay(sessions) == (1, 1)
    assert len(cassandra.rows) == 1
    assert relay(sessions) == (0, 0)

def test_message_survives_kafka_being_down(sessions, cassandra, monkeypatch):
    enqueue(sessions)
    monkeypatch.setattr(outbox, "publish_messages", lambda events: set())
    assert relay(sessions) == (1, 0)
    assert pending(sessions) == 1
    monkeypatch.undo()

def test_message_survives_cassandra_being_down(sessions, cassandra):
    enqueue(sessions)
    cassandra.fail = True
    with pytest.raises(ConnectionError):
        relay(sessions)
    cassandra.fail = False
    assert relay(sessions) == (1, 1)

class PowerCut(BaseException):
    """Not an Exception, so no error handling can soften it."""

@pytest.mark.parametrize("point, events_published", [
    ("before Cassandra", 1), ("between Cassandra and Kafka", 1), ("after Kafka, before the commit", 2)
])
def test_relay_crash_at_any_point_loses_nothing(sessions, cassandra, monkeypatch, point, events_published):
    published = []
    def publish(events):
        published.extend(e.message_id for e in events)
        return {e.message_id for e in events}
    def crash(*args):
        if point.startswith("after"):
            publish(*args)
        raise PowerCut
    monkeypatch.setattr(outbox, "publish_messages", publish)
    message_id = enqueue(sessions)["message_id"]

    with monkeypatch.context() as rigged:
        rigged.setattr(outbox, "insert_message" if point.startswith("before") else "publish_messages", crash)
        with pytest.raises(PowerCut):
            relay(sessions)
    assert pending(sessions) == 1  # late, not lost

    assert relay(sessions) == (1, 1)
    assert published == [message_id]*events_published and len(cassandra.rows) == 1

def test_client_retry_gets_the_original_message(sessions):
    first = enqueue(sessions, client_msg_id="abc")
    assert enqueue(sessions, client_msg_id="abc")["message_id"] == first["message_id"]
    assert pending(sessions) == 1

def test_racing_retries_are_settled_by_the_unique_constraint(sessions, monkeypatch):
    first = enqueue(sessions, client_msg_id="abc")
    real, calls = outbox._find_duplicate, []
    def misses_once(*args):
        calls.append(args)
        return None if len(calls) == 1 else real(*args)
    monkeypatch.setattr(outbox, "_find_duplicate", misses_once)
    assert enqueue(sessions, client_msg_id="abc")["message_id"] == first["message_id"]

def test_repeated_insert_does_not_undo_a_later_change(cassandra):
    sent_at = datetime.now(timezone.utc) - timedelta(seconds=5)
    message = (1, 1, "hi", UUID(int=1), sent_at)
    cassandra_db.insert_message(*message)
    cassandra_db.edit_message(1, UUID(int=1), sent_at, "hello", datetime.now(timezone.utc))
    cassandra_db.insert_message(*message)
    assert cassandra_db.get_message(1, UUID(int=1), sent_at).content == "hello"

def test_ids_sort_by_time(sessions):
    ids = [enqueue(sessions)["message_id"] for _ in range(20)]
    assert ids == sorted(ids, key=lambda i: i.time)

def test_purge_only_removes_old_published_rows(sessions, cassandra):
    enqueue(sessions, "old")
    relay(sessions)
    with sessions() as db:
        db.query(models.OutboxEvent).update({"published_at": datetime.now(timezone.utc) - timedelta(days=8)})
        db.commit()
    enqueue(sessions, "waiting")
    with sessions() as db:
        outbox.purge_published(db)
        assert [e.content for e in db.query(models.OutboxEvent)] == ["waiting"]

def test_simulation_shows_the_difference():
    result = run_demo()
    assert result["naive_received"] < result["sent"] == result["outbox_received"]
    assert result["duplicates_ignored"] == 1
