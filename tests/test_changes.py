"""Concepts: tombstones, state transfer, last-write-wins under clock skew, reading your own writes."""
from datetime import datetime, timedelta, timezone
from uuid import uuid1
import pytest
from app import cassandra_db, events, kafka_fanout_consumer, models, outbox
from tests.conftest import headers, ws_url
from tests.test_history import ago, ask

def relay(sessions):
    with sessions() as db:
        while outbox.relay_batch(db)[0]:
            pass

def say(socket, **envelope):
    socket.send_json({"chat_id": 1, **envelope})
    return socket.receive_json()

def history(client):
    return client.get("/chats/1/messages", headers=headers(2)).json()

@pytest.fixture
def alice(client):
    with client.websocket_connect(ws_url(1)) as socket:
        yield socket

@pytest.fixture
def message(alice, sessions, cassandra):
    ack = say(alice, type="MESSAGE", content="secret plan", client_msg_id="m1")
    relay(sessions)
    return {"msg_id": ack["msg_id"], "sent_at": ack["sent_at"]}

def test_edit_then_delete(client, alice, sessions, message):
    assert say(alice, type="EDIT", content="new plan", **message)["type"] == "ACK"
    relay(sessions)
    assert history(client)[0]["content"] == "new plan" and history(client)[0]["edited_at"]
    say(alice, type="DELETE", **message)
    relay(sessions)
    (row,) = history(client)  # the message is still there, as a tombstone
    assert row["deleted"] and row["content"] is None and row["message_id"] == message["msg_id"]
    assert say(alice, type="EDIT", content="back", **message)["detail"] == "This message doesn't exist or was deleted"

def test_nothing_keeps_a_copy_of_deleted_content(client, alice, sessions, cassandra, message):
    say(alice, type="EDIT", content="secret plan, version 2", **message)
    say(alice, type="DELETE", **message)
    relay(sessions)
    with sessions() as db:
        assert db.query(models.OutboxEvent).filter(models.OutboxEvent.content != "").count() == 0
    assert "secret" not in repr(cassandra.tables)

def test_only_the_sender_may_change_a_message(client, message):
    with client.websocket_connect(ws_url(2)) as bob, client.websocket_connect(ws_url(3)) as eve:
        assert say(bob, type="DELETE", client_msg_id="d", **message) == {
            "type": "ERROR", "detail": "You can only change your own messages", "client_msg_id": "d"}
        assert say(eve, type="DELETE", **message)["detail"] == "Not a member of this chat"
        unknown = {**message, "msg_id": str(uuid1())}
        assert say(bob, type="EDIT", content="x", **unknown)["type"] == "ERROR"

def test_a_message_can_be_edited_before_it_is_stored(client, alice, sessions, cassandra):
    ack = say(alice, type="MESSAGE", content="typo")
    assert cassandra.rows == {}
    assert say(alice, type="EDIT", content="fixed", msg_id=ack["msg_id"], sent_at=ack["sent_at"])["type"] == "ACK"
    relay(sessions)
    assert history(client)[0]["content"] == "fixed"

def test_an_edit_that_arrives_after_the_deletion_changes_nothing(client, sessions, message):
    payload = {"msg_id": message["msg_id"], "msg_sent_at": message["sent_at"]}
    with sessions() as db:  # both were accepted while the message still existed
        outbox.enqueue(db, 1, 1, "DELETE", payload)
        outbox.enqueue(db, 1, 1, "EDIT", payload, content="zombie")
    relay(sessions)
    assert history(client)[0]["deleted"] and history(client)[0]["content"] is None
    with sessions() as db:
        assert db.query(models.OutboxEvent).filter(models.OutboxEvent.content != "").count() == 0

def test_repeating_everything_after_a_crash_changes_nothing(client, alice, sessions, message):
    say(alice, type="EDIT", content="new plan", **message)
    relay(sessions)
    before = history(client)
    with sessions() as db:
        db.query(models.OutboxEvent).update({"published_at": None})
        db.commit()
    relay(sessions)
    assert history(client) == before

def test_an_edit_from_a_gateway_with_a_slow_clock_still_counts(cassandra):
    sent_at = datetime.now(timezone.utc)
    message_id = uuid1()
    cassandra_db.insert_message(1, 1, "typo", message_id, sent_at)
    cassandra_db.edit_message(1, message_id, sent_at, "fixed", sent_at - timedelta(seconds=2))
    assert cassandra_db.get_message(1, message_id, sent_at).content == "fixed"

def test_every_device_is_told_the_state_not_the_difference(client, alice, sessions, cassandra, message, monkeypatch):
    sent = []
    async def record(user_id, envelope):
        sent.append((user_id, envelope["type"], envelope["content"], envelope["deleted"]))
    monkeypatch.setattr(kafka_fanout_consumer.manager, "send_to_user", record)
    for text in ("one", "two"):
        say(alice, type="EDIT", content=text, **message)
    relay(sessions)
    with sessions() as db:
        first_edit = db.query(models.OutboxEvent).filter(models.OutboxEvent.kind == "EDIT").first()
        event = {c: getattr(first_edit, c) for c in ("kind", "chat_id", "message_id", "sender_id", "sent_at", "payload")}
    client.portal.call(kafka_fanout_consumer.handle_event, event)
    # Alice too: she may have a second device. And already the latest text, though this is the first edit
    assert sorted(sent) == [(1, "MESSAGE_UPDATED", "two", False), (2, "MESSAGE_UPDATED", "two", False)]

def test_an_old_message_edited_today_is_caught_up(client, sessions, cassandra):
    with sessions() as db:
        db.query(models.ChatMember).update({"created_at": datetime.now(timezone.utc) - timedelta(days=60)})
        db.commit()
    week_ago, message_id = datetime.now(timezone.utc) - timedelta(days=7), uuid1()
    cassandra_db.insert_message(1, 1, "old text", message_id, week_ago)
    with sessions() as db:
        outbox.enqueue(db, 1, 1, "EDIT", {"msg_id": str(message_id), "msg_sent_at": events.utc_iso(week_ago)}, content="new text")
    relay(sessions)
    with client.websocket_connect(ws_url(2)) as bob:
        (update,), _ = ask(bob, {"1": ago(minutes=1)})
    assert (update["type"], update["content"]) == ("MESSAGE_UPDATED", "new text")
