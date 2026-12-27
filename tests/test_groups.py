"""Concepts: roles, invariants, announcing a change in the same transaction. The race between two
admins needs real row locks, so it's tested on real Postgres by scripts/check_features.py."""
from datetime import datetime, timedelta, timezone
from uuid import uuid1
import pytest
from app import cassandra_db, kafka_fanout_consumer, models
from tests.conftest import headers

@pytest.fixture
def group(client):
    """Alice (1) is the admin, Bob (2) is a member, Eve (3) is outside."""
    return client.post("/chats", json={"member_usernames": ["bob"], "is_group": True, "title": "Team"},
                       headers=headers(1)).json()["id"]

def members(client, group, user_id=1):
    rows = client.get(f"/chats/{group}/members", headers=headers(user_id)).json()
    return {row["username"]: row["role"] for row in rows}

def announced(sessions):
    with sessions() as db:
        return [e.payload["action"] for e in db.query(models.OutboxEvent).order_by(models.OutboxEvent.id)]

def test_admin_adds_renames_promotes_and_removes(client, group, sessions):
    assert members(client, group) == {"alice": "admin", "bob": "member"}
    for _ in range(2):  # adding twice changes nothing the second time
        assert client.post(f"/chats/{group}/members", json={"username": "eve"}, headers=headers(1)).status_code == 201
    assert client.patch(f"/chats/{group}", json={"title": "Crew"}, headers=headers(1)).json()["title"] == "Crew"
    client.put(f"/chats/{group}/members/2/role", json={"role": "admin"}, headers=headers(1))
    client.delete(f"/chats/{group}/members/3", headers=headers(2))
    assert members(client, group) == {"alice": "admin", "bob": "admin"}
    assert announced(sessions) == ["created", "added", "renamed", "role", "removed"]

def test_members_may_only_leave(client, group, sessions):
    as_bob = {"headers": headers(2)}
    assert client.post(f"/chats/{group}/members", json={"username": "eve"}, **as_bob).status_code == 403
    assert client.patch(f"/chats/{group}", json={"title": "Mine"}, **as_bob).status_code == 403
    assert client.put(f"/chats/{group}/members/2/role", json={"role": "admin"}, **as_bob).status_code == 403
    assert client.delete(f"/chats/{group}/members/1", **as_bob).status_code == 403
    assert announced(sessions) == ["created"]  # what didn't happen isn't announced
    assert client.delete(f"/chats/{group}/members/2", **as_bob).json() == {"status": "left"}
    assert client.get(f"/chats/{group}/messages", **as_bob).status_code == 403

def test_strangers_learn_nothing(client, group):
    for chat_id in (group, 999):
        answer = client.patch(f"/chats/{chat_id}", json={"title": "x"}, headers=headers(3))
        assert (answer.status_code, answer.json()["detail"]) == (404, "No such group")

def test_a_group_always_has_an_admin(client, group):
    assert client.put(f"/chats/{group}/members/1/role", json={"role": "member"}, headers=headers(1)).status_code == 409
    client.delete(f"/chats/{group}/members/1", headers=headers(1))
    assert members(client, group, 2) == {"bob": "admin"}
    assert client.delete(f"/chats/{group}/members/2", headers=headers(2)).status_code == 200  # the last one out

def test_only_groups_have_admins(client):
    assert client.patch("/chats/1", json={"title": "x"}, headers=headers(1)).status_code == 400
    channel = client.post("/channels", json={"title": "News"}, headers=headers(1)).json()["id"]
    assert client.post(f"/chats/{channel}/members", json={"username": "bob"}, headers=headers(1)).status_code == 400

def test_everyone_hears_even_the_person_removed(client, group, sessions, monkeypatch):
    sent = []
    async def record(user_id, envelope):
        sent.append((user_id, envelope["action"]))
    monkeypatch.setattr(kafka_fanout_consumer.manager, "send_to_user", record)
    client.delete(f"/chats/{group}/members/2", headers=headers(1))
    with sessions() as db:
        event = db.query(models.OutboxEvent).order_by(models.OutboxEvent.id.desc()).first()
        event = {"kind": event.kind, "message_id": event.message_id, "chat_id": group, "sender_id": 1, "sent_at": event.sent_at, "payload": event.payload}
    client.portal.call(kafka_fanout_consumer.handle_event, event)
    assert sorted(sent) == [(1, "removed"), (2, "removed")]

def test_new_members_do_not_see_older_messages(client, group, sessions, cassandra):
    now = datetime.now(timezone.utc)
    for text, sent_at in (("before", now - timedelta(hours=1)), ("after", now + timedelta(seconds=5))):
        cassandra_db.insert_message(group, 1, text, uuid1(), sent_at)
    client.post(f"/chats/{group}/members", json={"username": "eve"}, headers=headers(1))
    history = client.get(f"/chats/{group}/messages", headers=headers(3)).json()
    assert [m["content"] for m in history] == ["after"] and history[0]["sent_at"].endswith("+00:00")
