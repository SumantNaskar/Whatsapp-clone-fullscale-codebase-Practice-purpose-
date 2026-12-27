"""Concepts: checking at the time of effect, one rule on every path, not leaking who blocked whom."""
import asyncio
import pytest
from app import channel_fanout, kafka_fanout_consumer, models, offline_push_consumer, outbox
from tests.conftest import headers, ws_url
from tests.test_changes import relay, say
from tests.test_history import ago, ask, send

@pytest.fixture
def group(client):
    return client.post("/chats", json={"member_usernames": ["bob", "eve"], "is_group": True, "title": "T"},
                       headers=headers(1)).json()["id"]

def block(client, blocker, blocked):
    assert client.put(f"/users/{blocked}/block", headers=headers(blocker)).status_code == 200

def events(sessions, kind="MESSAGE"):
    with sessions() as db:
        return [{c: getattr(e, c) for c in ("kind", "chat_id", "message_id", "sender_id", "sent_at", "payload")}
                for e in db.query(models.OutboxEvent).filter_by(kind=kind).order_by(models.OutboxEvent.id)]

@pytest.fixture
def delivered(monkeypatch):
    sent = []
    async def record(user_id, envelope):
        sent.append((user_id, envelope))
    monkeypatch.setattr(kafka_fanout_consumer.manager, "send_to_user", record)
    return sent

def test_neither_side_can_send_in_a_direct_chat(client, sessions, cassandra):
    with client.websocket_connect(ws_url(1)) as alice, client.websocket_connect(ws_url(2)) as bob:
        ack = say(bob, type="MESSAGE", content="hi")
        relay(sessions)
        ref = {"msg_id": ack["msg_id"], "sent_at": ack["sent_at"]}
        block(client, 1, 2)
        errors = [say(s, type="MESSAGE", content="x")["detail"] for s in (alice, bob)]
        assert errors[0] == errors[1] == "You can't send messages in this chat"
        assert say(bob, type="EDIT", content="x", **ref)["type"] == "ERROR"
        assert say(bob, type="DELETE", **ref)["type"] == "ACK"
        client.delete("/users/2/block", headers=headers(1))
        assert say(bob, type="MESSAGE", content="hi again")["type"] == "ACK"

def test_a_message_accepted_just_before_the_block_took_effect_is_stopped_later(client, sessions, cassandra, delivered):
    """The gateway's check passed, then the block was saved, then the message."""
    block(client, 1, 2)
    send(sessions, "slipped through", sender_id=2)
    (event,) = events(sessions)
    client.portal.call(kafka_fanout_consumer.handle_event, event)
    assert delivered == []
    (message,) = client.get("/chats/1/messages", headers=headers(1)).json()
    assert message["hidden"] and message["content"] is None

def test_in_a_group_only_the_blockers_view_changes(client, sessions, cassandra, group, delivered):
    send(sessions, "before", chat_id=group, sender_id=2)
    block(client, 1, 2)
    send(sessions, "after", chat_id=group, sender_id=2)
    for event in events(sessions):  # the first one is delivered late, but was said before the block
        client.portal.call(kafka_fanout_consumer.handle_event, event)
    assert [(u, e["content"]) for u, e in sorted(delivered, key=lambda d: d[0])] == [(1, "before"), (3, "before"), (3, "after")]
    def history(user_id):
        return [m["content"] for m in client.get(f"/chats/{group}/messages", headers=headers(user_id)).json()]
    assert (history(1), history(3)) == (["before", None], ["before", "after"])
    with client.websocket_connect(ws_url(1)) as alice:
        missed, _ = ask(alice, {str(group): ago(minutes=1)})
    assert [e["content"] for e in missed if e["type"] == "MESSAGE"] == ["before"]

def test_an_old_message_cannot_be_edited_into_a_new_one(client, sessions, cassandra, group, delivered):
    send(sessions, "harmless", chat_id=group, sender_id=2)
    block(client, 1, 2)
    with client.websocket_connect(ws_url(2)) as bob:
        (event,) = events(sessions)
        ref = {"msg_id": str(event["message_id"]), "sent_at": event["sent_at"].isoformat()+"Z"}
        assert say(bob, type="EDIT", chat_id=group, content="abuse", **ref)["type"] == "ACK"
        relay(sessions)
        client.portal.call(kafka_fanout_consumer.handle_event, events(sessions, "EDIT")[0])
        assert sorted(u for u, _ in delivered) == [2, 3]
        assert client.get(f"/chats/{group}/messages", headers=headers(1)).json()[0]["hidden"]
        say(bob, type="DELETE", chat_id=group, **ref)
        relay(sessions)
        delivered.clear()
        client.portal.call(kafka_fanout_consumer.handle_event, events(sessions, "DELETE")[0])
        assert sorted(u for u, _ in delivered) == [1, 2, 3]

def test_reactions_of_a_blocked_person_are_hidden(client, sessions, cassandra, group):
    send(sessions, "hi", chat_id=group, sender_id=3)
    (event,) = events(sessions)
    with sessions() as db:
        outbox.enqueue(db, group, 2, "REACTION", {"msg_id": str(event["message_id"]), "emoji": "👎",
                                                  "msg_sent_at": event["sent_at"].isoformat()+"+00:00"})
    relay(sessions)
    block(client, 1, 2)
    url = f"/chats/{group}/messages"
    assert [client.get(url, headers=headers(u)).json()[0]["reactions"] for u in (1, 3)] == [{}, {"👎": [2]}]

def test_no_push_and_no_channel_post(client, sessions, cassandra, group, monkeypatch):
    channel = client.post("/channels", json={"title": "News"}, headers=headers(2)).json()["id"]
    for reader in (1, 3):
        client.put(f"/channels/{channel}/subscription", headers=headers(reader))
    block(client, 1, 2)
    told = []
    async def record(db, user_ids, *rest):
        told.append(sorted(user_ids))
    async def record_many(user_ids, envelope):
        told.append(sorted(user_ids))
    monkeypatch.setattr(offline_push_consumer, "notify_offline", record)
    monkeypatch.setattr(channel_fanout.manager, "send_to_many", record_many)
    send(sessions, "in the group", chat_id=group, sender_id=2)
    send(sessions, "in the channel", chat_id=channel, sender_id=2)
    in_group, in_channel = events(sessions)
    batch = {**in_channel, "after": 0, "until": None}
    asyncio.run(offline_push_consumer.handle_event(in_group))
    asyncio.run(offline_push_consumer.handle_batch(batch))
    asyncio.run(channel_fanout.handle_batch(batch))
    assert told == [[3], [3], [3]]

def test_typing_presence_and_being_added(client, group):
    block(client, 1, 2)
    with client.websocket_connect(ws_url(1)) as alice, client.websocket_connect(ws_url(3)) as eve, \
         client.websocket_connect(ws_url(2)) as bob:
        for chat_id in (group, 1):
            bob.send_json({"type": "TYPING", "chat_id": chat_id})
        assert eve.receive_json()["type"] == "TYPING"
        bob.send_json({"type": "PING"})
        bob.receive_json()
        alice.send_json({"type": "PING"})
        assert alice.receive_json()["type"] == "PONG"  # and no TYPING before it
        assert not client.get("/users/1/presence", headers=headers(2)).json()["online"]
        assert client.get("/users/1/presence", headers=headers(3)).json()["online"]
    def new_chat(user_id, name, **more):
        return client.post("/chats", json={"member_usernames": [name], **more}, headers=headers(user_id))
    assert new_chat(2, "alice").status_code == 403 and new_chat(1, "bob").status_code == 403
    assert new_chat(2, "alice", is_group=True, title="x").status_code == 403
    own = new_chat(2, "eve", is_group=True, title="x").json()["id"]
    assert client.post(f"/chats/{own}/members", json={"username": "alice"}, headers=headers(2)).status_code == 403

def test_the_list(client):
    for _ in range(2):
        block(client, 1, 2)
    assert [b["username"] for b in client.get("/me/blocks", headers=headers(1)).json()] == ["bob"]
    assert client.get("/me/blocks", headers=headers(2)).json() == []
    assert client.put("/users/1/block", headers=headers(1)).status_code == 400
    assert client.put("/users/99/block", headers=headers(1)).status_code == 404
