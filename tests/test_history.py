"""Concepts: cursors, total order, catching up from a log, overlap instead of a gap."""
from datetime import datetime, timedelta, timezone
import pytest
from app import models, outbox, sync
from tests.conftest import headers, ws_url

def send(sessions, *texts, chat_id=1, sender_id=1):
    """Through the outbox and the relay, as in production. Returns the message ids."""
    ids = []
    with sessions() as db:
        for text in texts:
            ids.append(str(outbox.enqueue_message(db, chat_id, sender_id, text)["message_id"]))
        while outbox.relay_batch(db)[0]:
            pass
    return ids

def ask(socket, cursors):
    socket.send_json({"type": "SYNC", "cursors": cursors})
    received = []
    while True:
        envelope = socket.receive_json()
        if envelope["type"] == "SYNC_DONE":
            return received, envelope
        received.append(envelope)

def ago(**time):
    return (datetime.now(timezone.utc) - timedelta(**time)).isoformat()

def test_paging_back_visits_every_message_once(client, sessions, cassandra, monkeypatch):
    # The hard case: all in the same millisecond, so sent_at alone can't tell them apart
    moment = datetime.now(timezone.utc) + timedelta(seconds=1)
    class FrozenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return moment
    with monkeypatch.context() as frozen:
        frozen.setattr(outbox, "datetime", FrozenClock)
        ids = send(sessions, *[f"m{n}" for n in range(23)])
    seen, cursor = [], {}
    while True:
        page = client.get("/chats/1/messages", params={"limit": 5, **cursor}, headers=headers(2)).json()
        if not page:
            break
        seen = [m["message_id"] for m in page] + seen
        cursor = {"before": page[0]["sent_at"], "before_id": page[0]["message_id"]}
    assert sorted(seen) == sorted(ids) and len(seen) == 23

def test_before_id_needs_before(client):
    assert client.get("/chats/1/messages", params={"before_id": "0"*32}, headers=headers(1)).status_code == 400

@pytest.mark.parametrize("page_size", [1, 3, 200])
def test_catching_up_in_order_across_pages(client, sessions, cassandra, monkeypatch, page_size):
    monkeypatch.setattr(sync, "PAGE_SIZE", page_size)
    texts = [f"m{n}" for n in range(7)]
    send(sessions, *texts)
    with client.websocket_connect(ws_url(2)) as bob:
        received, done = ask(bob, {"1": ago(minutes=1)})
    assert [e["content"] for e in received] == texts and done == {"type": "SYNC_DONE", "reload": [], "left": []}

def test_only_newer_events_plus_the_overlap(client, sessions, cassandra, monkeypatch):
    now = datetime.now(timezone.utc)
    with sessions() as db:
        db.query(models.ChatMember).update({"created_at": now - timedelta(days=60)})
        db.commit()
    for text, seconds in (("old", 100), ("late to the log", 25), ("last seen", 20), ("new", 10)):
        event = models.OutboxEvent(message_id=outbox.uuid_from_time(now), chat_id=1, sender_id=1, kind="MESSAGE",
                                   content=text, sent_at=now-timedelta(seconds=seconds))
        outbox.store(event)
    with client.websocket_connect(ws_url(2)) as bob:
        received, _ = ask(bob, {"1": (now-timedelta(seconds=20)).isoformat()})
    assert [e["content"] for e in received] == ["late to the log", "last seen", "new"]

def test_chats_that_cannot_be_caught_up(client, sessions):
    with sessions() as db:
        db.query(models.ChatMember).update({"created_at": datetime.now(timezone.utc) - timedelta(days=60)})
        db.commit()
    with client.websocket_connect(ws_url(2)) as bob:
        assert ask(bob, {})[1]["reload"] == [1]                    # never seen by this device
        assert ask(bob, {"1": ago(days=31)})[1]["reload"] == [1]   # older than the log
        assert ask(bob, {"1": ago(minutes=1), "7": ago(minutes=1)})[1] == {"type": "SYNC_DONE", "reload": [], "left": [7]}

def test_group_changes_are_caught_up_too(client, sessions, cassandra):
    group = client.post("/chats", json={"member_usernames": ["bob"], "is_group": True, "title": "Team"}, headers=headers(1)).json()["id"]
    client.patch(f"/chats/{group}", json={"title": "Crew"}, headers=headers(1))
    send(sessions, "hi", chat_id=group)
    with client.websocket_connect(ws_url(2)) as bob:
        received, _ = ask(bob, {str(group): ago(minutes=1), "1": ago(minutes=1)})
    assert [(e["type"], e.get("title"), e.get("content")) for e in received if e.get("action") != "created"] == [
        ("GROUP_UPDATE", "Crew", None), ("MESSAGE", None, "hi")]
    assert len({e["event_id"] for e in received}) == len(received)

def test_a_channel_is_caught_up_but_strangers_get_nothing(client, sessions, cassandra):
    channel = client.post("/channels", json={"title": "News"}, headers=headers(1)).json()["id"]
    client.put(f"/channels/{channel}/subscription", headers=headers(2))
    send(sessions, "post", chat_id=channel)
    cursors = {str(channel): ago(minutes=1)}
    with client.websocket_connect(ws_url(2)) as bob, client.websocket_connect(ws_url(3)) as eve:
        assert [e["content"] for e in ask(bob, cursors)[0]] == ["post"]
        assert ask(eve, cursors) == ([], {"type": "SYNC_DONE", "reload": [], "left": [channel]})
