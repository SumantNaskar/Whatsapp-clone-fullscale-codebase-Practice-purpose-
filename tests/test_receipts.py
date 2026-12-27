"""Concepts: watermarks, merging with max, last-write-wins on a logical clock, telling only who needs to know."""
import itertools
from datetime import datetime, timedelta, timezone
from uuid import uuid1
import pytest
from app import cassandra_db, models, receipts
from tests.conftest import headers, ws_url
from tests.test_history import ago, ask, send

def stored(cassandra):
    """The messages of chat 1, oldest first."""
    return cassandra_db.get_chat_history(1)[::-1]

def mark(user_id, message, status="READ"):
    return receipts.record_receipt(1, user_id, status, message.message_id, message.sent_at)

def test_any_order_and_any_repetition_give_the_same_marks(sessions, cassandra):
    send(sessions, "a", "b", "c")
    a, b, c = stored(cassandra)
    arrivals = [(a, "READ"), (c, "DELIVERED"), (b, "READ"), (b, "DELIVERED")]
    for order in itertools.permutations(arrivals + arrivals[:1]):
        cassandra.tables["receipts"].clear()
        for message, status in order:  # straight to the table, as if every check before it had raced
            cassandra_db.advance_receipt(1, 2, status, message.message_id, message.sent_at)
        (marks,) = cassandra_db.get_receipts(1)
        assert (marks.read_id, marks.delivered_id) == (b.message_id, c.message_id)

def test_everyone_whose_message_is_newly_covered_is_told(sessions, cassandra):
    send(sessions, "from alice", sender_id=1)
    send(sessions, "from eve", sender_id=3)
    send(sessions, "from alice again", sender_id=1)
    first, second, third = stored(cassandra)
    assert mark(2, first) == {1}
    assert mark(2, third) == {1, 3}
    assert mark(2, third) == mark(2, second) == set()  # nothing new

def test_unknown_messages_and_strangers_leave_no_marks(client, sessions, cassandra):
    send(sessions, "hi")
    (message,) = stored(cassandra)
    receipt = {"type": "RECEIPT", "chat_id": 1, "msg_id": str(message.message_id), "sent_at": ago(), "status": "READ"}
    with client.websocket_connect(ws_url(2)) as bob, client.websocket_connect(ws_url(3)) as eve:
        bob.send_json({**receipt, "msg_id": str(uuid1())})
        bob.send_json({"type": "PING"})
        bob.receive_json()
        eve.send_json(receipt)
        assert eve.receive_json()["detail"] == "Not a member of this chat"
    assert cassandra_db.get_receipts(1) == []

def test_message_info_leaves_out_the_sender_and_later_members(client, sessions, cassandra):
    group = client.post("/chats", json={"member_usernames": ["bob"], "is_group": True, "title": "T"}, headers=headers(1)).json()["id"]
    (message_id,) = send(sessions, "hi", chat_id=group)
    client.post(f"/chats/{group}/members", json={"username": "eve"}, headers=headers(1))
    with sessions() as db:  # SQLite's clock only has whole seconds, so make "later" certain
        db.query(models.ChatMember).filter_by(chat_id=group, user_id=3).update(
            {"created_at": datetime.now(timezone.utc) + timedelta(seconds=5)})
        db.commit()
    (message,) = cassandra_db.get_chat_history(group)
    url = f"/chats/{group}/messages/{message_id}/receipts"
    params = {"sent_at": message.sent_at.isoformat()+"Z"}
    assert client.get(url, params=params, headers=headers(1)).json() == {"read": [], "delivered": [], "waiting": [2]}
    receipts.record_receipt(group, 2, "DELIVERED", message.message_id, message.sent_at)
    assert client.get(url, params=params, headers=headers(1)).json() == {"read": [], "delivered": [2], "waiting": []}
    assert client.get(url, params=params, headers=headers(3)).status_code == 404  # sent before Eve joined

def test_chat_marks_and_sync(client, sessions, cassandra):
    send(sessions, "hi")
    (message,) = stored(cassandra)
    mark(2, message)
    marks = client.get("/chats/1/receipts", headers=headers(1)).json()
    upto = {"msg_id": str(message.message_id), "sent_at": marks[0]["read_upto"]["sent_at"]}
    assert marks == [{"user_id": 2, "delivered_upto": upto, "read_upto": upto}]
    assert client.get("/chats/1/receipts", headers=headers(3)).status_code == 403
    with client.websocket_connect(ws_url(1)) as alice:
        received, _ = ask(alice, {"1": ago(minutes=1)})
    assert received[-1] == {"type": "RECEIPTS", "chat_id": 1, "receipts": marks}
