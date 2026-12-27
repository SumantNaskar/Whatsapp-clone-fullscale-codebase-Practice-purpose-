"""Concepts: deriving a number instead of storing it, one request instead of one per chat, discovery."""
from datetime import datetime, timedelta, timezone
import pytest
from app import models, receipts
from tests.conftest import connect, headers
from tests.test_changes import relay, say

def overview(client, user_id):
    return {chat["id"]: chat for chat in client.get("/me/chats", headers=headers(user_id)).json()}

def talk(client, sessions, user_id, *texts, chat_id=1):
    with connect(client, user_id) as socket:
        acks = [say(socket, type="MESSAGE", chat_id=chat_id, content=text) for text in texts]
        relay(sessions)
    return acks

@pytest.fixture(autouse=True)
def joined_yesterday(sessions):
    # SQLite stamps with whole seconds, so members would seem to join after messages sent in the same second
    with sessions() as db:
        db.query(models.ChatMember).update({"created_at": datetime.now(timezone.utc) - timedelta(days=1)})
        db.commit()

def test_unread_follows_the_read_mark(client, sessions):
    first, second, third = talk(client, sessions, 1, "one", "two", "three")
    talk(client, sessions, 2, "my own doesn't count")
    assert overview(client, 2)[1]["unread"] == 3
    receipts.record_receipt(1, 2, "DELIVERED", *ids(third))
    assert overview(client, 2)[1]["unread"] == 3
    receipts.record_receipt(1, 2, "READ", *ids(second))
    chat = overview(client, 2)[1]
    assert chat["unread"] == 1 and chat["last_message"]["content"] == "my own doesn't count"
    assert chat["kind"] == "direct" and chat["other"]["username"] == "alice" and chat["can_post"]
    assert overview(client, 1)[1]["unread"] == 1

def ids(ack):
    from uuid import UUID
    return UUID(ack["msg_id"]), datetime.fromisoformat(ack["sent_at"])

def test_deleted_and_hidden_messages_are_not_unread(client, sessions):
    first, _ = talk(client, sessions, 1, "gone", "stays")
    with connect(client, 1) as alice:
        say(alice, type="DELETE", chat_id=1, msg_id=first["msg_id"], sent_at=first["sent_at"])
        relay(sessions)
    assert overview(client, 2)[1]["unread"] == 1
    with sessions() as db:
        db.add(models.Block(blocker_id=2, blocked_id=1, created_at=datetime.now(timezone.utc) - timedelta(minutes=1)))
        db.commit()
    chat = overview(client, 2)[1]
    assert chat["unread"] == 0 and chat["last_message"]["content"] is None and chat["last_message"]["hidden"]

def test_channels_can_be_found_and_appear_once_subscribed(client, sessions):
    news = client.post("/channels", json={"title": "100% News"}, headers=headers(1)).json()["id"]
    client.post("/channels", json={"title": "Sports"}, headers=headers(1))
    def browse(user_id, **params):
        return client.get("/channels/browse", params=params, headers=headers(user_id)).json()
    assert [c["title"] for c in browse(2)] == ["Sports", "100% News"]
    # % means "anything" to the database, but not to the person searching
    assert [c["title"] for c in browse(2, search="0% n")] == ["100% News"] and browse(2, search="%s") == []
    client.put(f"/channels/{news}/subscription", headers=headers(2))
    (found,) = browse(2, search="news")
    assert found == {"id": news, "title": "100% News", "owner": "alice", "subscribers": 1, "subscribed": True, "mine": False}
    assert browse(1, search="news")[0]["mine"]
    talk(client, sessions, 1, "a post", chat_id=news)
    chat = overview(client, 2)[news]
    assert (chat["kind"], chat["can_post"], chat["unread"], chat["last_message"]["content"]) == ("channel", False, None, "a post")
    assert overview(client, 1)[news]["can_post"] and news not in overview(client, 3)

def test_the_latest_active_chat_comes_first(client, sessions):
    group = client.post("/chats", json={"is_group": True, "title": "G", "member_usernames": ["bob"]}, headers=headers(1)).json()["id"]
    assert list(overview(client, 2)) == [group, 1]
    talk(client, sessions, 1, "hello")
    assert list(overview(client, 2)) == [1, group]
