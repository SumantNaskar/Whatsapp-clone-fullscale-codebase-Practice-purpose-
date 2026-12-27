"""Concepts: uniqueness by key design, references instead of copies, scoping a lookup to its chat."""
from datetime import datetime, timezone
from uuid import UUID
import pytest
from app import cassandra_db
from tests.conftest import headers
from tests.test_changes import alice, history, message, relay, say

def react(socket, message, emoji):
    return say(socket, type="REACTION", emoji=emoji, **message)

def test_one_reaction_per_person(client, alice, sessions, cassandra, message):
    react(alice, message, "👍")
    react(alice, message, "❤️")
    relay(sessions)
    assert history(client)[0]["reactions"] == {"❤️": [1]}
    now = datetime.now(timezone.utc)
    cassandra_db.set_reaction(1, UUID(message["msg_id"]), datetime.fromisoformat(message["sent_at"]), 2, "❤️", now)
    assert history(client)[0]["reactions"] == {"❤️": [1, 2]}
    react(alice, message, None)
    relay(sessions)
    assert history(client)[0]["reactions"] == {"❤️": [2]}

@pytest.mark.parametrize("emoji", ["", "ok", "très", "👍 👍", "👍"*17])
def test_words_are_not_reactions(alice, message, emoji):
    assert react(alice, message, emoji)["detail"] == "Malformed envelope"

def test_deleting_a_message_hides_its_reactions(client, alice, sessions, message):
    react(alice, message, "👍")
    say(alice, type="DELETE", **message)
    relay(sessions)
    assert history(client)[0]["reactions"] == {}
    assert "deleted" in react(alice, message, "👍")["detail"]

def test_a_reply_points_at_the_original(client, alice, sessions, message):
    reply = say(alice, type="MESSAGE", content="also", reply_to=message)
    say(alice, type="MESSAGE", content="and", reply_to={"msg_id": reply["msg_id"], "sent_at": reply["sent_at"]})  # not stored yet
    relay(sessions)
    first, second, third = history(client)
    assert first["reply_to"] is None
    assert second["reply_to"] == {"msg_id": first["message_id"], "sent_at": first["sent_at"]}
    assert third["reply_to"]["msg_id"] == second["message_id"]

    say(alice, type="DELETE", **message)
    relay(sessions)
    second = history(client)[1]
    assert second["content"] == "also" and second["reply_to"]["msg_id"] == message["msg_id"]
    params = {"sent_at": message["sent_at"]}
    original = client.get(f"/chats/1/messages/{message['msg_id']}", params=params, headers=headers(2)).json()
    assert original["deleted"] and original["content"] is None

def test_references_stay_inside_the_chat(client, alice, sessions, message):
    """Alice may read both chats. The reply would still carry a pointer that others in the chat can't follow."""
    other = client.post("/chats", json={"member_usernames": ["eve"]}, headers=headers(1)).json()["id"]
    alice.send_json({"type": "MESSAGE", "chat_id": other, "content": "x", "reply_to": message})
    assert "doesn't exist" in alice.receive_json()["detail"]
    params = {"sent_at": message["sent_at"]}
    assert client.get(f"/chats/{other}/messages/{message['msg_id']}", params=params, headers=headers(3)).status_code == 404
    assert client.get(f"/chats/1/messages/{message['msg_id']}", params=params, headers=headers(3)).status_code == 403
