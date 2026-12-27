"""What each kind of event looks like to a client.

An event says that something in a chat changed. It travels gateway -> outbox -> Kafka with ids only, and
becomes an envelope here, at the last moment, from whatever the stores hold by then.
"""
from datetime import datetime, timezone
from uuid import UUID

from app.cassandra_db import get_message, get_reactions

# Events that change an earlier message
CHANGES = ("EDIT", "DELETE", "REACTION")

def utc(value:datetime):
    # Cassandra returns UTC times without saying so. A client would read them as its own local time
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)

def utc_iso(value:datetime):
    return utc(value).isoformat()

def message_fields(row, reactions=()):
    """A message as the API and the socket both show it."""
    by_emoji = {}
    if not row.deleted_at:
        for reaction in reactions:
            by_emoji.setdefault(reaction.emoji, []).append(reaction.user_id)
    return {
        "chat_id": row.chat_id,
        "message_id": str(row.message_id),
        "sender_id": row.sender_id,
        "content": None if row.deleted_at else row.content,
        "sent_at": utc_iso(row.sent_at),
        "edited_at": utc_iso(row.edited_at) if row.edited_at else None,
        "deleted": row.deleted_at is not None,
        "hidden": False,  # app/blocking.py decides this for each reader
        # Only a pointer. A quoted copy would survive when the original is edited or deleted
        "reply_to": {"msg_id": str(row.reply_to_id), "sent_at": utc_iso(row.reply_to_sent_at)} if row.reply_to_id else None,
        "reactions": by_emoji
    }

def show_messages(chat_id:int, rows:list):
    """These messages with their reactions, by message id."""
    reactions = {}
    for reaction in get_reactions(chat_id, [(row.sent_at, row.message_id) for row in rows]):
        reactions.setdefault(reaction.message_id, []).append(reaction)
    return {row.message_id: message_fields(row, reactions.get(row.message_id, ())) for row in rows}

def subject(event:dict):
    """The (sent_at, message_id) of the message an event is about, or None if it isn't about one."""
    if event["kind"] == "MESSAGE":
        return event["sent_at"], event["message_id"]
    if event["kind"] in CHANGES:
        return about(event["payload"])
    return None

def sent_since(event:dict, joined:datetime):
    """Whether the message an event is about was sent after someone joined. Their history starts there, and a
    new reaction to an older message, which carries its whole text, mustn't show it to them either."""
    key = subject(event)
    return key is None or joined is None or utc(key[0]) >= utc(joined)

def about(payload:dict):
    return datetime.fromisoformat(payload["msg_sent_at"]), UUID(payload["msg_id"])

def envelope(event:dict, message:dict=None):
    """Works for a live event and for one read back from the log. message is the one it's about.

    event_id lets a client ignore repeats. at is where the event stands in the chat's log: a client
    remembers the latest one per chat, and sends it back in SYNC after being away."""
    position = {"event_id": str(event["message_id"]), "at": utc_iso(event["sent_at"])}
    if event["kind"] == "MESSAGE":
        return {"type": "MESSAGE", **position, **message}
    if event["kind"] in CHANGES:
        # The whole message as it is now, not the difference. It doesn't matter which version a client had
        return {"type": "MESSAGE_UPDATED", **position, "by": event["sender_id"], "change": event["kind"], **message}
    return {"type": "GROUP_UPDATE", **position, "chat_id": event["chat_id"], "by": event["sender_id"], **event["payload"]}

def load_subject(event:dict):
    """The message an event is about, ready for envelope(). None if there isn't one."""
    if subject(event) is None:
        return None
    sent_at, message_id = subject(event)
    row = get_message(event["chat_id"], message_id, sent_at)
    if row is None:
        return None
    if event["kind"] == "MESSAGE":
        # Nobody has reacted yet, and this happens for every message, so save the extra read
        return message_fields(row)
    return show_messages(event["chat_id"], [row])[message_id]
