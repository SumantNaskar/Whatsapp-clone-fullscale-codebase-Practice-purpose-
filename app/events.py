"""What each kind of event looks like to a client.

An event says that something in a chat changed. It travels gateway -> outbox -> Kafka with ids only, and
becomes an envelope here, at the last moment, from whatever the stores hold by then.
"""
from datetime import datetime, timezone
from uuid import UUID

def utc_iso(value):
    # Cassandra returns UTC times without saying so. A client would read them as its own local time
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.isoformat()

def message_fields(row):
    """A message as the API and the socket both show it."""
    return {
        "chat_id": row.chat_id,
        "message_id": str(row.message_id),
        "sender_id": row.sender_id,
        "content": None if row.deleted_at else row.content,
        "sent_at": utc_iso(row.sent_at),
        "edited_at": utc_iso(row.edited_at) if row.edited_at else None,
        "deleted": row.deleted_at is not None
    }

def subject(event:dict):
    """The (sent_at, message_id) of the message an event is about, or None if it isn't about one."""
    if event["kind"] == "MESSAGE":
        return event["sent_at"], event["message_id"]
    if event["kind"] in ("EDIT", "DELETE"):
        return about(event["payload"])
    return None

def about(payload:dict):
    return datetime.fromisoformat(payload["msg_sent_at"]), UUID(payload["msg_id"])

def envelope(event:dict, row=None):
    """Works for a live event and for one read back from the log. row is the message it's about.

    event_id lets a client ignore repeats. at is where the event stands in the chat's log: a client
    remembers the latest one per chat, and sends it back in SYNC after being away."""
    position = {"event_id": str(event["message_id"]), "at": utc_iso(event["sent_at"])}
    if event["kind"] == "MESSAGE":
        return {"type": "MESSAGE", **position, **message_fields(row)}
    if event["kind"] in ("EDIT", "DELETE"):
        # The whole message as it is now, not the difference. It doesn't matter which version a client had
        return {"type": "MESSAGE_UPDATED", **position, **message_fields(row)}
    return {"type": "GROUP_UPDATE", **position, "chat_id": event["chat_id"], "by": event["sender_id"], **event["payload"]}
