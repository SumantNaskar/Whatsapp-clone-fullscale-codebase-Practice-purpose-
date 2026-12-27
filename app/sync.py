"""Sends a device everything it missed while it was away.

The device keeps the position of the last event it saw in each chat and sends them in SYNC. The server
doesn't track them: only the device knows what really arrived. From each position the server walks
forward through that chat's log.

The log says *that* a message changed, and the message itself is read as it is now. So a device that was
away while a message changed five times gets its final form.
"""
import asyncio
import json
from datetime import datetime, timedelta, timezone
from sqlalchemy.orm import Session

from app.cassandra_db import LOG_RETENTION, get_messages, read_log
from app.connection_manager import manager
from app.database import SessionLocal
from app.events import envelope, subject
from app.models import ChannelSubscriber, ChatMember

PAGE_SIZE = 200

# Events are stamped by the gateway that accepts them, so two that are accepted together can enter the log
# in the other order. A device that saw only the later one would then skip the earlier. Starting a little
# before its position closes that gap. The device ignores the repeats, by event_id
OVERLAP = timedelta(seconds=10)

def _utc(value:datetime):
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)

def readable_chats(db:Session, user_id:int):
    """Every chat and channel this user can read, and since when."""
    chats = {}
    for table in (ChatMember, ChannelSubscriber):
        for chat_id, joined in db.query(table.chat_id, table.created_at).filter(table.user_id == user_id):
            chats[chat_id] = _utc(joined)
    return chats

def _load_chats(user_id:int):
    with SessionLocal() as db:
        return readable_chats(db, user_id)

def _load_page(chat_id:int, start:datetime, after_id):
    """One page of envelopes, and the position to continue from, or None at the end."""
    log = read_log(chat_id, start, after_id, PAGE_SIZE)
    events = [{"kind": e.kind, "chat_id": chat_id, "message_id": e.event_id, "sender_id": e.sender_id,
               "sent_at": e.sent_at, "payload": json.loads(e.payload)} for e in log]
    keys = {subject(event) for event in events} - {None}
    rows = {row.message_id: row for row in get_messages(chat_id, list(keys))}

    envelopes = []
    for event in events:
        key = subject(event)
        row = rows.get(key[1]) if key else None
        if row is not None or key is None:
            envelopes.append(envelope(event, row))
    end = (log[-1].sent_at, log[-1].event_id) if len(log) == PAGE_SIZE else None
    return envelopes, end

async def catch_up(user_id:int, device_id:str, websocket, cursors:dict):
    chats = await asyncio.to_thread(_load_chats, user_id)
    oldest_kept = datetime.now(timezone.utc) - LOG_RETENTION
    reload = []

    for chat_id, joined in chats.items():
        cursor = cursors.get(chat_id)
        if cursor is None or _utc(cursor) < oldest_kept:
            # New to this device, or away for longer than the log goes back: it should load the history
            reload.append(chat_id)
            continue
        position = (max(_utc(cursor)-OVERLAP, joined), None)
        while position:
            envelopes, position = await asyncio.to_thread(_load_page, chat_id, *position)
            for item in envelopes:
                await websocket.send_json(item)
            # This can outlast the registration, and the client's PINGs wait behind it
            await manager.heartbeat(user_id, device_id)

    # Until this arrives, live events may be ahead of missed ones, so the device mustn't move its
    # positions forward. If the connection breaks before that, it asks again from the old ones
    await websocket.send_json({
        "type": "SYNC_DONE", "reload": reload, "left": [c for c in cursors if c not in chats]
    })
