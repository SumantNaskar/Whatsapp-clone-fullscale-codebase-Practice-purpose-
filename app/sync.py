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

from app.blocking import blocks_by_viewer, for_viewer, passes
from app.cassandra_db import LOG_RETENTION, get_messages, read_log
from app.connection_manager import manager
from app.database import SessionLocal
from app.events import envelope, sent_since, show_messages, subject, utc
from app.models import ChannelSubscriber, ChatMember
from app.receipts import show_receipts

PAGE_SIZE = 200

# Events are stamped by the gateway that accepts them, so two that are accepted together can enter the log
# in the other order. A device that saw only the later one would then skip the earlier. Starting a little
# before its position closes that gap. The device ignores the repeats, by event_id
OVERLAP = timedelta(seconds=10)

def readable_chats(db:Session, user_id:int):
    """Every chat and channel this user can read, as {chat_id: (joined, from when they may see messages)}."""
    chats = {}
    for table in (ChatMember, ChannelSubscriber):
        for chat_id, joined in db.query(table.chat_id, table.created_at).filter(table.user_id == user_id):
            # A channel's older posts are open to every subscriber
            chats[chat_id] = (utc(joined), utc(joined) if table is ChatMember else None)
    return chats

def _load_chats(user_id:int):
    with SessionLocal() as db:
        return readable_chats(db, user_id), blocks_by_viewer(db, [user_id]).get(user_id, {})

def _load_page(chat_id:int, visible_from, blocks:dict, start:datetime, after_id):
    """One page of envelopes, and the position to continue from, or None at the end."""
    log = read_log(chat_id, start, after_id, PAGE_SIZE)
    events = [{"kind": e.kind, "chat_id": chat_id, "message_id": e.event_id, "sender_id": e.sender_id,
               "sent_at": e.sent_at, "payload": json.loads(e.payload)} for e in log]
    keys = {subject(event) for event in events} - {None}
    messages = show_messages(chat_id, get_messages(chat_id, list(keys)))

    envelopes = []
    for event in events:
        key = subject(event)
        message = messages.get(key[1]) if key else None
        if (message is not None or key is None) and passes(event, blocks) and sent_since(event, visible_from):
            envelopes.append(envelope(event, for_viewer(message, blocks)))
    end = (log[-1].sent_at, log[-1].event_id) if len(log) == PAGE_SIZE else None
    return envelopes, end

def _load_receipts(chat_id:int):
    with SessionLocal() as db:
        members = {user_id for user_id, in db.query(ChatMember.user_id).filter(ChatMember.chat_id == chat_id)}
    return show_receipts(chat_id, members)

async def catch_up(user_id:int, device_id:str, websocket, cursors:dict):
    chats, blocks = await asyncio.to_thread(_load_chats, user_id)
    oldest_kept = datetime.now(timezone.utc) - LOG_RETENTION
    reload = []

    for chat_id, (joined, visible_from) in chats.items():
        cursor = cursors.get(chat_id)
        if cursor is None or utc(cursor) < oldest_kept:
            # New to this device, or away for longer than the log goes back: it should load the history
            reload.append(chat_id)
            continue
        position = (max(utc(cursor)-OVERLAP, joined), None)
        while position:
            envelopes, position = await asyncio.to_thread(_load_page, chat_id, visible_from, blocks, *position)
            for item in envelopes:
                await websocket.send_json(item)
            # This can outlast the registration, and the client's PINGs wait behind it
            if not await manager.heartbeat(user_id, device_id):
                return
        # Receipts aren't in the log. Only the latest marks matter, so they are simply sent again
        receipts = await asyncio.to_thread(_load_receipts, chat_id)
        if receipts:
            await websocket.send_json({"type": "RECEIPTS", "chat_id": chat_id, "receipts": receipts})

    # Until this arrives, live events may be ahead of missed ones, so the device mustn't move its
    # positions forward. If the connection breaks before that, it asks again from the old ones
    await websocket.send_json({
        "type": "SYNC_DONE", "reload": reload, "left": [c for c in cursors if c not in chats]
    })
