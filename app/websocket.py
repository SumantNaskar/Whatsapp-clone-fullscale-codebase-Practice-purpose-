"""The WebSocket gateway: one long-lived connection per device.

Database calls run in threads, because a blocking call here would freeze every other
connection on this process. Each call opens its own short session: a session held for the
life of the socket would use up the connection pool after a handful of users.
"""
import asyncio
import time
from fastapi import APIRouter, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from app import metrics, tracing
from app.database import SessionLocal
from app.models import ChatMember
from app.auth import check_token, session_stands
from app.blocking import may_not_send, who_blocked
from app.connection_manager import manager
from app.cassandra_db import get_message
from app.events import utc_iso
from app.logs import fields, log
from app.outbox import enqueue, enqueue_message, find_waiting_message
from app.rate_limit import take
from app.receipts import record_receipt
from app.schemas import ClientEnvelope, DeleteIn, EditIn, FirstEnvelope, MessageIn, PingIn, ReactionIn, ReceiptIn, SyncIn, TypingIn
from app.sync import catch_up

router = APIRouter()

# How long a new connection may stay silent before it says who it is
AUTH_SECONDS = 10
# Catching up reads the log of every chat, so it counts as several messages
SYNC_COST = 5
# How long a socket can outlive its login if Redis loses the notice. PINGs keep the loop turning
SESSION_RECHECK_SECONDS = 300
# What becomes an event. PINGs, receipts and typing are many and short-lived
TRACED = (MessageIn, EditIn, DeleteIn, ReactionIn)

def authenticate(token:str):
    with SessionLocal() as db:
        login = check_token(token, db)
        return login.user.id, login.session_id

def still_logged_in(session_id):
    with SessionLocal() as db:
        return session_stands(session_id, db)

def look_up_chat(chat_id:int, user_id:int):
    """Who is in the chat, and whether a block stops this user from sending there."""
    with SessionLocal() as db:
        member_ids = {member for member, in db.query(ChatMember.user_id).filter(ChatMember.chat_id == chat_id)}
        return member_ids, user_id in member_ids and may_not_send(db, chat_id, user_id, member_ids)

def find_typing_audience(user_id:int, member_ids:set):
    with SessionLocal() as db:
        return member_ids - {user_id} - who_blocked(db, user_id, member_ids)

def save_message(user_id:int, envelope:MessageIn, reply_to:dict=None):
    with SessionLocal() as db:
        return enqueue_message(db, envelope.chat_id, user_id, envelope.content, envelope.client_msg_id, reply_to)

def find_message(chat_id:int, ref):
    """Look in Cassandra, then in the outbox: someone who edits a message right after sending it must find it.
    Searching by chat as well means that nobody can reach a message in a chat they aren't in."""
    message = get_message(chat_id, ref.msg_id, ref.sent_at)
    if message is None:
        with SessionLocal() as db:
            message = find_waiting_message(db, chat_id, ref.msg_id)
    if message is None or getattr(message, "deleted_at", None):
        return None
    return message

def reference(message):
    # The stored sent_at, not the client's: it's part of the key, so it has to be exact
    return {"msg_id": str(message.message_id), "msg_sent_at": utc_iso(message.sent_at)}

def save_change(user_id:int, envelope, message):
    payload = reference(message)
    if isinstance(envelope, ReactionIn):
        payload["emoji"] = envelope.emoji
    with SessionLocal() as db:
        return enqueue(db, envelope.chat_id, user_id, envelope.type, payload,
                       content=getattr(envelope, "content", ""), client_msg_id=envelope.client_msg_id)

async def receive_envelope(websocket:WebSocket, model):
    """The next message, or None if it isn't valid. Only a closed connection raises."""
    message = await websocket.receive()
    if message["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(message.get("code", 1005))
    try:
        return model.validate_json(message.get("text") or "")  # a binary message has no text
    except ValidationError:
        return None

async def log_in(websocket:WebSocket):
    """The first message must be AUTH. Returns (user_id, session_id, device_id), or None.

    The token isn't in the URL because URLs get written down: in server and proxy logs, in monitoring,
    in browser histories. The price is that strangers now get a connection before we know who they are,
    so they don't get it for long."""
    try:
        async with asyncio.timeout(AUTH_SECONDS):
            envelope = await receive_envelope(websocket, FirstEnvelope)
        if envelope is None:
            return None
        return *await asyncio.to_thread(authenticate, envelope.token), envelope.device_id
    except (TimeoutError, HTTPException):
        return None

@router.websocket("/ws")
async def websocket_endpoint(websocket:WebSocket):
    await websocket.accept()
    try:
        login = await log_in(websocket)
    except WebSocketDisconnect:
        return
    if login is None:
        # One answer for every reason, so it doesn't help anybody who is guessing
        await websocket.close(4001)
        return

    user_id, session_id, device_id = login
    try:
        await manager.connect(user_id, device_id, websocket, session_id)
        # Ending a session tells every gateway to close its sockets. A logout between the check above and the
        # registration would have found nothing to close, so look once more now that this socket can be found.
        # The same check later covers a notice that got lost
        recheck_at = 0
        while True:
            if time.monotonic() >= recheck_at:
                if not await asyncio.to_thread(still_logged_in, session_id):
                    await websocket.close(4001)
                    return
                recheck_at = time.monotonic() + SESSION_RECHECK_SECONDS
            envelope = await receive_envelope(websocket, ClientEnvelope)
            if envelope is None:
                await send_error(websocket, "Malformed envelope")
                continue
            if isinstance(envelope, TRACED):
                with tracing.begin("receive "+envelope.type, user_id=user_id, chat_id=envelope.chat_id):
                    await handle_envelope(user_id, device_id, websocket, envelope)
            else:
                await handle_envelope(user_id, device_id, websocket, envelope)
    except WebSocketDisconnect:
        pass
    finally:
        # Runs on errors too, so a crashed connection doesn't leave the user online
        await manager.disconnect(user_id, device_id, websocket)

async def send_error(websocket:WebSocket, detail:str, envelope=None, **more):
    # client_msg_id tells the client which of its messages was refused
    client_msg_id = getattr(envelope, "client_msg_id", None)
    if client_msg_id:
        more["client_msg_id"] = client_msg_id
    await websocket.send_json({"type": "ERROR", "detail": detail, **more})

async def handle_envelope(user_id:int, device_id:str, websocket:WebSocket, envelope):
    if isinstance(envelope, PingIn):
        if await manager.heartbeat(user_id, device_id):
            await websocket.send_json({"type": "PONG"})
        return

    # Before any database work, which is what the limit is there to protect.
    # Receipts are free: a mark that isn't moved would show a message as unread for good
    if not isinstance(envelope, ReceiptIn):
        wait = await take(user_id, SYNC_COST if isinstance(envelope, SyncIn) else 1)
        if wait:
            metrics.rejected.labels("message").inc()
            if not isinstance(envelope, TypingIn):
                await send_error(websocket, "Too fast", envelope, retry_after_ms=wait)
            return

    if isinstance(envelope, SyncIn):
        await catch_up(user_id, device_id, websocket, envelope.cursors)
        return

    # Being logged in isn't enough: every other envelope acts on a chat, so check membership
    member_ids, blocked = await asyncio.to_thread(look_up_chat, envelope.chat_id, user_id)
    if user_id not in member_ids:
        await send_error(websocket, "Not a member of this chat", envelope)
        return
    # Taking back your own words is always allowed
    if blocked and not isinstance(envelope, DeleteIn):
        if not isinstance(envelope, (ReceiptIn, TypingIn)):
            # The same for both sides, so it doesn't say who blocked whom
            await send_error(websocket, "You can't send messages in this chat", envelope)
        return

    if isinstance(envelope, MessageIn):
        await handle_new_message(user_id, websocket, envelope)
    elif isinstance(envelope, (EditIn, DeleteIn, ReactionIn)):
        await handle_change(user_id, websocket, envelope)
    elif isinstance(envelope, ReceiptIn):
        await handle_receipt(user_id, envelope)
    elif isinstance(envelope, TypingIn):
        await handle_typing(user_id, envelope, member_ids)

async def handle_new_message(user_id:int, websocket:WebSocket, envelope:MessageIn):
    reply_to = None
    if envelope.reply_to:
        message = await asyncio.to_thread(find_message, envelope.chat_id, envelope.reply_to)
        if message is None:
            await send_error(websocket, "The message you're replying to doesn't exist", envelope)
            return
        reply_to = reference(message)
    result = await asyncio.to_thread(save_message, user_id, envelope, reply_to)
    await acknowledge(websocket, envelope, result)

async def handle_change(user_id:int, websocket:WebSocket, envelope):
    """Edit, delete or react. The relay makes the change, after everything that was accepted before it."""
    message = await asyncio.to_thread(find_message, envelope.chat_id, envelope)
    if message is None:
        await send_error(websocket, "This message doesn't exist or was deleted", envelope)
        return
    if message.sender_id != user_id and not isinstance(envelope, ReactionIn):
        await send_error(websocket, "You can only change your own messages", envelope)
        return
    result = await asyncio.to_thread(save_change, user_id, envelope, message)
    await acknowledge(websocket, envelope, result)

async def acknowledge(websocket:WebSocket, envelope, result:dict):
    log.info("Accepted", extra=fields(event_id=result["message_id"], kind=envelope.type, chat_id=envelope.chat_id))
    # Only sent once it's committed. No ACK means the client should send it again
    await websocket.send_json({
        "type": "ACK",
        "client_msg_id": envelope.client_msg_id,
        "msg_id": str(result["message_id"]),
        "sent_at": result["sent_at"].isoformat(),
        "status": "SENT"
    })

async def handle_receipt(user_id:int, envelope:ReceiptIn):
    authors = await asyncio.to_thread(
        record_receipt, envelope.chat_id, user_id, envelope.status, envelope.msg_id, envelope.sent_at
    )
    # Not stored as events: a missed one is made good by the next, or by the marks that SYNC sends
    for author_id in authors:
        await manager.send_to_user(author_id, {
            "type": "RECEIPT", "chat_id": envelope.chat_id, "user_id": user_id, "status": envelope.status,
            "upto": {"msg_id": str(envelope.msg_id), "sent_at": utc_iso(envelope.sent_at)}
        })

async def handle_typing(user_id:int, envelope:TypingIn, member_ids:set):
    # Never stored: a lost typing notice doesn't matter
    for member_id in await asyncio.to_thread(find_typing_audience, user_id, member_ids):
        await manager.send_to_user(member_id, {
            "type": "TYPING", "chat_id": envelope.chat_id, "user_id": user_id
        })
