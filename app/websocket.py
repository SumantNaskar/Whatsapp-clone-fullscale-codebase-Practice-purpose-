"""The WebSocket gateway: one long-lived connection per device.

Database calls run in threads, because a blocking call here would freeze every other
connection on this process. Each call opens its own short session: a session held for the
life of the socket would use up the connection pool after a handful of users.
"""
import asyncio
from fastapi import APIRouter, HTTPException, WebSocket, WebSocketDisconnect, Query
from pydantic import ValidationError

from app.database import SessionLocal
from app.models import ChatMember
from app.auth import get_current_user_ws_token
from app.connection_manager import manager
from app.cassandra_db import update_message_status, get_message
from app.events import utc_iso
from app.outbox import enqueue, enqueue_message, find_waiting_message
from app.schemas import ClientEnvelope, DeleteIn, EditIn, MessageIn, PingIn, ReactionIn, ReceiptIn, SyncIn, TypingIn
from app.sync import catch_up

router = APIRouter()

def authenticate(token:str):
    with SessionLocal() as db:
        return get_current_user_ws_token(token, db).id

def get_member_ids(chat_id:int):
    with SessionLocal() as db:
        return {m.user_id for m in db.query(ChatMember).filter(ChatMember.chat_id == chat_id)}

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

@router.websocket("/ws")
async def websocket_endpoint(websocket:WebSocket, token:str=Query(...), device_id:str=Query(..., max_length=64)):
    try:
        user_id = await asyncio.to_thread(authenticate, token)
    except HTTPException:
        await websocket.close(4001)
        return

    try:
        await manager.connect(user_id, device_id, websocket)
        while True:
            raw = await websocket.receive_text()
            try:
                envelope = ClientEnvelope.validate_json(raw)
            except ValidationError:
                await send_error(websocket, "Malformed envelope")
                continue
            await handle_envelope(user_id, device_id, websocket, envelope)
    except WebSocketDisconnect:
        pass
    finally:
        # Runs on errors too, so a crashed connection doesn't leave the user online
        await manager.disconnect(user_id, device_id, websocket)

async def send_error(websocket:WebSocket, detail:str, envelope=None):
    # client_msg_id tells the client which of its messages was refused
    client_msg_id = getattr(envelope, "client_msg_id", None)
    await websocket.send_json({"type": "ERROR", "detail": detail, **({"client_msg_id": client_msg_id} if client_msg_id else {})})

async def handle_envelope(user_id:int, device_id:str, websocket:WebSocket, envelope):
    if isinstance(envelope, PingIn):
        await manager.heartbeat(user_id, device_id)
        await websocket.send_json({"type": "PONG"})
        return

    if isinstance(envelope, SyncIn):
        await catch_up(user_id, device_id, websocket, envelope.cursors)
        return

    # Being logged in isn't enough: every other envelope acts on a chat, so check membership
    member_ids = await asyncio.to_thread(get_member_ids, envelope.chat_id)
    if user_id not in member_ids:
        await send_error(websocket, "Not a member of this chat", envelope)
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
    # Only sent once it's committed. No ACK means the client should send it again
    await websocket.send_json({
        "type": "ACK",
        "client_msg_id": envelope.client_msg_id,
        "msg_id": str(result["message_id"]),
        "sent_at": result["sent_at"].isoformat(),
        "status": "SENT"
    })

async def handle_receipt(user_id:int, envelope:ReceiptIn):
    # Read first: a Cassandra UPDATE creates the row if it doesn't exist
    message = await asyncio.to_thread(get_message, envelope.chat_id, envelope.msg_id, envelope.sent_at)
    if message is None or message.sender_id == user_id:
        return
    # Receipts can arrive out of order, and a late DELIVERED mustn't undo a READ
    if message.status == "READ":
        return

    await asyncio.to_thread(
        update_message_status, envelope.chat_id, envelope.msg_id, envelope.sent_at, envelope.status
    )
    await manager.send_to_user(message.sender_id, {
        "type": "STATUS_UPDATE",
        "msg_id": str(envelope.msg_id),
        "status": envelope.status
    })

async def handle_typing(user_id:int, envelope:TypingIn, member_ids:set):
    # Never stored: a lost typing notice doesn't matter
    for member_id in member_ids - {user_id}:
        await manager.send_to_user(member_id, {
            "type": "TYPING", "chat_id": envelope.chat_id, "user_id": user_id
        })
