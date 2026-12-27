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
from app.outbox import enqueue_message
from app.schemas import ClientEnvelope, MessageIn, PingIn, ReceiptIn, SyncIn, TypingIn
from app.sync import catch_up

router = APIRouter()

def authenticate(token:str):
    with SessionLocal() as db:
        return get_current_user_ws_token(token, db).id

def get_member_ids(chat_id:int):
    with SessionLocal() as db:
        return {m.user_id for m in db.query(ChatMember).filter(ChatMember.chat_id == chat_id)}

def save_message(user_id:int, envelope:MessageIn):
    with SessionLocal() as db:
        return enqueue_message(db, envelope.chat_id, user_id, envelope.content, envelope.client_msg_id)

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

async def send_error(websocket:WebSocket, detail:str):
    await websocket.send_json({"type": "ERROR", "detail": detail})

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
        await send_error(websocket, "Not a member of this chat")
        return

    if isinstance(envelope, MessageIn):
        await handle_new_message(user_id, websocket, envelope)
    elif isinstance(envelope, ReceiptIn):
        await handle_receipt(user_id, envelope)
    elif isinstance(envelope, TypingIn):
        await handle_typing(user_id, envelope, member_ids)

async def handle_new_message(user_id:int, websocket:WebSocket, envelope:MessageIn):
    result = await asyncio.to_thread(save_message, user_id, envelope)

    # Only acknowledged once it's committed. No ACK means the client should send it again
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
