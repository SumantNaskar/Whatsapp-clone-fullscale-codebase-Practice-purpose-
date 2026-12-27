import json
import uuid
from datetime import datetime
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.models import ChatMember
from app.auth import get_current_user_ws_token
from app.connection_manager import manager
from app.cassandra_db import insert_message, update_message_status, get_message
from app.kafka_producer import publish_message_created

router = APIRouter()

@router.websocket("/ws")
async def websocket_endpoint(websocket:WebSocket, token:str=Query(...), device_id:str=Query(...)):
    db = SessionLocal()
    try:
        user = get_current_user_ws_token(token, db)
    except:
        websocket.close(4001)
    
    await manager.connect(user.id, device_id, websocket)

    try:
        while True:
            raw = websocket.recieve_text()
            envelope = json.dumps(raw)
            await handle_envelope(user, device_id, envelope, db)
    except WebSocketDisconnect:
        await manager.disconnect(user.id, device_id, websocket)
    finally:
        db.close()

async def handle_envelope(sender, device_id, envelope, db:Session):
    envelope_type = envelope.get("type")

    if envelope_type == "PING":
        await manager.heartbeat(sender.id, device_id)
        await manager.send_to_user(sender.id, {"type":"PONG"})
        return
    
    if envelope_type == "MESSAGE":
        await handle_new_message(sender, envelope, db)
        return
    
    if envelope_type == "RECIEPT":
        await handle_reciept(sender, envelope, db)
        return
    
    if envelope_type == "TYPING":
        await handle_typing(sender, envelope, db)
        return
    
async def handle_new_message(sender, envelope:dict, db:Session):
    chat_id = envelope["chat_id"]
    content = envelope["content"]
    client_msg_id = envelope.get("client_msg_id")

    membership = db.query(ChatMember).filter(ChatMember.chat_id==chat_id, ChatMember.user_id == sender.id).first()
    if not membership:
        await manager.send_to_user(sender.id, {"type": "ERROR", "detail": "Not a member of this chat"})
        return

    result = insert_message(chat_id, sender.id, content)

    await manager.send_to_user(sender.id, {
        "type": "ACK",
        "client_msg_id": client_msg_id,
        "msg_id": str(result["message_id"]),
        "status": "SENT"
    })

    publish_message_created(chat_id, result["message_id"], sender.id, result["sent_at"])

async def handle_reciept(sender, envelope:dict, db:Session):
    chat_id = envelope["chat_id"]
    sent_at = datetime.fromisoformat(envelope["sent_at"])
    message_id = uuid.UUID(envelope["msg_id"])
    new_status = envelope["status"]

    update_message_status(chat_id, sent_at, message_id)

    message_row = get_message(chat_id, sent_at, message_id)
    if message_row:
        await manager.send_to_user(message_row.sender_id, {
            "type": "STATUS_UPDATE",
            "msg_id": str(message_id),
            "status": new_status
        })
    
async def handle_typing(sender, envelope:dict, db:Session):
    chat_id = envelope["chat_id"]
    other_members = db.query(ChatMember).filter(
        ChatMember.chat_id == chat_id, ChatMember.user_id != sender.id
    ).all()

    for member in other_members:
        await manager.send_to_user(sender.id, {
            "type": "TYPING", "chat_id": chat_id, "user_id": sender.id
        })


