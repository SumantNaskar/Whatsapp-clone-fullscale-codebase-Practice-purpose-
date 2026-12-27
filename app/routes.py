from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from pydantic import BaseModel, Field
from typing import Literal
from datetime import datetime, timezone
import base64
import uuid

from app.database import get_db
from app.models import Block, User, Chat, ChatMember, Channel, ChannelSubscriber, DeviceKey, PushToken
from app.schemas import UserCreate, UserLogin, ChatCreate, ChannelCreate, Token, ChatOut
from app.auth import hash_password, verify_password, create_access_token, get_current_user
from app.blocking import blocks_by_viewer, either_blocked, for_viewer, who_blocked
from app.connection_manager import manager
from app.cassandra_db import get_chat_history as cassandra_get_history, get_message
from app.receipts import message_info, show_receipts
from app.events import show_messages, utc
from app.media import generate_upload_url, generate_download_url, ensure_bucket_exists
from app.outbox import add_event

router = APIRouter()

@router.post("/auth/register", response_model=Token, status_code=201)
def register(payload:UserCreate, db:Session=Depends(get_db)):
    existing = db.query(User).filter(User.username == payload.username).first()
    if existing:
        raise HTTPException(status_code=409, detail="Username taken")
    user = User(username=payload.username, password_hash=hash_password(payload.password))
    db.add(user)
    try:
        db.commit()
    except IntegrityError:
        # Someone else took the name between the check above and this commit
        db.rollback()
        raise HTTPException(status_code=409, detail="Username taken")
    db.refresh(user)
    token = create_access_token(user.id, user.username)
    return Token(access_token=token, user_id=user.id, username=user.username)

@router.post("/auth/login", response_model=Token)
def login(payload:UserLogin, db:Session=Depends(get_db)):
    user = db.query(User).filter(User.username==payload.username).first()
    if not user or not verify_password(plain_password=payload.password, hashed_password=user.password_hash):
        raise HTTPException(status_code=401, detail="Invalid username or password")
    token = create_access_token(user_id=user.id, username=payload.username)
    return Token(access_token=token, user_id=user.id, username=user.username)

@router.post("/chats", response_model=ChatOut, status_code=201)
def create_chat(payload:ChatCreate, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    members = db.query(User).filter(User.username.in_(payload.member_usernames)).all()
    found = {m.username for m in members}
    missing = set(payload.member_usernames) - found
    if missing:
        raise HTTPException(status_code=404, detail="Members missing")
    if payload.is_group and not payload.title:
        raise HTTPException(status_code=400, detail="Group needs title")
    others = {m.id for m in members} - {current_user.id}
    # Nobody can be pulled into a chat by someone they blocked
    if who_blocked(db, current_user.id, others) or (not payload.is_group and either_blocked(db, current_user.id, others)):
        raise HTTPException(status_code=403, detail="You can't start a chat with this person")
    
    chat = Chat(is_group=payload.is_group, title=payload.title)
    db.add(chat)
    db.flush()

    for user_id in {current_user.id} | {m.id for m in members}:
        # In a chat between two people nobody is in charge
        role = "admin" if payload.is_group and user_id == current_user.id else "member"
        db.add(ChatMember(chat_id=chat.id, user_id=user_id, role=role))
    if payload.is_group:
        add_event(db, chat.id, current_user.id, "GROUP", {"action": "created", "title": payload.title})
    db.commit()
    db.refresh(chat)
    return chat

@router.get("/chats", response_model=list[ChatOut])
def list_my_chats(current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    return (
        db.query(Chat)
        .join(ChatMember, Chat.id == ChatMember.chat_id)
        .filter(ChatMember.user_id == current_user.id)
        .all()
    )

@router.post("/channels", response_model=ChatOut, status_code=201)
def create_channel(payload:ChannelCreate, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    chat = Chat(is_group=True, title=payload.title)
    db.add(chat)
    db.flush()
    db.add(Channel(chat_id=chat.id, owner_id=current_user.id))
    db.add(ChatMember(chat_id=chat.id, user_id=current_user.id))
    db.commit()
    db.refresh(chat)
    return chat

@router.get("/channels", response_model=list[ChatOut])
def list_subscribed_channels(current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    return (
        db.query(Chat)
        .join(ChannelSubscriber, Chat.id == ChannelSubscriber.chat_id)
        .filter(ChannelSubscriber.user_id == current_user.id)
        .all()
    )

@router.put("/channels/{chat_id}/subscription")
def subscribe(chat_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    channel = db.get(Channel, chat_id)
    if not channel:
        raise HTTPException(status_code=404, detail="No such channel")
    if channel.owner_id == current_user.id:
        raise HTTPException(status_code=400, detail="You own this channel")
    db.add(ChannelSubscriber(chat_id=chat_id, user_id=current_user.id))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()  # Already subscribed, which is what they asked for
    return {"status": "subscribed"}

@router.delete("/channels/{chat_id}/subscription")
def unsubscribe(chat_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    db.query(ChannelSubscriber).filter(
        ChannelSubscriber.chat_id == chat_id, ChannelSubscriber.user_id == current_user.id
    ).delete()
    db.commit()
    return {"status": "unsubscribed"}

def readable_since(db:Session, chat_id:int, user:User):
    """From when on this user may read this chat. None means from the beginning."""
    membership = db.query(ChatMember).filter(ChatMember.chat_id == chat_id, ChatMember.user_id == user.id).first()
    if membership:
        # What a group said before you joined wasn't said to you
        return membership.created_at
    if db.get(ChannelSubscriber, (chat_id, user.id)):
        return None
    raise HTTPException(status_code=403, detail="Not a member of this chat")

def find_readable(db:Session, chat_id:int, message_id:uuid.UUID, sent_at:datetime, user:User):
    since = readable_since(db, chat_id, user)
    row = get_message(chat_id, message_id, sent_at)
    if row is None or (since and utc(row.sent_at) < utc(since)):
        raise HTTPException(status_code=404, detail="No such message")
    return row

@router.get("/chats/{chat_id}/messages")
def get_chat_history(chat_id:int, limit:int=Query(50, ge=1, le=200),
                     before:datetime=None, before_id:uuid.UUID=None,
                     current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    """One page, oldest first. For the page before it, pass the first message's sent_at and message_id
    as before and before_id. An empty page means there is nothing older."""
    if before_id is not None and before is None:
        raise HTTPException(status_code=400, detail="before_id needs before")
    since = readable_since(db, chat_id, current_user)
    rows = cassandra_get_history(chat_id, limit=limit, since=since, before=before, before_id=before_id)
    messages = show_messages(chat_id, rows)
    blocks = blocks_by_viewer(db, [current_user.id]).get(current_user.id, {})
    return [for_viewer(messages[r.message_id], blocks) for r in reversed(rows)]

@router.get("/chats/{chat_id}/messages/{message_id}")
def get_one_message(chat_id:int, message_id:uuid.UUID, sent_at:datetime,
                    current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    """For showing the original of a reply that is further back than the app has loaded."""
    row = find_readable(db, chat_id, message_id, sent_at, current_user)
    blocks = blocks_by_viewer(db, [current_user.id]).get(current_user.id, {})
    return for_viewer(show_messages(chat_id, [row])[message_id], blocks)

def members_since(db:Session, chat_id:int, user:User):
    """When each member joined. Channels have no receipts, so their subscribers are refused."""
    joined = {m.user_id: m.created_at for m in db.query(ChatMember).filter(ChatMember.chat_id == chat_id)}
    if user.id not in joined:
        raise HTTPException(status_code=403, detail="Not a member of this chat")
    return joined

@router.get("/chats/{chat_id}/receipts")
def get_chat_receipts(chat_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    """How far each member has got. Members who haven't received anything yet are missing."""
    return show_receipts(chat_id, members_since(db, chat_id, current_user))

@router.get("/chats/{chat_id}/messages/{message_id}/receipts")
def get_message_receipts(chat_id:int, message_id:uuid.UUID, sent_at:datetime,
                         current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    """Who has read one message, who has only received it, and who is still waiting for it."""
    joined = members_since(db, chat_id, current_user)
    return message_info(find_readable(db, chat_id, message_id, sent_at, current_user), joined)

@router.put("/users/{user_id}/block")
def block(user_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    if user_id == current_user.id:
        raise HTTPException(status_code=400, detail="You can't block yourself")
    if not db.get(User, user_id):
        raise HTTPException(status_code=404, detail="No such user")
    # Stamped by the gateway, like messages, because the two are compared
    db.add(Block(blocker_id=current_user.id, blocked_id=user_id, created_at=datetime.now(timezone.utc)))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()  # Already blocked. The first time counts
    return {"user_id": user_id, "blocked": True}

@router.delete("/users/{user_id}/block")
def unblock(user_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    db.query(Block).filter(Block.blocker_id == current_user.id, Block.blocked_id == user_id).delete()
    db.commit()
    return {"user_id": user_id, "blocked": False}

@router.get("/me/blocks")
def list_blocks(current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    rows = db.query(Block, User.username).join(User, User.id == Block.blocked_id).filter(
        Block.blocker_id == current_user.id).order_by(Block.created_at)
    return [{"user_id": b.blocked_id, "username": name, "since": utc(b.created_at)} for b, name in rows]

def is_blocked_by(user_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    return bool(who_blocked(db, current_user.id, [user_id]))

@router.get("/users/{user_id}/presence")
async def get_presence(user_id:int, blocked:bool=Depends(is_blocked_by)):
    if blocked:
        # The same answer as for someone who has never connected
        return {"user_id": user_id, "online": False, "last_seen": None}
    online = await manager.is_online(user_id)
    last_seen = await manager.get_last_seen(user_id)
    return {"user_id":user_id, "online":online, "last_seen":last_seen}

class DeviceKeyRegister(BaseModel):
    device_id:str = Field(max_length=64)
    public_key:str

@router.post("/devices/keys")
def register_device_key_route(payload:DeviceKeyRegister, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    try:
        key_bytes = base64.b64decode(payload.public_key, validate=True)
    except ValueError:
        raise HTTPException(status_code=400, detail="public_key is not valid base64")
    # Replace, don't add: otherwise a device that changes its key would keep serving the old one
    record = db.query(DeviceKey).filter(
        DeviceKey.user_id == current_user.id, DeviceKey.device_id == payload.device_id
    ).first()
    if record:
        record.identity_device_key = key_bytes
    else:
        db.add(DeviceKey(user_id=current_user.id, device_id=payload.device_id, identity_device_key=key_bytes))
    db.commit()
    return {"status": "registered"}

@router.get("/users/{user_id}/devices/{device_id}/key")
def get_device_key_route(user_id:int, device_id:str, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    record = db.query(DeviceKey).filter(DeviceKey.user_id == user_id, DeviceKey.device_id == device_id).first()
    if not record:
        raise HTTPException(status_code=404, detail="No key registered for this device")
    return {"public_key_b64": base64.b64encode(record.identity_device_key).decode("ascii")}

class PushTokenRegister(BaseModel):
    device_id:str = Field(max_length=64)
    platform:Literal["ios", "android"]
    push_token:str = Field(max_length=512)

@router.post("/device/push-token")
def register_push_token(payload:PushTokenRegister, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    # One token per device, or the user would get every notification twice
    record = db.query(PushToken).filter(
        PushToken.user_id == current_user.id, PushToken.device_id == payload.device_id
    ).first()
    if record:
        record.platform = payload.platform
        record.push_token = payload.push_token
    else:
        db.add(PushToken(
            user_id=current_user.id, device_id=payload.device_id,
            platform=payload.platform, push_token=payload.push_token
        ))
    db.commit()
    return {"status": "registered"}

class UploadUrlRequest(BaseModel):
    # Storage serves a file as the type it was uploaded with, so "text/html" would host web pages
    content_type: Literal["image/jpeg", "image/png", "image/webp", "image/gif"]

@router.post("/media/upload-url")
def get_upload_url(payload:UploadUrlRequest, current_user:User=Depends(get_current_user)):
    try:
        ensure_bucket_exists()
    except (BotoCoreError, ClientError):
        raise HTTPException(status_code=503, detail="Photo storage is unavailable")
    object_key = str(current_user.id) + "/" + str(uuid.uuid4())
    return {
        "object_key": object_key,
        "upload_url": generate_upload_url(object_key, payload.content_type),
        "cdn_url": generate_download_url(object_key)
    }
