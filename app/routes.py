from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from pydantic import BaseModel
import base64
import uuid

from app.database import get_db
from app.models import User, Chat, ChatMember, DeviceKey, PushToken
from app.schemas import UserCreate, ChatCreate, Token, ChatOut
from app.auth import hash_password, verify_password, create_access_token, get_current_user
from app.connection_manager import manager
from cassandra_db import get_chat_history as cassandra_get_history
from app.media import generate_upload_url, generate_download_url, ensure_bucket_exists

router = APIRouter()

@router.post("/auth/register", response_model=Token, status_code=201)
def register(payload:UserCreate, db:Session=Depends(get_db)):
    existing = db.query(User).filter(User.username == payload.username).first()
    if existing:
        raise HTTPException(status_code=409, detail="Username taken")
    user = User(username=payload.username, password_hash=hash_password(payload.password))
    db.add(user)
    db.commit()
    db.refresh(user)
    token = create_access_token(user.id, user.username)
    return Token(access_token=token, user_id=user.id, username=user.username)

@router.post("/auth/login", response_model=Token)
def login(payload:User, db:Session=Depends(get_db)):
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
        raise HTTPException(status_code=404, detail="Users not found:"+",".join(missing))
    if payload.is_group and not payload.title:
        raise HTTPException(status_code=400, detail="Group chat requires title")

    chat = Chat(is_group=payload.is_group, title=payload.title)
    db.add(chat)
    db.flush()

    for user_id in {current_user.id} | {m.id for m in members}:
        db.add(ChatMember(chat_id=chat.id, user_id=user_id))
    db.commit()
    db.refresh(chat)
    return chat

