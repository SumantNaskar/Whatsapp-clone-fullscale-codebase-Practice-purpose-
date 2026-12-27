"""Group membership and admin roles.

The rule to protect: a group with members always has an admin. Two admins who leave at the same moment
could each see the other and both go, so every change here first locks the group's row and then looks.

A change and the event that announces it are committed together, so members can't be told about something
that didn't happen, or miss something that did.
"""
from fastapi import APIRouter, Depends, HTTPException
from pydantic import Field
from sqlalchemy.orm import Session
from typing import Literal

from app.auth import get_current_user
from app.blocking import who_blocked
from app.database import get_db
from app.events import utc
from app.models import Channel, Chat, ChatMember, User
from app.outbox import add_event
from app.schemas import BaseModel

router = APIRouter()

class MemberAdd(BaseModel):
    username: str

class GroupRename(BaseModel):
    title: str = Field(min_length=1, max_length=100)

class RoleChange(BaseModel):
    role: Literal["admin", "member"]

def find_member(db:Session, chat_id:int, user_id:int):
    return db.query(ChatMember).filter(ChatMember.chat_id == chat_id, ChatMember.user_id == user_id).first()

def lock_group(db:Session, chat_id:int, user:User, admin_only:bool=True):
    """Make other changes to this group wait until we commit. Returns the group, if the user may do this."""
    # key_share: messages refer to this row too, and they shouldn't have to wait
    chat = db.query(Chat).filter(Chat.id == chat_id).with_for_update(key_share=True).first()
    member = find_member(db, chat_id, user.id)
    if not chat or not member:
        # The same answer for both, so that strangers can't find out which groups exist
        raise HTTPException(status_code=404, detail="No such group")
    if not chat.is_group or db.get(Channel, chat_id):
        raise HTTPException(status_code=400, detail="This isn't a group")
    if admin_only and member.role != "admin":
        raise HTTPException(status_code=403, detail="Only an admin can do that")
    return chat

def has_admin(db:Session, chat_id:int):
    return db.query(ChatMember).filter(ChatMember.chat_id == chat_id, ChatMember.role == "admin").first() is not None

def announce(db:Session, chat_id:int, user:User, action:str, **details):
    add_event(db, chat_id, user.id, "GROUP", {"action": action, **details})

@router.get("/chats/{chat_id}/members")
def list_members(chat_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    if not find_member(db, chat_id, current_user.id):
        raise HTTPException(status_code=403, detail="Not a member of this chat")
    rows = db.query(ChatMember, User.username).join(User).filter(ChatMember.chat_id == chat_id).order_by(ChatMember.id)
    return [{"user_id": m.user_id, "username": username, "role": m.role, "joined_at": utc(m.created_at)} for m, username in rows]

@router.post("/chats/{chat_id}/members", status_code=201)
def add_member(chat_id:int, payload:MemberAdd, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    lock_group(db, chat_id, current_user)
    user = db.query(User).filter(User.username == payload.username).first()
    if not user:
        raise HTTPException(status_code=404, detail="No such user")
    if not find_member(db, chat_id, user.id):
        if who_blocked(db, current_user.id, [user.id]):
            raise HTTPException(status_code=403, detail="You can't add this person")
        db.add(ChatMember(chat_id=chat_id, user_id=user.id))
        announce(db, chat_id, current_user, "added", user_id=user.id)
        db.commit()
    return {"user_id": user.id}

@router.delete("/chats/{chat_id}/members/{user_id}")
def remove_member(chat_id:int, user_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    leaving = user_id == current_user.id
    lock_group(db, chat_id, current_user, admin_only=not leaving)
    member = find_member(db, chat_id, user_id)
    if not member:
        raise HTTPException(status_code=404, detail="Not in this group")
    db.delete(member)
    db.flush()
    announce(db, chat_id, current_user, "left" if leaving else "removed", user_id=user_id)

    if not has_admin(db, chat_id):
        # Somebody has to be able to run the group: the member who has been there longest
        heir = db.query(ChatMember).filter(ChatMember.chat_id == chat_id).order_by(ChatMember.id).first()
        if heir:
            heir.role = "admin"
            announce(db, chat_id, current_user, "role", user_id=heir.user_id, role="admin")
    db.commit()
    return {"status": "left" if leaving else "removed"}

@router.put("/chats/{chat_id}/members/{user_id}/role")
def change_role(chat_id:int, user_id:int, payload:RoleChange, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    lock_group(db, chat_id, current_user)
    member = find_member(db, chat_id, user_id)
    if not member:
        raise HTTPException(status_code=404, detail="Not in this group")
    if member.role != payload.role:
        member.role = payload.role
        db.flush()
        if not has_admin(db, chat_id):
            db.rollback()
            raise HTTPException(status_code=409, detail="A group needs at least one admin")
        announce(db, chat_id, current_user, "role", user_id=user_id, role=payload.role)
        db.commit()
    return {"user_id": user_id, "role": payload.role}

@router.patch("/chats/{chat_id}")
def rename_group(chat_id:int, payload:GroupRename, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    chat = lock_group(db, chat_id, current_user)
    chat.title = payload.title
    announce(db, chat_id, current_user, "renamed", title=payload.title)
    db.commit()
    return {"id": chat_id, "title": payload.title}
