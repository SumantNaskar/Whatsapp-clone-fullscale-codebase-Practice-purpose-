"""What an app shows first: every chat with its latest message and how many are unread, and channels to discover.

The unread count isn't stored. A stored counter would have to be raised for every member of a group at every
message, and lowered in step with receipts from several devices, and any slip would stay wrong for ever. The
read mark is already there, so counting what comes after it can't disagree with it.
"""
from concurrent.futures import ThreadPoolExecutor
from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.auth import get_current_user
from app.blocking import blocks_by_viewer, for_viewer
from app.cassandra_db import get_chat_history, get_receipts, message_position
from app.database import get_db
from app.events import message_fields
from app.models import Channel, ChannelSubscriber, Chat, ChatMember, User, UserProfile

router = APIRouter()

# Nobody needs to know whether it's 300 or 301, and counting costs a read for each. Apps show "99+"
MAX_UNREAD = 100

# Cassandra answers many small questions at once faster than one after another
_readers = ThreadPoolExecutor(8, thread_name_prefix="overview")

def _latest_and_unread(chat_id:int, user_id:int, joined, blocks:dict):
    """joined is None for channels, which have no receipts: there the app counts for itself."""
    if joined is None:
        newest = get_chat_history(chat_id, 1)
        return newest[0] if newest else None, None
    receipt = next(iter(get_receipts(chat_id, user_id)), None)
    read_id = receipt and receipt.read_id
    newest = get_chat_history(chat_id, 1, joined)
    # From the mark's own time, inclusive: another message may have the same millisecond
    rows = get_chat_history(chat_id, MAX_UNREAD, max(joined, receipt.read_sent_at.replace(tzinfo=joined.tzinfo)) if read_id else joined)
    after = message_position(read_id) if read_id else -1
    unread = sum(
        row.sender_id != user_id and not row.deleted_at and message_position(row.message_id) > after
        and not for_viewer(message_fields(row), blocks)["hidden"] for row in rows)
    return newest[0] if newest else None, unread

@router.get("/me/chats")
def list_everything(current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    """Chats, groups, and channels this user owns or reads, the most recently active first."""
    me = current_user.id
    mine = {m.chat_id: m for m in db.query(ChatMember).filter(ChatMember.user_id == me)}
    subscribed = set(db.scalars(select(ChannelSubscriber.chat_id).where(ChannelSubscriber.user_id == me)))
    ids = [*mine, *subscribed]
    channels = set(db.scalars(select(Channel.chat_id).where(Channel.chat_id.in_(ids))))
    chats = db.query(Chat).filter(Chat.id.in_(ids)).all()

    # A chat between two people has no title. It is called after the other one
    direct = [chat.id for chat in chats if not chat.is_group]
    others = {chat_id: {"user_id": user_id, "username": username, "display_name": display_name}
              for chat_id, user_id, username, display_name in
              db.query(ChatMember.chat_id, User.id, User.username, UserProfile.display_name)
              .select_from(ChatMember).join(User, User.id == ChatMember.user_id)
              .outerjoin(UserProfile, UserProfile.user_id == User.id)
              .filter(ChatMember.chat_id.in_(direct), ChatMember.user_id != me)}
    blocks = blocks_by_viewer(db, [me]).get(me, {})

    waiting = [(chat, _readers.submit(_latest_and_unread, chat.id, me, mine[chat.id].created_at if chat.id in mine else None, blocks))
               for chat in chats]
    result = []
    for chat, future in waiting:
        last, unread = future.result()
        membership = mine.get(chat.id)
        result.append({
            "id": chat.id, "title": chat.title, "created_at": chat.created_at, "other": others.get(chat.id),
            "kind": "channel" if chat.id in channels else "group" if chat.is_group else "direct",
            "role": membership.role if membership else None, "can_post": membership is not None,
            "last_message": for_viewer(message_fields(last), blocks) if last else None, "unread": unread
        })
    def last_active(chat):
        return chat["last_message"]["sent_at"] if chat["last_message"] else chat["created_at"].isoformat(), chat["id"]
    return sorted(result, key=last_active, reverse=True)

@router.get("/channels/browse")
def browse_channels(search:str=Query("", max_length=100), limit:int=Query(30, ge=1, le=100),
                    current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    """Channels anybody can subscribe to, the newest first."""
    subscribers = (select(func.count()).where(ChannelSubscriber.chat_id == Channel.chat_id)
                   .correlate(Channel).scalar_subquery())
    query = (db.query(Chat, Channel.owner_id, User.username, subscribers)
             .join(Channel, Channel.chat_id == Chat.id).join(User, User.id == Channel.owner_id))
    if search and "\0" not in search:
        query = query.filter(Chat.title.icontains(search, autoescape=True))
    found = query.order_by(Chat.id.desc()).limit(limit).all()
    subscribed = set(db.scalars(select(ChannelSubscriber.chat_id).where(
        ChannelSubscriber.user_id == current_user.id, ChannelSubscriber.chat_id.in_([chat.id for chat, *_ in found]))))
    return [{"id": chat.id, "title": chat.title, "owner": owner, "subscribers": count,
             "subscribed": chat.id in subscribed, "mine": owner_id == current_user.id}
            for chat, owner_id, owner, count in found]
