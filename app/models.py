from sqlalchemy import (
    CheckConstraint, Column, Integer, String, Boolean, DateTime, ForeignKey, Index, JSON, LargeBinary, Text, UniqueConstraint, Uuid, func
)
from sqlalchemy.orm import relationship
from app.database import Base 

class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    username = Column(String(50), unique=True, index=True, nullable=False)
    password_hash = Column(String(255), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())


class LoginSession(Base):
    """One login on one device. Ending it makes all its tokens useless. See app/logins.py."""
    __tablename__ = "login_sessions"

    id = Column(Uuid, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    last_used_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    revoked_at = Column(DateTime(timezone=True), nullable=True)

class RefreshToken(Base):
    """Used ones are kept until they expire, because seeing one again means that it was stolen."""
    __tablename__ = "refresh_tokens"

    token_hash = Column(String(64), primary_key=True)
    session_id = Column(Uuid, ForeignKey("login_sessions.id"), index=True, nullable=False)
    expires_at = Column(DateTime(timezone=True), nullable=False)
    used_at = Column(DateTime(timezone=True), nullable=True)

class UserProfile(Base):
    """What a user shows about themselves. Created when they first change something."""
    __tablename__ = "user_profiles"

    user_id = Column(Integer, ForeignKey("users.id"), primary_key=True)
    display_name = Column(String(50), nullable=True)
    photo_key = Column(String(100), nullable=True)
    status_kind = Column(String(20), nullable=False, default="available", server_default="available")
    status_text = Column(String(100), nullable=True)

    __table_args__ = (
        # The API checks this too. The database has the last word, whoever writes to it
        CheckConstraint("status_kind IN ('available', 'busy', 'do_not_disturb', 'custom')", name="ck_status_kind"),
        CheckConstraint("(status_kind = 'custom') = (status_text IS NOT NULL)", name="ck_status_text"),
    )

class Block(Base):
    __tablename__ = "blocks"

    blocker_id = Column(Integer, ForeignKey("users.id"), primary_key=True)
    blocked_id = Column(Integer, ForeignKey("users.id"), primary_key=True, index=True)
    created_at = Column(DateTime(timezone=True), nullable=False)

class Chat(Base):
    __tablename__ = "chats"

    id = Column(Integer, primary_key=True, autoincrement=True)
    is_group = Column(Boolean, default=False, nullable=False)
    title = Column(String(100), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    members = relationship("ChatMember", back_populates="chat")

class ChatMember(Base):
    __tablename__ = "chat_members"

    id = Column(Integer, primary_key=True, autoincrement=True)
    chat_id = Column(Integer, ForeignKey("chats.id"), nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    role = Column(String(10), nullable=False, default="member", server_default="member")
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    chat = relationship("Chat", back_populates="members")
    user = relationship("User")

    # Nobody joins twice. It also finds a chat's members quickly, which happens for every message
    __table_args__ = (
        Index("uq_chat_member", "chat_id", "user_id", unique=True),
        # The other direction, for "which chats am I in?"
        Index("ix_chat_member_user", "user_id"),
    )

class Channel(Base):
    """A chat where only the owner posts. The owner is its only ChatMember, so every rule about
    who may send, and every outbox and history step, is the same as for an ordinary chat."""
    __tablename__ = "channels"

    chat_id = Column(Integer, ForeignKey("chats.id"), primary_key=True)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)

class ChannelSubscriber(Base):
    """Someone who reads a channel. Kept apart from ChatMember, which code loads all at once."""
    __tablename__ = "channel_subscribers"

    # In this order, the primary key also lists one channel's subscribers sorted by user_id,
    # which is how app/channel_fanout.py walks through them
    chat_id = Column(Integer, ForeignKey("channels.chat_id"), primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), primary_key=True, index=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

class DeviceKey(Base):
    __tablename__ = "device_keys"

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    device_id = Column(String(64), nullable=False)
    identity_device_key = Column(LargeBinary, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

class PushToken(Base):
    __tablename__ = "push_tokens"

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    device_id = Column(String(64), nullable=False)
    platform = Column(String(10), nullable=False)
    push_token = Column(String(512), nullable=False)
    session_id = Column(Uuid, index=True, nullable=True)  # The login that registered it, and ends with it
    created_at = Column(DateTime(timezone=True), server_default=func.now())

class OutboxEvent(Base):
    """Something that is accepted but may not have reached Cassandra and Kafka yet. See app/outbox.py."""
    __tablename__ = "outbox_events"

    id = Column(Integer, primary_key=True, autoincrement=True)
    message_id = Column(Uuid, unique=True, nullable=False)
    chat_id = Column(Integer, ForeignKey("chats.id"), nullable=False)
    sender_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    client_msg_id = Column(String(64), nullable=True)
    kind = Column(String(20), nullable=False, default="MESSAGE", server_default="MESSAGE")
    content = Column(Text, nullable=False, default="")
    payload = Column(JSON, nullable=True)
    target_id = Column(Uuid, nullable=True, index=True)  # The message that an edit or deletion is about
    traceparent = Column(String(55), nullable=True)  # The trace that this event belongs to. See app/tracing.py
    sent_at = Column(DateTime(timezone=True), nullable=False)
    published_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        # Lets the database, not a racy check in Python, reject a message the client sent twice
        UniqueConstraint("sender_id", "client_msg_id", name="uq_outbox_client_msg"),
        # The relay only ever looks for unpublished rows, so index just those
        Index("ix_outbox_pending", "id", postgresql_where=published_at.is_(None)),
    )
