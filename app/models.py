from sqlalchemy import (
    Column, Integer, String, Boolean, DateTime, ForeignKey, Index, LargeBinary, Text, UniqueConstraint, Uuid, func
)
from sqlalchemy.orm import relationship
from app.database import Base 

class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    username = Column(String(50), unique=True, index=True, nullable=False)
    password_hash = Column(String(255), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())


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
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    chat = relationship("Chat", back_populates="members")
    user = relationship("User")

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
    created_at = Column(DateTime(timezone=True), server_default=func.now())

class OutboxEvent(Base):
    """A message that is accepted but may not have reached Cassandra and Kafka yet. See app/outbox.py."""
    __tablename__ = "outbox_events"

    id = Column(Integer, primary_key=True, autoincrement=True)
    message_id = Column(Uuid, unique=True, nullable=False)
    chat_id = Column(Integer, ForeignKey("chats.id"), nullable=False)
    sender_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    client_msg_id = Column(String(64), nullable=True)
    content = Column(Text, nullable=False)
    sent_at = Column(DateTime(timezone=True), nullable=False)
    published_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        # Lets the database, not a racy check in Python, reject a message the client sent twice
        UniqueConstraint("sender_id", "client_msg_id", name="uq_outbox_client_msg"),
        # The relay only ever looks for unpublished rows, so index just those
        Index("ix_outbox_pending", "id", postgresql_where=published_at.is_(None)),
    )
