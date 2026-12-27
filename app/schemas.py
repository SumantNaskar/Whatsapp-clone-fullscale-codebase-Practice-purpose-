from pydantic import BaseModel as PydanticModel, Field, TypeAdapter, field_validator
from typing import Annotated, Literal, Optional, Union
from datetime import datetime
from uuid import UUID

# bcrypt only uses the first 72 bytes of its input
BCRYPT_MAX_BYTES = 72

class BaseModel(PydanticModel):
    """For everything a client sends. Postgres can't store the character NUL, so without this check one
    in a message ended the connection, and one in a name gave a 500."""
    @field_validator("*")
    @classmethod
    def no_nul(cls, value):
        for text in value if isinstance(value, list) else [value]:
            if isinstance(text, str) and "\0" in text:
                raise ValueError("Contains a NUL character")
        return value

class UserCreate(BaseModel):
    username: str = Field(min_length=3, max_length=50)
    password: str = Field(min_length=8, max_length=BCRYPT_MAX_BYTES)

    # max_length counts characters, but non-ASCII characters take several bytes
    @field_validator("password")
    @classmethod
    def password_fits_bcrypt(cls, value: str) -> str:
        if len(value.encode("utf-8")) > BCRYPT_MAX_BYTES:
            raise ValueError(f"Password must be at most {BCRYPT_MAX_BYTES} bytes")
        return value

# No length rules here: a wrong password should get a 401, not a validation error
class UserLogin(BaseModel):
    username: str
    password: str

class Token(BaseModel):
    access_token: str
    refresh_token: str
    token_type:str = "bearer"
    user_id: int
    username: str

class ChatCreate(BaseModel):
    member_usernames: list[str]
    is_group: bool = False
    title: Optional[str] = Field(default=None, max_length=100)

class ChatOut(BaseModel):
    id: int
    title: Optional[str]
    is_group: bool
    created_at: datetime

    model_config = {"from_attributes": True}

class ChannelCreate(BaseModel):
    title: str = Field(min_length=1, max_length=100)

# A status is one of three presets or a custom text, never both. With two optional fields, "busy" with a
# text and "custom" without one would also be possible, and every reader would have to handle them.

class PresetStatus(BaseModel):
    model_config = {"extra": "forbid"}
    kind: Literal["available", "busy", "do_not_disturb"]

class CustomStatus(BaseModel):
    model_config = {"extra": "forbid"}
    kind: Literal["custom"]
    text: str = Field(min_length=1, max_length=100)

Status = Annotated[Union[PresetStatus, CustomStatus], Field(discriminator="kind")]

class ProfileUpdate(BaseModel):
    """Only the fields that are sent change. null removes a name or photo."""
    display_name: Optional[str] = Field(default=None, min_length=1, max_length=50)
    photo_key: Optional[str] = Field(default=None, max_length=100)
    status: Status = None

class ProfileOut(BaseModel):
    user_id: int
    username: str
    display_name: Optional[str]
    photo_url: Optional[str]
    status: Status

# Everything a client may send over the WebSocket. The "type" field picks the model.

class AuthIn(BaseModel):
    """Must be the first message on a new connection. The answer is READY, or the connection closes with 4001."""
    type: Literal["AUTH"]
    token: str = Field(max_length=2000)
    device_id: str = Field(min_length=1, max_length=64)

FirstEnvelope = TypeAdapter(AuthIn)

class PingIn(BaseModel):
    type: Literal["PING"]

class SyncIn(BaseModel):
    """Sent after reconnecting: for each chat, the latest "at" this device has seen."""
    type: Literal["SYNC"]
    cursors: dict[int, datetime] = Field(max_length=5000)

class MessageRef(BaseModel):
    msg_id: UUID
    sent_at: datetime

class MessageIn(BaseModel):
    type: Literal["MESSAGE"]
    chat_id: int
    content: str = Field(min_length=1, max_length=4096)
    # Chosen by the client and reused when it retries, so a retry isn't stored twice
    client_msg_id: Optional[str] = Field(default=None, max_length=64)
    reply_to: Optional[MessageRef] = None

class AboutMessage(BaseModel):
    """Names an earlier message. Cassandra needs all three parts to find it."""
    chat_id: int
    msg_id: UUID
    sent_at: datetime
    client_msg_id: Optional[str] = Field(default=None, max_length=64)

class EditIn(AboutMessage):
    type: Literal["EDIT"]
    content: str = Field(min_length=1, max_length=4096)

class DeleteIn(AboutMessage):
    type: Literal["DELETE"]

class ReactionIn(AboutMessage):
    """A new reaction replaces the user's old one. null takes it back."""
    type: Literal["REACTION"]
    emoji: Optional[str] = Field(max_length=16)

    @field_validator("emoji")
    @classmethod
    def not_ordinary_text(cls, value):
        # Not a full emoji check, which needs Unicode's tables. It stops words from being used as reactions
        if value is not None and (value.isascii() or any(c.isspace() or c.isalpha() for c in value)):
            raise ValueError("Not an emoji")
        return value

class ReceiptIn(BaseModel):
    """Covers this message and every earlier one in the chat, so send it only once those have arrived too:
    after SYNC_DONE, and for the last message rather than for each."""
    type: Literal["RECEIPT"]
    chat_id: int
    msg_id: UUID
    sent_at: datetime
    status: Literal["DELIVERED", "READ"]

class TypingIn(BaseModel):
    type: Literal["TYPING"]
    chat_id: int

ClientEnvelope = TypeAdapter(
    Annotated[Union[PingIn, SyncIn, MessageIn, EditIn, DeleteIn, ReactionIn, ReceiptIn, TypingIn], Field(discriminator="type")]
)
