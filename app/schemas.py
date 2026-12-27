from pydantic import BaseModel, Field, TypeAdapter, field_validator
from typing import Annotated, Literal, Optional, Union
from datetime import datetime
from uuid import UUID

# bcrypt only uses the first 72 bytes of its input
BCRYPT_MAX_BYTES = 72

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

# Everything a client may send over the WebSocket. The "type" field picks the model.

class PingIn(BaseModel):
    type: Literal["PING"]

class MessageIn(BaseModel):
    type: Literal["MESSAGE"]
    chat_id: int
    content: str = Field(min_length=1, max_length=4096)
    # Chosen by the client and reused when it retries, so a retry isn't stored twice
    client_msg_id: Optional[str] = Field(default=None, max_length=64)

class ReceiptIn(BaseModel):
    type: Literal["RECEIPT"]
    chat_id: int
    msg_id: UUID
    sent_at: datetime
    status: Literal["DELIVERED", "READ"]

class TypingIn(BaseModel):
    type: Literal["TYPING"]
    chat_id: int

ClientEnvelope = TypeAdapter(
    Annotated[Union[PingIn, MessageIn, ReceiptIn, TypingIn], Field(discriminator="type")]
)
