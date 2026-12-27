from pydantic import BaseModel, Field, field_validator
from typing import Optional
from datetime import datetime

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
    title: Optional[str] = None

class ChatOut(BaseModel):
    id: int
    title: Optional[str]
    is_group: bool
    created_at: datetime

    class Config:
        from_attributes = True



