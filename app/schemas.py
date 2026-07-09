from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime

class UserCreate(BaseModel):
    username = Field(min_length=3, max_length=50)
    password = Field(min_length=6, max_length=10)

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
    name: Optional[str]
    is_group: bool
    created_at: datetime

    class Config:
        from_attributes = True



