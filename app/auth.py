import os
from datetime import datetime, timedelta, timezone
from typing import NamedTuple
from uuid import UUID
from jose import JWTError, jwt
from passlib.context import CryptContext
from fastapi import Depends, HTTPException
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.orm import Session

from app.database import get_db
from app.models import LoginSession, User

SECRET_KEY = os.getenv("SECRET_KEY")
if not SECRET_KEY:
    raise RuntimeError("Set the SECRET_KEY environment variable; it signs login tokens")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/login", auto_error=False)

def hash_password(password:str):
    return pwd_context.hash(password)

def verify_password(plain_password:str, hashed_password:str):
    return pwd_context.verify(plain_password, hashed_password)

def create_access_token(user_id:int, username:str, session_id:UUID):
    expire = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    # sub is the standard JWT subject claim, and the spec requires it to be a string
    payload = {"sub": str(user_id), "username": username, "sid": str(session_id), "exp": expire}
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

def decode_access_token(token:str):
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        return payload
    except JWTError:
        raise HTTPException(status_code=401, detail="Invalid or expired token")

class Login(NamedTuple):
    user: User
    session_id: UUID

def check_token(token:str, db:Session):
    """The signature proves that we issued the token. Whether the session still stands, only the database knows."""
    payload = decode_access_token(token)
    try:
        user_id, session_id = int(payload["sub"]), UUID(payload["sid"])
    except (KeyError, ValueError):
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    # One query, so revocation costs no more than the lookup of the user that was needed anyway
    user = db.query(User).join(LoginSession, LoginSession.user_id == User.id).filter(
        User.id == user_id, LoginSession.id == session_id, LoginSession.revoked_at.is_(None)
    ).first()
    if not user:
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    return Login(user, session_id)

def get_login(token:str = Depends(oauth2_scheme), db: Session = Depends(get_db)):
    if not token:
        raise HTTPException(status_code=401, detail="Not authenticated")
    return check_token(token, db)

def get_current_user(login:Login = Depends(get_login)):
    return login.user

def session_stands(session_id:UUID, db:Session):
    return db.query(LoginSession.id).filter(
        LoginSession.id == session_id, LoginSession.revoked_at.is_(None)).first() is not None
