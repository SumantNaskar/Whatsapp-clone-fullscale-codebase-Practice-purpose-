"""Logging in, staying logged in, and logging out.

Two tokens, because one can't be both cheap to check and safe to lose:

    access token    sent with every request; signed, valid for an hour
    refresh token   sent only to /auth/refresh, for a new pair; works once, valid for 30 days

Both belong to a login session, which is one row in Postgres. Logging out marks that row, and from then on
neither token works.

A refresh token that is used twice has been copied: either the thief or the owner came second. There is
no telling which, so the whole session ends, and the owner logs in again.
"""
import hashlib
import secrets
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4
from anyio import from_thread
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import Field
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from starlette.background import BackgroundTask

from app.auth import Login, create_access_token, get_login, hash_password, verify_password
from app.connection_manager import manager
from app.database import get_db
from app.events import utc
from app.login_limit import client_address, forgive, take_attempt
from app.models import LoginSession, PushToken, RefreshToken, User
from app.schemas import BaseModel, Token, UserCreate, UserLogin

router = APIRouter(prefix="/auth")

REFRESH_TOKEN_LIFETIME = timedelta(days=30)
NOBODYS_PASSWORD = hash_password(secrets.token_urlsafe(16))

class RefreshRequest(BaseModel):
    refresh_token: str = Field(max_length=200)

def _hash(refresh_token:str):
    # Someone who steals the database can't log in with these. Passwords need a slow hash because people
    # choose guessable ones; nobody guesses 32 random bytes, so a fast one is enough
    return hashlib.sha256(refresh_token.encode()).hexdigest()

def _new_tokens(db:Session, user:User, session_id:UUID):
    """Adds the new refresh token without committing."""
    refresh_token = secrets.token_urlsafe(32)
    now = datetime.now(timezone.utc)
    db.add(RefreshToken(token_hash=_hash(refresh_token), session_id=session_id, expires_at=now+REFRESH_TOKEN_LIFETIME))
    return Token(access_token=create_access_token(user.id, user.username, session_id), refresh_token=refresh_token,
                 user_id=user.id, username=user.username)

def _start_session(db:Session, user:User):
    session = LoginSession(id=uuid4(), user_id=user.id)
    db.add(session)
    db.flush()
    tokens = _new_tokens(db, user, session.id)
    db.commit()
    return tokens

def _end_session(db:Session, session_id:UUID):
    db.execute(update(LoginSession).where(LoginSession.id == session_id, LoginSession.revoked_at.is_(None))
               .values(revoked_at=datetime.now(timezone.utc)))
    # A phone that is logged out shouldn't keep getting notifications
    db.query(PushToken).filter(PushToken.session_id == session_id).delete()
    db.commit()

@router.post("/register", response_model=Token, status_code=201)
def register(payload:UserCreate, db:Session=Depends(get_db)):
    existing = db.query(User).filter(User.username == payload.username).first()
    if existing:
        raise HTTPException(status_code=409, detail="Username taken")
    user = User(username=payload.username, password_hash=hash_password(payload.password))
    db.add(user)
    try:
        db.commit()
    except IntegrityError:
        # Someone else took the name between the check above and this commit
        db.rollback()
        raise HTTPException(status_code=409, detail="Username taken")
    db.refresh(user)
    return _start_session(db, user)

@router.post("/login", response_model=Token)
def login(payload:UserLogin, request:Request, db:Session=Depends(get_db)):
    address = client_address(request)
    # This function runs in a thread, and the Redis client belongs to the event loop
    from_thread.run(take_attempt, payload.username, address)
    user = db.query(User).filter(User.username==payload.username).first()
    # An unknown user costs the same time, or a stopwatch would show which names exist
    matches = verify_password(payload.password, user.password_hash if user else NOBODYS_PASSWORD)
    if not user or not matches:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    from_thread.run(forgive, payload.username, address)
    return _start_session(db, user)

@router.post("/refresh", response_model=Token)
def refresh(payload:RefreshRequest, db:Session=Depends(get_db)):
    now = datetime.now(timezone.utc)
    token_hash = _hash(payload.refresh_token)
    # Marking it as used and checking that it wasn't is one statement, so two requests can't both succeed
    session_id = db.scalar(update(RefreshToken).where(
        RefreshToken.token_hash == token_hash, RefreshToken.used_at.is_(None), RefreshToken.expires_at > now
    ).values(used_at=now).returning(RefreshToken.session_id))

    if session_id is None:
        old = db.get(RefreshToken, token_hash)
        if old is None or old.used_at is None:   # unknown or expired
            raise HTTPException(status_code=401, detail="Log in again")
        _end_session(db, old.session_id)
        return JSONResponse({"detail": "Log in again"}, 401,
                            background=BackgroundTask(manager.close_session, old.session_id))

    session = db.get(LoginSession, session_id)
    if session.revoked_at is not None:
        raise HTTPException(status_code=401, detail="Log in again")
    session.last_used_at = now
    db.query(RefreshToken).filter(RefreshToken.session_id == session_id, RefreshToken.expires_at < now).delete()
    tokens = _new_tokens(db, db.get(User, session.user_id), session_id)
    db.commit()
    return tokens

@router.post("/logout")
def logout(after:BackgroundTasks, login:Login=Depends(get_login), db:Session=Depends(get_db)):
    _end_session(db, login.session_id)
    after.add_task(manager.close_session, login.session_id)
    return {"status": "logged out"}

@router.get("/sessions")
def list_sessions(login:Login=Depends(get_login), db:Session=Depends(get_db)):
    """Everywhere this user is logged in, for finding a device they no longer have."""
    alive = db.query(LoginSession).filter(
        LoginSession.user_id == login.user.id, LoginSession.revoked_at.is_(None),
        # A session whose refresh tokens have all expired can never be used again
        LoginSession.last_used_at > datetime.now(timezone.utc) - REFRESH_TOKEN_LIFETIME
    ).order_by(LoginSession.created_at)
    return [{"id": s.id, "created_at": utc(s.created_at), "last_used_at": utc(s.last_used_at),
             "current": s.id == login.session_id} for s in alive]

@router.delete("/sessions/{session_id}")
def end_other_session(session_id:UUID, after:BackgroundTasks, login:Login=Depends(get_login), db:Session=Depends(get_db)):
    session = db.get(LoginSession, session_id)
    if session is None or session.user_id != login.user.id:
        raise HTTPException(status_code=404, detail="No such session")
    _end_session(db, session_id)
    after.add_task(manager.close_session, session_id)
    return {"status": "logged out"}
