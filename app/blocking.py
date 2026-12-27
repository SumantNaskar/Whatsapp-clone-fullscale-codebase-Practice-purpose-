"""Blocking a person.

One rule, applied wherever something reaches a reader: *you don't see what somebody says after you block them*.
What they said before stays. The rule compares two times, so live delivery, push, history and catch-up agree,
however late each of them looks.

Between two people it goes further: neither can send to the other at all. In a group the others still
want to talk to both, so the group carries on, and only the blocker's own view changes.

The endpoints are in app/routes.py. The workers use this file too, and they shouldn't need the login code
or its secret key.
"""
from datetime import datetime
from sqlalchemy import and_, or_
from sqlalchemy.orm import Session

from app.events import utc
from app.models import Block, Chat

# ---- Questions about blocks

def blocks_by_viewer(db:Session, viewer_ids):
    """{viewer: {person they blocked: since when}}"""
    found = {}
    for block in db.query(Block).filter(Block.blocker_id.in_(viewer_ids)):
        found.setdefault(block.blocker_id, {})[block.blocked_id] = utc(block.created_at)
    return found

def who_blocked(db:Session, user_id:int, among):
    return {blocker for blocker, in db.query(Block.blocker_id).filter(
        Block.blocked_id == user_id, Block.blocker_id.in_(among))}

def either_blocked(db:Session, user_id:int, other_ids):
    return db.query(Block.blocker_id).filter(or_(
        and_(Block.blocker_id == user_id, Block.blocked_id.in_(other_ids)),
        and_(Block.blocked_id == user_id, Block.blocker_id.in_(other_ids))
    )).first() is not None

def may_not_send(db:Session, chat_id:int, user_id:int, member_ids:set):
    """True in a chat between two people when one has blocked the other."""
    others = member_ids - {user_id}
    return len(others) == 1 and either_blocked(db, user_id, others) and not db.get(Chat, chat_id).is_group

# ---- What a viewer gets to see

def passes(event:dict, blocks:dict):
    """Whether an event is shown to someone with these blocks."""
    since = blocks.get(event["sender_id"])
    # A deletion only takes something away, and changes to the group concern everyone in it
    return since is None or event["kind"] in ("DELETE", "GROUP") or utc(event["sent_at"]) < since

def willing(db:Session, user_ids, event:dict):
    """Those of these users who get to see this event."""
    blocks = {b.blocker_id: {b.blocked_id: utc(b.created_at)} for b in db.query(Block).filter(
        Block.blocked_id == event["sender_id"], Block.blocker_id.in_(user_ids))}
    return [user_id for user_id in user_ids if passes(event, blocks.get(user_id, {}))]

def for_viewer(message:dict, blocks:dict):
    """A message as somebody with these blocks sees it.

    A hidden message keeps its place. If it were left out, a page of history could be empty although
    there are older messages, and the app would stop scrolling."""
    if not message or not blocks:
        return message
    since = blocks.get(message["sender_id"])
    # An edit replaces the text, so after one the whole text is newer than the block
    last_written = datetime.fromisoformat(message["edited_at"] or message["sent_at"])
    hidden = since is not None and last_written >= since and not message["deleted"]
    reactions = {emoji: [u for u in users if u not in blocks] for emoji, users in message["reactions"].items()}
    return {**message, "hidden": hidden, "content": None if hidden else message["content"],
            "reactions": {emoji: users for emoji, users in reactions.items() if users}}
