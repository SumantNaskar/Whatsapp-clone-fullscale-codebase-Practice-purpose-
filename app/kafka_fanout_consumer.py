"""Delivers live events to the members of a chat."""
from sqlalchemy.orm import Session

from app import tracing
from app.database import SessionLocal
from app.models import Channel, ChatMember
from app.blocking import blocks_by_viewer, for_viewer, passes
from app.cassandra_db import get_cassandra_session
from app.channel_fanout import split_post
from app.config import FANOUT_GROUP
from app.connection_manager import manager
from app.events import envelope, load_subject, sent_since
from app.kafka_consumer import run_consumer
from app.logs import log, setup

def run():
    log.info("Started")
    run_consumer(FANOUT_GROUP, handle_event)

def get_members(db:Session, chat_id:int):
    """When each member joined."""
    return {user_id: joined for user_id, joined in
            db.query(ChatMember.user_id, ChatMember.created_at).filter(ChatMember.chat_id == chat_id)}

async def handle_event(event:dict):
    chat_id = event["chat_id"]
    sender_id = event["sender_id"]

    with SessionLocal() as db:
        joined = get_members(db, chat_id)
        recipients = set(joined)
        # A channel's only member is its owner, so ordinary chats never pay for this lookup.
        # Delivering here would hold up every chat behind a big channel; splitting takes milliseconds.
        if recipients == {sender_id} and db.get(Channel, chat_id):
            split_post(db, event)
        # Read now, not when the message was accepted: somebody may have been blocked in between
        blocks = blocks_by_viewer(db, recipients)

    if event["kind"] == "MESSAGE":
        recipients.discard(sender_id)  # Their own device already shows it
    elif event["kind"] == "GROUP" and "user_id" in event["payload"]:
        # Someone who was just removed is no longer a member, but needs to know
        recipients.add(event["payload"]["user_id"])

    message = load_subject(event)
    if message is None and event["kind"] != "GROUP":
        return
    for user_id in recipients:
        blocked = blocks.get(user_id, {})
        if passes(event, blocked) and sent_since(event, joined.get(user_id)):
            await manager.send_to_user(user_id, envelope(event, for_viewer(message, blocked)))

if __name__ == "__main__":
    setup("fanout")
    tracing.start("fanout")
    # Connecting takes about half a second. Do it now, or the first message has to wait for it
    get_cassandra_session()
    run()
