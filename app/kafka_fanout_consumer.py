"""Delivers live events to the members of a chat."""
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.models import Channel, ChatMember
from app.cassandra_db import get_message
from app.channel_fanout import split_post
from app.connection_manager import manager
from app.events import group_envelope, message_envelope
from app.kafka_consumer import run_consumer

def run():
    print("Fan out consumer listening for message")
    run_consumer("fan-out-consumer-group", handle_event)

def get_member_ids(db:Session, chat_id:int):
    return {user_id for user_id, in db.query(ChatMember.user_id).filter(ChatMember.chat_id == chat_id)}

async def handle_event(event:dict):
    chat_id = event["chat_id"]

    with SessionLocal() as db:
        member_ids = get_member_ids(db, chat_id)

        if event["kind"] == "GROUP":
            # Someone who was just removed is no longer a member, but needs to know
            recipients = member_ids | {event["payload"].get("user_id", event["sender_id"])}
            envelope = group_envelope(event)
        else:
            recipients = member_ids - {event["sender_id"]}
            # A channel's only member is its owner, so ordinary chats never pay for this lookup.
            # Delivering here would hold up every chat behind a big channel; splitting takes milliseconds.
            if not recipients and db.get(Channel, chat_id):
                split_post(db, event)
                return
            message_row = get_message(chat_id, event["message_id"], event["sent_at"])
            if message_row is None:
                return
            envelope = message_envelope(message_row)

    for user_id in recipients:
        await manager.send_to_user(user_id, envelope)

if __name__ == "__main__":
    run()
