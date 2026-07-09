import json
import uuid
from datetime import datetime
from confluent_kafka import Consumer
from app.config import KAFKA_BOOTSTRAP_SERVERS
from app.database import SessionLocal
from app.models import ChatMember
from app.cassandra_db import get_message
from app.connection_manager import manager

import asyncio

def run():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "fan-out-consumer-group",
        "auto.offset.reset": "earliest"
    })
    consumer.subscribe(["message-events"])

    print("Fan out consumer listening for message")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("error", msg.error())
            continue

        event = json.loads(msg.value())
        asyncio.run(handle_event(event))

async def handle_event(event:dict):
    chat_id = event["chat_id"]
    sender_id = event["sender_id"]
    message_id = uuid.UUID(event["message_id"])
    sent_at = datetime.isoformat(event["sent_at"])

    db = SessionLocal()

    try:
        other_members = db.query(ChatMember).filter(ChatMember.chat_id == chat_id,
                                                    ChatMember.user_id != sender_id).all()
        
        message_row = get_message(chat_id, message_id, sent_at)
        if message_row is None:
            return
        
        for member in other_members:
            await manager.send_to_user(member.user_id,
                                             {
                                                 "type": "Message",
                                                 "chat_id": chat_id,
                                                 "message_id": str(message_id),
                                                 "sender_id": sender_id,
                                                 "content": message_row.content,
                                                 "sent_at": sent_at
                                             })
    finally:
        db.close()

if __name__ == "__main__":
    run()

            