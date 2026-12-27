import asyncio
from app.database import SessionLocal
from app.models import ChatMember
from app.cassandra_db import get_message
from app.connection_manager import manager
from app.kafka_consumer import consume

def run():
    print("Fan out consumer listening for message")
    # One event loop for the whole process: the async Redis client is tied to the loop it first runs on
    asyncio.run(consume("fan-out-consumer-group", handle_event))

async def handle_event(event:dict):
    chat_id = event["chat_id"]
    sender_id = event["sender_id"]
    message_id = event["message_id"]
    sent_at = event["sent_at"]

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
                                                 "type": "MESSAGE",
                                                 "chat_id": chat_id,
                                                 "message_id": str(message_id),
                                                 "sender_id": sender_id,
                                                 "content": message_row.content,
                                                 "sent_at": sent_at.isoformat()
                                             })
    finally:
        db.close()

if __name__ == "__main__":
    run()
