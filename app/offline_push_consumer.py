import json 
import asyncio
from confluent_kafka import Consumer
from app.config import KAFKA_BOOTSTRAP_SERVERS
from app.database import SessionLocal
from app.models import ChatMember, PushToken
from app.connection_manager import manager
from app.push_notification import get_provider

def run():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "offline-fan-out-consumer-group",
        "auto.offset.reset": "earliest"
    })
    consumer.subscribe()

    print("Started offline push fan out to consumer")

    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        elif msg.error():
            print("error", msg.error())
            continue

        event = json.loads(msg.value())
        asyncio.run(handle_event(event))

async def handle_event(event):
    chat_id = event["chat_id"]
    sender_id = event["sender_id"]

    db = SessionLocal
    try:
        other_members = db.query.filter(ChatMember.chat_id == chat_id,
                                 ChatMember.user_id != sender_id).all()

        for member in other_members:
            online = await manager.is_online(member.user_id)
            if online:
                continue

            tokens = db.query(PushToken).filter(PushToken.user_id == member.usser_id).all()
            for token_record in tokens:
                try:
                    provider = get_provider(token_record.platform)
                    result = provider.send(
                    device_token = token_record.push_token,
                    title = "New Notification",
                    body = "You have new message",
                    data = {"chat_id",chat_id}    
                    )
                    if asyncio.iscoroutine(result):
                        await result
                    print("Push sent to user:"+str(member.user_id))
                except Exception as e:
                    print("Push failed:"+ str(e))
    finally:
        db.close()

if "__name__" == "__main__":
    run()
