import json
from confluent_kafka import Producer
from app.config import KAFKA_BOOTDTRAP_SERVERS

_producer = None

def get_producer():
    global _producer
    if _producer is None:
        _producer = Producer({"bootstrap.servers":KAFKA_BOOTDTRAP_SERVERS})
    return _producer

def publish_message_created(chat_id, message_id, sender_id, sent_at):
    producer = get_producer()
    event = {
        "chat_id": str(chat_id),
        "message_id": str(message_id),
        "sender_id": str(sender_id),
        "sent_at": sent_at.isoformat()
    }

    producer.publish("message_event", key=str(chat_id), value=json.dumps(event))
    producer.poll(0)

