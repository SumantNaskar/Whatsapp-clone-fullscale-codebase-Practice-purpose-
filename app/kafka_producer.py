"""Publishes message events for the outbox relay."""
import json
from confluent_kafka import Producer
from app.config import KAFKA_BOOTSTRAP_SERVERS, MESSAGE_EVENTS_TOPIC

FLUSH_TIMEOUT_SECONDS = 10

_producer = None

def get_producer():
    global _producer
    if _producer is None:
        _producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            # Wait for all in-sync replicas, and don't duplicate or reorder on retry
            "acks": "all",
            "enable.idempotence": True
        })
    return _producer

def publish_messages(events):
    """Publish outbox events and return the ids that Kafka confirmed."""
    producer = get_producer()
    delivered = set()

    for event in events:
        def on_delivery(err, msg, message_id=event.message_id):
            if err is None:
                delivered.add(message_id)
            else:
                print(f"Kafka publish failed for {message_id}: {err}")

        value = json.dumps({
            "chat_id": event.chat_id,
            "message_id": str(event.message_id),
            "sender_id": event.sender_id,
            "sent_at": event.sent_at.isoformat()
        })
        # The key picks the partition, and Kafka only keeps order within a partition.
        # Keying by chat keeps each chat in order.
        producer.produce(MESSAGE_EVENTS_TOPIC, key=str(event.chat_id), value=value, on_delivery=on_delivery)

    # produce() only queues. Delivery callbacks run inside flush()
    producer.flush(FLUSH_TIMEOUT_SECONDS)
    return delivered
