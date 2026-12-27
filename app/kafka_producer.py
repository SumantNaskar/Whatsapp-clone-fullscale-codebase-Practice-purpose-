"""Publishes message events for the outbox relay, and batches of channel subscribers."""
import json
from confluent_kafka import Producer
from app import tracing
from app.config import CHANNEL_BATCHES_TOPIC, KAFKA_BOOTSTRAP_SERVERS, MESSAGE_EVENTS_TOPIC

FLUSH_TIMEOUT_SECONDS = 10
FIELDS = ("chat_id", "message_id", "sender_id", "sent_at", "kind", "payload")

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

def _publish(topic:str, messages:list):
    """Publish (id, key, value, traceparent) tuples and return the ids that Kafka confirmed."""
    producer = get_producer()
    delivered = set()

    for item_id, key, value, traceparent in messages:
        def on_delivery(err, msg, item_id=item_id):
            if err is None:
                delivered.add(item_id)
            else:
                print(f"Kafka publish failed for {item_id}: {err}")
        producer.produce(topic, key=key, value=json.dumps(value), on_delivery=on_delivery,
                         headers={"traceparent": traceparent} if traceparent else None)

    # produce() only queues. Delivery callbacks run inside flush()
    producer.flush(FLUSH_TIMEOUT_SECONDS)
    return delivered

def _encode(event):
    """The fields every event has. Content isn't one of them: consumers read it from Cassandra."""
    return {
        "chat_id": event["chat_id"],
        "message_id": str(event["message_id"]),
        "sender_id": event["sender_id"],
        "sent_at": event["sent_at"].isoformat(),
        "kind": event.get("kind", "MESSAGE"),
        "payload": event.get("payload")
    }

def publish_messages(events):
    """Publish outbox events and return the ids that Kafka confirmed."""
    # The key picks the partition, and Kafka only keeps order within a partition.
    # Keying by chat keeps each chat in order.
    return _publish(MESSAGE_EVENTS_TOPIC, [
        (event.message_id, str(event.chat_id), _encode({c: getattr(event, c) for c in FIELDS}),
         getattr(event, "trace", None))
        for event in events
    ])

def publish_channel_batches(event:dict, ranges:list):
    """Publish one job per range of subscribers. Raises unless Kafka confirmed all of them."""
    # Keyed by position, so batches spread over the partitions, but batch 7 of every post goes to
    # the same one. Subscribers therefore get a channel's posts in order.
    delivered = _publish(CHANNEL_BATCHES_TOPIC, [
        (after, f"{event['chat_id']}:{position}", {**_encode(event), "after": after, "until": until}, tracing.current())
        for position, (after, until) in enumerate(ranges)
    ])
    if len(delivered) < len(ranges):
        raise RuntimeError(f"Kafka accepted {len(delivered)} of {len(ranges)} channel batches")
