import asyncio
import json
import signal
import sys
import uuid
from datetime import datetime
from confluent_kafka import Consumer
from app import metrics, tracing
from app.config import KAFKA_BOOTSTRAP_SERVERS, MESSAGE_EVENTS_TOPIC
from app.connection_manager import redis_client

MAX_ATTEMPTS = 5
PROCESSED_TTL_SECONDS = 7*24*60*60

def parse_event(raw):
    # JSON has no int/UUID/datetime guarantees, so restore the types here, at the boundary
    event = json.loads(raw)
    return {
        "chat_id": int(event["chat_id"]),
        "message_id": uuid.UUID(event["message_id"]),
        "sender_id": int(event["sender_id"]),
        "sent_at": datetime.fromisoformat(event["sent_at"]),
        # Events published before these fields existed are still in Kafka after an upgrade
        "kind": event.get("kind", "MESSAGE"),
        "payload": event.get("payload"),
        # What a repeat is recognised by
        "event_id": event["message_id"]
    }

def _traceparent(msg):
    value = dict(msg.headers() or []).get("traceparent")
    return value.decode() if value else None

async def process_message(group_id:str, raw, handle_event, parse=parse_event, traceparent:str=None):
    try:
        event = parse(raw)
    except (ValueError, KeyError, TypeError) as e:
        # Retrying can't fix a malformed message, and it would block the partition
        print("Skipping malformed event: "+repr(e))
        return

    processed_key = f"processed:{group_id}:{event['event_id']}"
    for attempt in range(MAX_ATTEMPTS):
        try:
            if await redis_client.exists(processed_key):
                return
            with (tracing.resume(traceparent, group_id, event_id=event["event_id"], attempt=attempt+1),
                  metrics.handled.labels(group_id).time()):
                await handle_event(event)
            # Marked after the work: a crash in between repeats the event, but never loses it
            await redis_client.set(processed_key, 1, ex=PROCESSED_TTL_SECONDS)
            return
        except Exception as e:
            metrics.failures.labels(group_id).inc()
            print(f"Event {event['event_id']} failed ({attempt+1}): "+repr(e))
            if attempt == MAX_ATTEMPTS - 1:
                raise
            await asyncio.sleep(2**attempt)

async def consume(group_id:str, handle_event, topic:str=None, parse=parse_event):
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })
    consumer.subscribe([topic or MESSAGE_EVENTS_TOPIC])

    try:
        while True:
            # poll(0) returns at once, so it never blocks the event loop
            msg = consumer.poll(0)
            if msg is None:
                await asyncio.sleep(0.05)
                continue
            if msg.error():
                print("error", msg.error())
                continue

            await process_message(group_id, msg.value(), handle_event, parse, _traceparent(msg))
            # Commit only finished work. If processing raised, a restart reads this message again
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()

def run_consumer(group_id:str, handle_event, **options):
    run_consumers(consume(group_id, handle_event, **options))

def run_consumers(*consumers):
    """Run one or more consume() calls in this process until it is told to stop."""
    # Without this, a normal shutdown (SIGTERM) skips the finally block above. Kafka would then keep
    # this consumer's partitions reserved until its session timeout, and pause delivery for 45 seconds
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    async def run_all():
        metrics.serve()
        # If one fails, they all stop, and Docker restarts the process. Half a worker would be harder to notice
        await asyncio.gather(*consumers)
    # One event loop for the whole process: the async Redis client is tied to the loop it first runs on
    asyncio.run(run_all())
