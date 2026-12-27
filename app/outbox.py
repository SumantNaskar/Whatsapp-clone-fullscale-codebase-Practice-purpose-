"""The transactional outbox: accept a message once, then keep trying until it is sent.

Saving to a database and publishing to Kafka are two systems with no shared transaction, so a
crash between them loses one half (the dual-write problem). Instead, the gateway commits one row
to Postgres. This relay, a separate process, then does the rest from that row:

    outbox row -> Cassandra (history) -> Kafka (delivery) -> mark the row published

A crash at any step leaves the row unpublished, so the work is repeated. That is safe because
every step can run twice with the same result.

Run it with: python -m app.outbox
"""
import time
from datetime import datetime, timedelta, timezone
from cassandra.util import uuid_from_time
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.cassandra_db import append_to_log, insert_message
from app.database import SessionLocal
from app.kafka_producer import publish_messages
from app.models import OutboxEvent

BATCH_SIZE = 100
POLL_SECONDS = 0.1
MAX_BACKOFF_SECONDS = 30
# Published rows are kept for a while so that late client retries are still recognised
RETENTION = timedelta(days=7)
PURGE_EVERY_SECONDS = 3600

def _find_duplicate(db:Session, sender_id:int, client_msg_id:str):
    if client_msg_id is None:
        return None
    return db.query(OutboxEvent).filter(
        OutboxEvent.sender_id == sender_id, OutboxEvent.client_msg_id == client_msg_id
    ).first()

def add_event(db:Session, chat_id:int, sender_id:int, kind:str, payload:dict=None, content:str="", client_msg_id:str=None):
    """Add an event without committing, so that it stands or falls with the caller's other changes."""
    now = datetime.now(timezone.utc)
    # Cassandra keeps milliseconds. Rounding here gives every store and client the same value
    sent_at = now.replace(microsecond=now.microsecond//1000*1000)
    # A TimeUUID sorts by creation time, so messages in the same millisecond stay in order.
    # Unlike uuid.uuid1(), this doesn't put the server's MAC address in the id.
    event = OutboxEvent(
        message_id=uuid_from_time(now), chat_id=chat_id, sender_id=sender_id, kind=kind,
        payload=payload, content=content, client_msg_id=client_msg_id, sent_at=sent_at
    )
    db.add(event)
    return event

def enqueue(db:Session, chat_id:int, sender_id:int, kind:str, payload:dict=None, content:str="", client_msg_id:str=None):
    """Commit one event. A retry with the same client_msg_id returns the original."""
    event = _find_duplicate(db, sender_id, client_msg_id)
    if event is None:
        event = add_event(db, chat_id, sender_id, kind, payload, content, client_msg_id)
        try:
            db.commit()
        except IntegrityError:
            # Two retries raced, and the unique constraint let only one in
            db.rollback()
            event = _find_duplicate(db, sender_id, client_msg_id)
            if event is None:
                raise
    return {"message_id": event.message_id, "sent_at": event.sent_at}

def enqueue_message(db:Session, chat_id:int, sender_id:int, content:str, client_msg_id:str=None):
    return enqueue(db, chat_id, sender_id, "MESSAGE", content=content, client_msg_id=client_msg_id)

def store(event:OutboxEvent):
    """Write what this event changes to Cassandra. The relay may repeat this after a crash."""
    if event.kind == "MESSAGE":
        insert_message(event.chat_id, event.sender_id, event.content, event.message_id, event.sent_at)
    append_to_log(event.chat_id, event.sent_at, event.message_id, event.sender_id, event.kind, event.payload)

def relay_batch(db:Session):
    """Publish the oldest waiting messages. Returns how many were waiting and how many were sent."""
    # The row locks make a second relay wait, which keeps messages in order
    events = (
        db.query(OutboxEvent)
        .filter(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.id)
        .limit(BATCH_SIZE)
        .with_for_update()
        .all()
    )
    if not events:
        db.rollback()
        return 0, 0

    # History first: consumers read the message from Cassandra when the Kafka event arrives
    for event in events:
        store(event)

    delivered = publish_messages(events)
    for event in events:
        if event.message_id in delivered:
            event.published_at = datetime.now(timezone.utc)
    db.commit()
    return len(events), len(delivered)

def purge_published(db:Session):
    db.query(OutboxEvent).filter(
        OutboxEvent.published_at < datetime.now(timezone.utc) - RETENTION
    ).delete(synchronize_session=False)
    db.commit()

def run():
    print("Outbox relay started")
    backoff = 1
    next_purge = 0
    while True:
        try:
            with SessionLocal() as db:
                if time.monotonic() >= next_purge:
                    purge_published(db)
                    next_purge = time.monotonic() + PURGE_EVERY_SECONDS
                waiting, sent = relay_batch(db)
            if sent < waiting:
                raise RuntimeError(f"Kafka accepted {sent} of {waiting} messages")
        except Exception as e:
            print(f"Outbox relay failed, retrying in {backoff}s: "+repr(e))
            time.sleep(backoff)
            backoff = min(backoff*2, MAX_BACKOFF_SECONDS)
            continue
        backoff = 1
        if waiting < BATCH_SIZE:
            time.sleep(POLL_SECONDS)

if __name__ == "__main__":
    run()
