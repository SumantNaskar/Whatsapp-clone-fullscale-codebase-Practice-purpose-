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
from sqlalchemy import and_, or_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app import metrics, tracing
from app.cassandra_db import append_to_log, delete_message, edit_message, get_cassandra_session, get_message, insert_message, set_reaction
from app.database import SessionLocal
from app.events import about
from app.kafka_producer import connect_producer, publish_messages
from app.logs import fields, log, setup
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
        payload=payload, target_id=about(payload)[1] if payload and "msg_id" in payload else None,
        content=content, client_msg_id=client_msg_id, sent_at=sent_at,
        traceparent=tracing.current()
    )
    db.add(event)
    return event

def enqueue(db:Session, chat_id:int, sender_id:int, kind:str, payload:dict=None, content:str="", client_msg_id:str=None):
    """Commit one event. A retry with the same client_msg_id returns the original."""
    with tracing.step("save to outbox"):
        event = _enqueue(db, chat_id, sender_id, kind, payload, content, client_msg_id)
    tracing.note(message_id=str(event["message_id"]))
    return event

def _enqueue(db:Session, chat_id:int, sender_id:int, kind:str, payload:dict, content:str, client_msg_id:str):
    event = _find_duplicate(db, sender_id, client_msg_id)
    if event is None:
        event = add_event(db, chat_id, sender_id, kind, payload, content, client_msg_id)
        try:
            db.commit()
            metrics.accepted.labels(kind).inc()
        except IntegrityError:
            # Two retries raced, and the unique constraint let only one in
            db.rollback()
            event = _find_duplicate(db, sender_id, client_msg_id)
            if event is None:
                raise
    return {"message_id": event.message_id, "sent_at": event.sent_at}

def enqueue_message(db:Session, chat_id:int, sender_id:int, content:str, client_msg_id:str=None, reply_to:dict=None):
    return enqueue(db, chat_id, sender_id, "MESSAGE", reply_to, content=content, client_msg_id=client_msg_id)

def store(event:OutboxEvent):
    """Write what this event changes to Cassandra. The relay may repeat this after a crash."""
    if event.kind == "MESSAGE":
        reply_to = about(event.payload) if event.payload else None
        insert_message(event.chat_id, event.sender_id, event.content, event.message_id, event.sent_at, reply_to)
    elif event.kind == "REACTION":
        sent_at, message_id = about(event.payload)
        set_reaction(event.chat_id, message_id, sent_at, event.sender_id, event.payload["emoji"], event.sent_at)
    elif event.kind in ("EDIT", "DELETE"):
        sent_at, message_id = about(event.payload)
        message = get_message(event.chat_id, message_id, sent_at)
        # Deleting is final. An edit that was accepted a moment before the deletion can still arrive after it
        if message is not None and message.deleted_at is None:
            if event.kind == "EDIT":
                edit_message(event.chat_id, message_id, sent_at, event.content, event.sent_at)
            else:
                delete_message(event.chat_id, message_id, sent_at, event.sent_at)
        elif event.kind == "EDIT":
            event.content = ""  # Too late, and the outbox shouldn't keep the text of a deleted message
    append_to_log(event.chat_id, event.sent_at, event.message_id, event.sender_id, event.kind, event.payload)

def forget_content(db:Session, event:OutboxEvent):
    """Published rows stay here for a week, so a deleted message has to be erased from them as well."""
    _, message_id = about(event.payload)
    db.query(OutboxEvent).filter(
        or_(OutboxEvent.message_id == message_id,
            and_(OutboxEvent.target_id == message_id, OutboxEvent.kind == "EDIT"))  # not the replies to it
    ).update({"content": ""}, synchronize_session=False)

def find_waiting_message(db:Session, chat_id:int, message_id):
    """A message the relay may not have stored in Cassandra yet."""
    return db.query(OutboxEvent).filter(
        OutboxEvent.message_id == message_id, OutboxEvent.chat_id == chat_id, OutboxEvent.kind == "MESSAGE"
    ).first()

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
        with tracing.resume(event.traceparent, "relay", message_id=str(event.message_id)):
            event.trace = tracing.current()  # for the Kafka header. Not a column, so it isn't saved
            with tracing.step("store in Cassandra"):
                store(event)
            log.info("Event stored", extra=fields(event_id=event.message_id, kind=event.kind, chat_id=event.chat_id))
            if event.kind == "DELETE":
                forget_content(db, event)

    delivered = publish_messages(events)
    for event in events:
        if event.message_id in delivered:
            event.published_at = datetime.now(timezone.utc)
    db.commit()
    metrics.published.inc(len(delivered))
    return len(events), len(delivered)

def purge_published(db:Session):
    db.query(OutboxEvent).filter(
        OutboxEvent.published_at < datetime.now(timezone.utc) - RETENTION
    ).delete(synchronize_session=False)
    db.commit()

def run():
    log.info("Started")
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
            log.warning("Relay failed, trying again", extra=fields(wait_seconds=backoff, reason=repr(e)))
            time.sleep(backoff)
            backoff = min(backoff*2, MAX_BACKOFF_SECONDS)
            continue
        backoff = 1
        if waiting < BATCH_SIZE:
            time.sleep(POLL_SECONDS)

if __name__ == "__main__":
    setup("relay")
    metrics.serve()
    tracing.start("relay")
    # Connecting takes about half a second each. Do it now, or the first message has to wait for it
    get_cassandra_session()
    connect_producer()
    run()
