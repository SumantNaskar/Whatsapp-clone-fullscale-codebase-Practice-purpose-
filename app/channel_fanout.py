"""Delivers channel posts: one owner, any number of readers.

Sending to 50,000 people in one go would hold up every message behind it. So the work is cut up:

    fan-out consumer   sees a post, publishes one small job per 1,000 subscribers, moves on
    this worker        takes one job at a time and passes it to the gateways
    each gateway       writes to a few sockets at a time, letting chats through in between

A job is a range of user ids, not a list, so it stays small and the worker reads who is subscribed
at that moment. If a worker crashes, only its current job is repeated.

Run it with: python -m app.channel_fanout
More copies share the work, up to one per Kafka partition.
"""
import json
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app import logs, tracing
from app.blocking import willing
from app.cassandra_db import get_cassandra_session
from app.config import CHANNEL_BATCHES_TOPIC, CHANNEL_GROUP
from app.connection_manager import manager
from app.database import SessionLocal
from app.events import envelope, load_subject
from app.kafka_consumer import parse_event, run_consumer
from app.kafka_producer import publish_channel_batches
from app.models import ChannelSubscriber

BATCH_SIZE = 1000

def plan_ranges(db:Session, chat_id:int):
    """Cut the subscribers into (after, until] ranges of user ids. The last one is open-ended."""
    numbered = (
        select(ChannelSubscriber.user_id, func.row_number().over(order_by=ChannelSubscriber.user_id).label("n"))
        .where(ChannelSubscriber.chat_id == chat_id)
        .subquery()
    )
    # Every 1,000th subscriber ends a range. The database finds them without sending all the rows here
    edges = db.scalars(
        select(numbered.c.user_id).where(numbered.c.n % BATCH_SIZE == 0).order_by(numbered.c.user_id)
    ).all()
    return list(zip([0, *edges], [*edges, None]))

def split_post(db:Session, event:dict):
    """Called by the fan-out consumer. If it crashes halfway, it runs again, and repeated jobs are skipped."""
    publish_channel_batches(event, plan_ranges(db, event["chat_id"]))

def parse_batch(raw):
    event = parse_event(raw)
    batch = json.loads(raw)
    after = int(batch["after"])
    until = None if batch["until"] is None else int(batch["until"])
    return {**event, "after": after, "until": until, "event_id": f"{event['message_id']}:{after}"}

def subscribers_in(db:Session, batch:dict):
    in_range = [ChannelSubscriber.chat_id == batch["chat_id"], ChannelSubscriber.user_id > batch["after"]]
    if batch["until"] is not None:
        in_range.append(ChannelSubscriber.user_id <= batch["until"])
    return db.scalars(select(ChannelSubscriber.user_id).where(*in_range)).all()

async def handle_batch(batch:dict):
    chat_id = batch["chat_id"]
    with SessionLocal() as db:
        user_ids = willing(db, subscribers_in(db, batch), batch)

    message = load_subject(batch)
    if message is not None:
        await manager.send_to_many(user_ids, envelope(batch, message))

if __name__ == "__main__":
    logs.setup("channel-fanout")
    tracing.start("channel-fanout")
    # Connecting takes about half a second. Do it now, or the first message has to wait for it
    get_cassandra_session()
    logs.log.info("Started")
    run_consumer(CHANNEL_GROUP, handle_batch, topic=CHANNEL_BATCHES_TOPIC, parse=parse_batch)
