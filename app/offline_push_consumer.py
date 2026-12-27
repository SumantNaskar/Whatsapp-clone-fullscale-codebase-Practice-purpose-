"""Notifies the people a live message can't reach, because none of their devices is connected.

It reads the same two topics as the live fan-out, in consumer groups of its own. Kafka keeps a separate
position for each group, so neither path knows about the other and neither can slow the other down.

Run it with: python -m app.offline_push_consumer
"""
import asyncio
from sqlalchemy import select
from sqlalchemy.orm import Session

from app import tracing
from app.blocking import willing
from app.channel_fanout import parse_batch, subscribers_in
from app.config import CHANNEL_BATCHES_TOPIC, CHANNEL_PUSH_GROUP, PUSH_GROUP, PUSH_PROVIDER
from app.connection_manager import manager
from app.database import SessionLocal
from app.events import sent_since
from app.kafka_consumer import consume, run_consumers
from app.logs import fields, log, setup
from app.models import Chat, ChatMember, PushToken, UserProfile
from app.push_notification import get_provider, use_fake_providers

async def notify_offline(db:Session, user_ids:list, title:str, body:str, data:dict):
    online = await manager.online_among(user_ids)
    # The status is read now, not when the message was sent: what matters is whether they mind being disturbed now
    silent = set(db.scalars(select(UserProfile.user_id).where(
        UserProfile.user_id.in_(user_ids), UserProfile.status_kind == "do_not_disturb")))
    offline = [user_id for user_id in user_ids if user_id not in online | silent]
    for token in db.query(PushToken).filter(PushToken.user_id.in_(offline)):
        try:
            result = get_provider(token.platform).send(
                device_token=token.push_token, title=title, body=body, data=data
            )
            if asyncio.iscoroutine(result):
                await result
        except Exception as e:
            # One bad token mustn't cost everyone after it their notification
            log.warning("Push failed", extra=fields(user_id=token.user_id, reason=repr(e)))

async def handle_event(event:dict):
    if event["kind"] != "MESSAGE":
        return
    chat_id = event["chat_id"]
    with SessionLocal() as db:
        # A channel's only member is its owner, so channel posts notify nobody here
        others = [user_id for user_id, joined in db.query(ChatMember.user_id, ChatMember.created_at).filter(
            ChatMember.chat_id == chat_id, ChatMember.user_id != event["sender_id"]) if sent_since(event, joined)]
        await notify_offline(db, willing(db, others, event), "New message", "You have a new message", {"chat_id": chat_id})

async def handle_batch(batch:dict):
    """One range of a channel's subscribers, the same job the live channel worker gets."""
    if batch["kind"] != "MESSAGE":
        return
    chat_id = batch["chat_id"]
    with SessionLocal() as db:
        await notify_offline(db, willing(db, subscribers_in(db, batch), batch), db.get(Chat, chat_id).title,
                             "New post", {"chat_id": chat_id})

if __name__ == "__main__":
    setup("offline-push")
    tracing.start("offline-push")
    log.info("Started")
    if PUSH_PROVIDER == "fake":
        use_fake_providers()
    run_consumers(
        consume(PUSH_GROUP, handle_event),
        consume(CHANNEL_PUSH_GROUP, handle_batch, topic=CHANNEL_BATCHES_TOPIC, parse=parse_batch)
    )
