"""Concepts: at-least-once delivery, offset commits, idempotent consumers, poison messages."""
import asyncio
import json
import signal
import uuid
from datetime import datetime, timezone
import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from app import config, kafka_consumer, kafka_fanout_consumer, models, offline_push_consumer, outbox
from app.connection_manager import ConnectionManager
from tests.conftest import wait_for, ws_url

def raw_event(message_id=None):
    return json.dumps({"chat_id": "1", "sender_id": "1", "message_id": str(message_id or uuid.uuid4()),
                       "sent_at": datetime.now(timezone.utc).isoformat()})

@pytest.fixture
def no_backoff(monkeypatch):
    real_sleep = asyncio.sleep
    monkeypatch.setattr(kafka_consumer.asyncio, "sleep", lambda s: real_sleep(min(s, 0.02)))

def test_types_are_restored_from_json():
    event = kafka_consumer.parse_event(raw_event())
    assert (type(event["chat_id"]), type(event["message_id"]), type(event["sent_at"])) == (int, uuid.UUID, datetime)

def test_duplicate_and_malformed_events(redis):
    handled = []
    async def handler(event):
        handled.append(event["message_id"])
    async def scenario():
        message_id = uuid.uuid4()
        for raw in (raw_event(message_id), raw_event(message_id), "{broken", None):
            await kafka_consumer.process_message("group", raw, handler)
    asyncio.run(scenario())
    assert len(handled) == 1

def test_failed_event_is_retried_and_its_offset_is_not_committed(redis, no_backoff):
    group, topic = "g-"+uuid.uuid4().hex, "t-"+uuid.uuid4().hex
    kafka_consumer.MESSAGE_EVENTS_TOPIC, original = topic, kafka_consumer.MESSAGE_EVENTS_TOPIC
    bad = uuid.uuid4()
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS})
    for message_id in (uuid.uuid4(), bad, uuid.uuid4()):
        producer.produce(topic, key="1", value=raw_event(message_id))
    producer.flush(10)
    handled = []
    async def handler(event):
        handled.append(event["message_id"])
        if event["message_id"] == bad:
            raise RuntimeError("dependency down")
    try:
        with pytest.raises(RuntimeError):
            asyncio.run(asyncio.wait_for(kafka_consumer.consume(group, handler), 30))
    finally:
        kafka_consumer.MESSAGE_EVENTS_TOPIC = original
    assert handled.count(bad) == kafka_consumer.MAX_ATTEMPTS and len(handled) == 1 + kafka_consumer.MAX_ATTEMPTS

    reader = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS, "group.id": group})
    partitions = reader.list_topics(topic, timeout=5).topics[topic].partitions
    offsets = [p.offset for p in reader.committed([TopicPartition(topic, p) for p in partitions], timeout=10)]
    reader.close()
    assert max(offsets) == 1  # the next read starts at the failed event, so it isn't lost

def test_shutdown_signal_lets_the_consumer_leave_its_group(monkeypatch):
    cleaned_up = []
    async def consume(group_id, handle_event):
        try:
            signal.raise_signal(signal.SIGTERM)
            await asyncio.sleep(10)
        finally:
            cleaned_up.append(group_id)
    monkeypatch.setattr(kafka_consumer, "consume", consume)
    original = signal.getsignal(signal.SIGTERM)
    try:
        with pytest.raises(SystemExit):
            kafka_consumer.run_consumer("group", None)
    finally:
        signal.signal(signal.SIGTERM, original)
    assert cleaned_up == ["group"]

def test_a_message_from_alice_to_bob(client, sessions, cassandra, redis, monkeypatch):
    """The whole journey: socket, outbox, Cassandra, Kafka, consumers, Redis, socket, receipt, push."""
    pushes = []
    class FakeProvider:
        def send(self, **notification):
            pushes.append(notification)
    monkeypatch.setattr(offline_push_consumer, "get_provider", lambda platform: FakeProvider())
    # In production the consumer is a separate process, so its manager has no sockets
    monkeypatch.setattr(kafka_fanout_consumer, "manager", ConnectionManager())
    with sessions() as db:
        db.add(models.PushToken(user_id=2, device_id="phone", platform="android", push_token="bobs-token"))
        db.commit()
    consumers = [
        client.portal.start_task_soon(kafka_consumer.consume, "fan-out-"+uuid.uuid4().hex, kafka_fanout_consumer.handle_event),
        client.portal.start_task_soon(kafka_consumer.consume, "push-"+uuid.uuid4().hex, offline_push_consumer.handle_event),
    ]
    def relay():
        with sessions() as db:
            return outbox.relay_batch(db)

    with client.websocket_connect(ws_url(1)) as alice:
        with client.websocket_connect(ws_url(2)) as bob:
            alice.send_json({"type": "MESSAGE", "chat_id": 1, "content": "hello", "client_msg_id": "m1"})
            ack = alice.receive_json()
            assert ack["type"] == "ACK" and relay() == (1, 1)
            received = bob.receive_json()
            assert received["type"] == "MESSAGE" and received["content"] == "hello"
            assert received["message_id"] == ack["msg_id"]

            receipt = {"type": "RECEIPT", "chat_id": 1, "msg_id": received["message_id"], "sent_at": received["sent_at"]}
            for status in ("READ", "DELIVERED"):  # the late DELIVERED is ignored
                bob.send_json({**receipt, "status": status})
            assert alice.receive_json()["status"] == "READ"
            bob.send_json({**receipt, "msg_id": str(uuid.uuid4()), "status": "READ"})  # unknown message
            bob.send_json({"type": "PING"})
            bob.receive_json()
            assert [cassandra._row(r).status for r in cassandra.rows.values()] == ["READ"]
            assert wait_for(lambda: redis.keys("processed:push-*")) and pushes == []

        assert wait_for(lambda: not redis.keys("conn:2:*"))
        alice.send_json({"type": "MESSAGE", "chat_id": 1, "content": "are you there?"})
        alice.receive_json()
        relay()
        assert wait_for(lambda: pushes) and pushes[0]["device_token"] == "bobs-token"
    for consumer in consumers:
        assert not consumer.done()
        consumer.cancel()
