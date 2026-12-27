"""Concepts: splitting big jobs, bulkheads, fairness, keyset ranges."""
import asyncio
import json
import uuid
from datetime import datetime, timezone
import pytest
from app import channel_fanout, connection_manager, kafka_consumer, kafka_fanout_consumer, kafka_producer, models, outbox
from app.connection_manager import ConnectionManager
from tests.conftest import headers, wait_for, ws_url

@pytest.fixture
def channel(client):
    """Alice's channel, which Bob reads."""
    chat_id = client.post("/channels", json={"title": "News"}, headers=headers(1)).json()["id"]
    assert client.put(f"/channels/{chat_id}/subscription", headers=headers(2)).status_code == 200
    return chat_id

def subscribe_many(sessions, chat_id, user_ids):
    with sessions() as db:
        db.add_all(models.ChannelSubscriber(chat_id=chat_id, user_id=u) for u in user_ids)
        db.commit()

def test_subscribing(client, channel):
    assert client.put(f"/channels/{channel}/subscription", headers=headers(2)).status_code == 200  # twice is fine
    assert [c["title"] for c in client.get("/channels", headers=headers(2)).json()] == ["News"]
    assert client.put(f"/channels/{channel}/subscription", headers=headers(1)).status_code == 400
    assert client.put("/channels/1/subscription", headers=headers(3)).status_code == 404  # an ordinary chat

    history = f"/chats/{channel}/messages"
    assert [client.get(history, headers=headers(u)).status_code for u in (1, 2, 3)] == [200, 200, 403]
    client.delete(f"/channels/{channel}/subscription", headers=headers(2))
    assert client.get(history, headers=headers(2)).status_code == 403

def test_only_the_owner_posts(client, channel):
    with client.websocket_connect(ws_url(2)) as bob:
        bob.send_json({"type": "MESSAGE", "chat_id": channel, "content": "spam"})
        assert bob.receive_json()["detail"] == "Not a member of this chat"

@pytest.mark.parametrize("subscribers", [0, 1, 9, 10, 11, 35])
def test_ranges_cover_everyone_exactly_once(sessions, monkeypatch, subscribers):
    monkeypatch.setattr(channel_fanout, "BATCH_SIZE", 10)
    user_ids = [n*3 for n in range(1, subscribers+1)]  # ids have gaps, because most users don't subscribe
    subscribe_many(sessions, 7, user_ids)
    subscribe_many(sessions, 8, [1, 2, 4])  # somebody else's channel
    with sessions() as db:
        ranges = channel_fanout.plan_ranges(db, 7)
    found = [[u for u in user_ids if after < u and (until is None or u <= until)] for after, until in ranges]
    assert sum(found, []) == user_ids and max(map(len, found)) <= 10

def test_a_post_reaches_subscribers_on_any_gateway(client, channel, sessions, cassandra, redis, monkeypatch):
    # In production the workers are separate processes, so their manager has no sockets
    monkeypatch.setattr(channel_fanout, "manager", ConnectionManager())
    monkeypatch.setattr(channel_fanout, "BATCH_SIZE", 1)
    subscribe_many(sessions, channel, [3])  # Eve, on another gateway
    redis.set("conn:3:tablet", "gateway-b")
    redis.sadd("devices:3", "tablet")
    other_gateway = redis.pubsub()
    other_gateway.subscribe("gateway-bulk:gateway-b")
    other_gateway.get_message(timeout=1)

    group = "-"+uuid.uuid4().hex
    workers = [
        client.portal.start_task_soon(kafka_consumer.consume, "fan-out"+group, kafka_fanout_consumer.handle_event),
        client.portal.start_task_soon(lambda: kafka_consumer.consume(
            "channels"+group, channel_fanout.handle_batch, channel_fanout.CHANNEL_BATCHES_TOPIC, channel_fanout.parse_batch)),
    ]
    with client.websocket_connect(ws_url(1)) as alice, client.websocket_connect(ws_url(2)) as bob:
        alice.send_json({"type": "MESSAGE", "chat_id": channel, "content": "big news"})
        alice.receive_json()
        with sessions() as db:
            outbox.relay_batch(db)
        post = bob.receive_json()
        assert (post["type"], post["content"], post["chat_id"]) == ("MESSAGE", "big news", channel)
        payloads = []
        def eve_got_it():
            message = other_gateway.get_message()
            if message:
                payloads.append(json.loads(message["data"]))
            return payloads
        assert wait_for(eve_got_it) and payloads[0]["targets"] == [[3, "tablet"]]
    for worker in workers:
        assert not worker.done()
        worker.cancel()

def test_repeated_job_is_skipped_but_the_next_range_is_not(redis):
    base = {"chat_id": 1, "sender_id": 1, "message_id": str(uuid.uuid4()), "sent_at": datetime.now(timezone.utc).isoformat()}
    handled = []
    async def handler(batch):
        handled.append(batch["after"])
    async def scenario():
        for after, until in ((0, 10), (0, 10), (10, None)):
            raw = json.dumps({**base, "after": after, "until": until})
            await kafka_consumer.process_message("group", raw, handler, channel_fanout.parse_batch)
    asyncio.run(scenario())
    assert handled == [0, 10]

def test_unconfirmed_jobs_are_an_error(monkeypatch):
    """The error stops the offset being committed, so the post is split again instead of half lost."""
    monkeypatch.setattr(kafka_producer, "_publish", lambda topic, messages: {0})
    event = {"chat_id": 1, "sender_id": 1, "message_id": uuid.uuid4(), "sent_at": datetime.now(timezone.utc)}
    with pytest.raises(RuntimeError, match="1 of 2"):
        kafka_producer.publish_channel_batches(event, [(0, 10), (10, None)])

def test_a_chat_message_overtakes_a_channel_post(monkeypatch):
    """Both are sent by one gateway. The post is far bigger and starts first."""
    order = []
    class Socket:
        def __init__(self, name):
            self.name = name
        async def send_json(self, envelope):
            order.append(self.name)
    gateway = ConnectionManager()
    gateway.local_connection = {(n, "phone"): Socket("post") for n in range(1000)}
    gateway.local_connection[(5000, "phone")] = Socket("chat")
    async def scenario():
        bulk = asyncio.create_task(gateway._on_bulk_payload({"targets": [[n, "phone"] for n in range(1000)], "envelope": {}}))
        while not order:
            await asyncio.sleep(0)
        await gateway._on_chat_payload({"user_id": 5000, "device_id": "phone", "envelope": {}})
        await bulk
    asyncio.run(scenario())
    assert order.index("chat") <= 200 and len(order) == 1001

def test_a_stuck_phone_does_not_hold_up_the_others(monkeypatch):
    monkeypatch.setattr(connection_manager, "BULK_SEND_SECONDS", 0.05)
    reached = []
    class Socket:
        def __init__(self, user_id):
            self.user_id = user_id
        async def send_json(self, envelope):
            if self.user_id == 0:
                await asyncio.sleep(60)
            reached.append(self.user_id)
    gateway = ConnectionManager()
    gateway.local_connection = {(n, "phone"): Socket(n) for n in range(200)}
    payload = {"targets": [[n, "phone"] for n in range(200)], "envelope": {}}
    asyncio.run(asyncio.wait_for(gateway._on_bulk_payload(payload), 5))
    assert sorted(reached) == list(range(1, 200))
