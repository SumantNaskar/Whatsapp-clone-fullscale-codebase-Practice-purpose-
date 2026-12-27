"""Sends one message from Alice on gateway A to Bob on gateway B, then looks for it in every store.

Start everything with "docker compose up -d --build", then run:
    python -m scripts.check_two_gateways
"""
import asyncio
import json
import sys
import uuid
from datetime import datetime
import httpx
from confluent_kafka import Consumer, TopicPartition
from websockets.asyncio.client import connect

from app.cassandra_db import get_message
from app.config import KAFKA_BOOTSTRAP_SERVERS, MESSAGE_EVENTS_TOPIC
from app.connection_manager import redis_client
from scripts.demo import register, socket_url

GATEWAY_A = "http://127.0.0.1:8001"
GATEWAY_B = "http://127.0.0.1:8002"

results = []

def check(where:str, what:str, passed:bool):
    results.append(passed)
    print(f"  {'PASS' if passed else 'FAIL'}  {where:<10} {what}")

def find_in_kafka(message_id:str):
    """Read the topic from the start, in a group of our own, so the app's offsets don't move."""
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": "check-"+uuid.uuid4().hex,
                         "enable.auto.commit": False})
    found = []
    try:
        for partition in consumer.list_topics(MESSAGE_EVENTS_TOPIC, timeout=10).topics[MESSAGE_EVENTS_TOPIC].partitions:
            start, end = consumer.get_watermark_offsets(TopicPartition(MESSAGE_EVENTS_TOPIC, partition), timeout=10)
            # The message was sent a moment ago, so it must be near the end
            position = max(start, end-1000)
            if position == end:
                continue
            consumer.assign([TopicPartition(MESSAGE_EVENTS_TOPIC, partition, position)])
            while position < end:
                msg = consumer.poll(10)
                if msg is None or msg.error():
                    raise RuntimeError("Could not read Kafka")
                position = msg.offset() + 1
                if json.loads(msg.value())["message_id"] == message_id:
                    found.append((partition, msg.offset(), msg.key().decode()))
    finally:
        consumer.close()
    return found

async def main():
    alice, bob = register(GATEWAY_A, "alice"), register(GATEWAY_B, "bob")
    response = httpx.post(GATEWAY_A+"/chats", json={"member_usernames": [bob["username"]]},
                          headers={"Authorization": "Bearer "+alice["access_token"]})
    response.raise_for_status()
    chat_id = response.json()["id"]
    text = "Hello across gateways "+uuid.uuid4().hex[:6]

    # Listen in on the channel that gateway B gets its messages from
    async with redis_client.pubsub() as wiretap:
        await wiretap.subscribe("gateway-channel:gateway-b")
        async with connect(socket_url(GATEWAY_A, alice)) as a, connect(socket_url(GATEWAY_B, bob)) as b:
            homes = [await redis_client.get(f"conn:{u['user_id']}:demo") for u in (alice, bob)]

            await a.send(json.dumps({"type": "MESSAGE", "chat_id": chat_id, "content": text,
                                     "client_msg_id": str(uuid.uuid4())}))
            ack = json.loads(await asyncio.wait_for(a.recv(), 15))
            received = json.loads(await asyncio.wait_for(b.recv(), 30))

            overheard = None
            async with asyncio.timeout(5):
                async for item in wiretap.listen():
                    if item["type"] == "message" and text in item["data"]:
                        overheard = json.loads(item["data"])
                        break

    message_id = ack["msg_id"]
    print(f"\nMessage {message_id} in chat {chat_id}\n")
    check("WebSocket", f"Bob received {received['content']!r}",
          received["content"] == text and received["message_id"] == message_id)
    check("Redis", f"Alice's socket is on {homes[0]}, Bob's is on {homes[1]}", homes == ["gateway-a", "gateway-b"])
    check("Redis", "it was routed through gateway-channel:gateway-b", overheard["user_id"] == bob["user_id"])

    found = await asyncio.to_thread(find_in_kafka, message_id)
    place = f"partition {found[0][0]}, offset {found[0][1]}" if found else "nowhere"
    check("Kafka", f"one event, at {place}, keyed by the chat id", len(found) == 1 and found[0][2] == str(chat_id))

    row = await asyncio.to_thread(get_message, chat_id, uuid.UUID(message_id), datetime.fromisoformat(ack["sent_at"]))
    check("Cassandra", f"stored with status {row.status if row else None}",
          row is not None and row.content == text and row.sender_id == alice["user_id"])
    await redis_client.aclose()

if __name__ == "__main__":
    asyncio.run(main())
    sys.exit(0 if all(results) else 1)
