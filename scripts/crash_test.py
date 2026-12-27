"""Kills the outbox relay at the worst moments and checks that no accepted message is lost.

Part 1 crashes it at each step between "accepted" and "finished". Part 2 kills it at random moments
while messages keep arriving. Run with the whole system up:
    python -m scripts.crash_test
"""
import asyncio
import json
import subprocess
import sys
import uuid
from contextlib import AsyncExitStack
from confluent_kafka import Consumer, TopicPartition

from app.cassandra_db import get_chat_history
from app.config import KAFKA_BOOTSTRAP_SERVERS, MESSAGE_EVENTS_TOPIC
from scripts.crashing_relay import EXIT_CODE
from scripts.live import GATEWAYS, Client, compose, make_pairs, sql, steady, table, wait_until

CRASH_POINTS = ["before Cassandra", "between Cassandra and Kafka", "after Kafka, before the commit"]
MESSAGES_PER_POINT = 20
KILLS = 5
MESSAGES_PER_SECOND = 50
SENDERS = 10  # nobody may send that fast alone, see app/rate_limit.py

def end_offsets():
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": "crash-test-"+uuid.uuid4().hex})
    try:
        partitions = consumer.list_topics(MESSAGE_EVENTS_TOPIC, timeout=10).topics[MESSAGE_EVENTS_TOPIC].partitions
        return {p: consumer.get_watermark_offsets(TopicPartition(MESSAGE_EVENTS_TOPIC, p), timeout=10)[1]
                for p in partitions}
    finally:
        consumer.close()

def count_events(chat_ids:set, start:dict):
    """How many Kafka events these chats have since the start offsets. Repeats count."""
    end = end_offsets()
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": "crash-test-"+uuid.uuid4().hex,
                         "enable.auto.commit": False})
    total = 0
    try:
        for partition in end:
            position = start[partition]
            if position == end[partition]:
                continue
            consumer.assign([TopicPartition(MESSAGE_EVENTS_TOPIC, partition, position)])
            while position < end[partition]:
                msg = consumer.poll(10)
                if msg is None or msg.error():
                    raise RuntimeError("Could not read Kafka")
                position = msg.offset() + 1
                total += json.loads(msg.value())["chat_id"] in chat_ids
    finally:
        consumer.close()
    return total

async def result_row(name:str, chats:list, texts:list, offsets:dict):
    """chats holds (sender, receiver, chat_id). Every text was sent once, in one of them."""
    def acked():
        return {text for sender, _, _ in chats for text in sender.acked}
    def received():
        return {text for _, receiver, _ in chats for text in receiver.received}
    everything_arrived = await wait_until(lambda: len(received()) == len(texts), 60)
    await asyncio.sleep(1)  # Time for a wrong extra copy to show up

    ids = {chat_id for _, _, chat_id in chats}
    unpublished = int(sql(f"SELECT count(*) FROM outbox_events WHERE published_at IS NULL "
                          f"AND chat_id IN ({','.join(map(str, ids))})")[0][0])
    history = [row for chat_id in ids for row in await asyncio.to_thread(get_chat_history, chat_id, 100_000)]
    events = await asyncio.to_thread(count_events, ids, offsets)
    lost = len(acked() - received())
    passed = (everything_arrived and lost == 0 and unpublished == 0 and len(acked()) == len(texts)
              and sorted(row.content for row in history) == sorted(texts))
    return [name, len(acked()), len(history), events, len(received()),
            sum(r.copies for _, r, _ in chats) - len(received()), lost, "pass" if passed else "FAIL"]

async def crash_at(point:str, pair:tuple):
    sender_user, receiver_user, chat_id = pair
    offsets = await asyncio.to_thread(end_offsets)
    async with Client(sender_user, GATEWAYS[0]) as sender, Client(receiver_user, GATEWAYS[1]) as receiver:
        # The healthy relay is stopped, so these wait in the outbox for the rigged one
        texts = [f"{point} {n}" for n in range(MESSAGES_PER_POINT)]
        for text in texts:
            await sender.send(chat_id, text)
        if not await wait_until(lambda: len(sender.acked) == len(texts), 15):
            raise RuntimeError("Not every message was accepted")

        crash = await asyncio.to_thread(subprocess.run, [
            "docker", "compose", "run", "--rm", "-T", "--no-deps", "relay", "python", "-m", "scripts.crashing_relay", point
        ], capture_output=True, text=True, timeout=60)
        if crash.returncode != EXIT_CODE:
            raise RuntimeError("The relay didn't crash where it should:\n"+crash.stdout+crash.stderr)

        await asyncio.to_thread(compose, "start", "relay")
        row = await result_row("Crash "+point, [(sender, receiver, chat_id)], texts, offsets)
        await asyncio.to_thread(compose, "stop", "relay")
        return row

async def kill_at_random(pairs:list):
    offsets = await asyncio.to_thread(end_offsets)
    async with AsyncExitStack() as sockets:
        chats = [(await sockets.enter_async_context(Client(sender, GATEWAYS[0])),
                  await sockets.enter_async_context(Client(receiver, GATEWAYS[1])), chat_id)
                 for sender, receiver, chat_id in pairs]
        texts, sending = [], True
        async def keep_sending():
            async for n in steady(MESSAGES_PER_SECOND):
                if not sending:
                    return
                sender, _, chat_id = chats[n % len(chats)]
                texts.append(f"random {n}")
                await sender.send(chat_id, texts[-1])
        sender_task = asyncio.create_task(keep_sending())
        for _ in range(KILLS):
            await asyncio.to_thread(compose, "start", "relay")
            await asyncio.sleep(1.5)
            await asyncio.to_thread(compose, "kill", "relay")
        sending = False
        await sender_task
        await asyncio.to_thread(compose, "start", "relay")
        if not await wait_until(lambda: sum(len(s.acked) for s, _, _ in chats) == len(texts), 15):
            raise RuntimeError("Not every message was accepted")
        return await result_row(f"{KILLS} random kills while sending", chats, texts, offsets)

async def main():
    pairs = await make_pairs(len(CRASH_POINTS)+SENDERS)
    compose("stop", "relay")
    try:
        rows = [await crash_at(point, pair) for point, pair in zip(CRASH_POINTS, pairs)]
        rows.append(await kill_at_random(pairs[len(CRASH_POINTS):]))
    finally:
        compose("start", "relay")
    print(table(["Test", "Accepted (ACK)", "In Cassandra", "Kafka events", "Received", "Shown twice", "Lost", "Result"], *rows))
    return all(row[-1] == "pass" for row in rows)

if __name__ == "__main__":
    sys.exit(0 if asyncio.run(main()) else 1)
