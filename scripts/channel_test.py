"""Posts to a channel with 50,000 subscribers online, while other people chat.

Measures how long a post takes to reach everyone, and whether the chats slow down meanwhile.
Every subscriber is a real WebSocket. This runs inside Docker, because this many connections need
the containers' own network:
    docker compose run --rm tools python -m scripts.channel_test
    docker compose run --rm tools python -m scripts.channel_test --subscribers 5000 --as-group
"""
import argparse
import asyncio
import sys
import time
import uuid
from contextlib import AsyncExitStack
import httpx
from sqlalchemy import text

from app.auth import create_access_token, hash_password
from app.database import SessionLocal
from scripts.live import Client, make_pairs, percentile, steady, table, wait_until
from scripts.swarm import Swarm

FRONT_DOOR = "http://nginx"
GATEWAYS = ["gateway-a", "gateway-b"]
SWARM_PROCESSES = 4
CHAT_PAIRS = 25
CHAT_RATE = 50
QUIET_SECONDS = 10
GIVE_UP_SECONDS = 120

def add_subscribers(chat_id:int, count:int, as_group:bool):
    """Straight into the database: registering 50,000 people would take hours of password hashing."""
    joining = "chat_members (chat_id, user_id)" if as_group else "channel_subscribers (chat_id, user_id)"
    with SessionLocal() as db:
        user_ids = db.scalars(text(
            "INSERT INTO users (username, password_hash) "
            "SELECT :prefix || n, :hash FROM generate_series(1, :count) n RETURNING id"
        ), {"prefix": f"sub-{uuid.uuid4().hex[:8]}-", "hash": hash_password(uuid.uuid4().hex), "count": count}).all()
        db.execute(text(f"INSERT INTO {joining} SELECT :chat_id, unnest(CAST(:ids AS int[]))"),
                   {"chat_id": chat_id, "ids": user_ids})
        # Each needs a login session, and gives its own id to it so that no list of them is needed
        db.execute(text("INSERT INTO login_sessions (id, user_id) SELECT CAST(lpad(to_hex(u), 32, '0') AS uuid), u "
                        "FROM unnest(CAST(:ids AS int[])) u"), {"ids": user_ids})
        db.commit()
    return user_ids

def create_channel(owner:dict, as_group:bool):
    path, body = ("/chats", {"member_usernames": [], "is_group": True, "title": "Test"}) if as_group \
        else ("/channels", {"title": "Test"})
    response = httpx.post(FRONT_DOOR+path, json=body, headers={"Authorization": "Bearer "+owner["access_token"]})
    response.raise_for_status()
    return response.json()["id"]

class Chatter:
    """Ordinary chats at a steady rate, for as long as the test runs."""

    def __init__(self, chats:list):
        self.chats = chats
        self.sent = {}   # text -> (time, receiver)

    async def run(self):
        async for n in steady(CHAT_RATE):
            sender, receiver, chat_id = self.chats[n % len(self.chats)]
            self.sent[f"chat {n}"] = (time.perf_counter(), receiver)
            await sender.send(chat_id, f"chat {n}")

    async def delivery_times(self, start:float, end:float):
        """For the messages sent in this period."""
        ours = {t: v for t, v in self.sent.items() if start <= v[0] < end}
        await wait_until(lambda: all(t in receiver.received for t, (_, receiver) in ours.items()), GIVE_UP_SECONDS)
        return [receiver.received.get(t, float("inf"))-at for t, (at, receiver) in ours.items()]

def seconds(value:float):
    return f"{value:.2f} s"

def chat_cells(times:list):
    return [f"{percentile(times, p)*1000:.0f} ms" for p in (50, 95, 100)]

async def main(subscribers:int, posts:int, as_group:bool):
    (owner_user, _, _), *pairs = await make_pairs(CHAT_PAIRS+1, FRONT_DOOR)
    chat_id = create_channel(owner_user, as_group)
    user_ids = add_subscribers(chat_id, subscribers, as_group)

    started = time.perf_counter()
    swarm = Swarm([(GATEWAYS[n % 2], 8000, f"/ws?token={create_access_token(user_id, 'sub', uuid.UUID(int=user_id))}&device_id=phone")
                   for n, user_id in enumerate(user_ids)], SWARM_PROCESSES)
    online = await asyncio.to_thread(swarm.connected)
    print(f"{online} of {subscribers} subscribers online after {time.perf_counter()-started:.0f} s", file=sys.stderr)

    async with AsyncExitStack() as sockets:
        chats = [(await sockets.enter_async_context(Client(s, FRONT_DOOR)),
                  await sockets.enter_async_context(Client(r, FRONT_DOOR)), c) for s, r, c in pairs]
        owner = await sockets.enter_async_context(Client(owner_user, FRONT_DOOR))
        chatter = Chatter(chats)
        chatting = asyncio.create_task(chatter.run())

        await asyncio.sleep(2)
        quiet_start = time.perf_counter()
        await asyncio.sleep(QUIET_SECONDS)
        quiet = await chatter.delivery_times(quiet_start, quiet_start+QUIET_SECONDS)
        rows = [["None (chats only)", "", "", "", "", "", *chat_cells(quiet)]]

        passed = online == subscribers
        for number in range(1, posts+1):
            posted_at = time.perf_counter()
            await owner.send(chat_id, f"post {number} "+uuid.uuid4().hex)
            while time.perf_counter() < posted_at+GIVE_UP_SECONDS:
                if sum(await asyncio.to_thread(swarm.ask, ("count", number))) >= online:
                    break
                await asyncio.sleep(0.2)
            answers = await asyncio.to_thread(swarm.ask, ("arrivals", number))
            arrivals = sorted(at-posted_at for times, _ in answers for at in times)
            repeats = sum(copies for _, copies in answers) - len(arrivals)
            busy = await chatter.delivery_times(posted_at, posted_at+arrivals[-1])
            passed = passed and len(arrivals) == online
            rows.append([f"Post {number}", f"{len(arrivals)} of {subscribers}", repeats,
                         *[seconds(percentile(arrivals, p)) for p in (50, 99, 100)], *chat_cells(busy)])
            await asyncio.sleep(2)

        chatting.cancel()
        answers = await asyncio.to_thread(swarm.ask, "online")
    await asyncio.to_thread(swarm.stop)
    print(f"{sum(count for count, _ in answers)} still online at the end", file=sys.stderr)
    for _, closed in answers:
        for reason, count in closed.items():
            print(f"  {count} closed: {reason}", file=sys.stderr)
    print(table(["Channel post", "Reached", "Repeats", "Half reached", "99% reached", "All reached",
                 "Chats meanwhile, median", "Chats, 95%", "Chats, slowest"], *rows))
    return passed

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscribers", type=int, default=50_000)
    parser.add_argument("--posts", type=int, default=3)
    parser.add_argument("--as-group", action="store_true", help="use an ordinary group chat, to compare")
    args = parser.parse_args()
    sys.exit(0 if asyncio.run(main(args.subscribers, args.posts, args.as_group)) else 1)
