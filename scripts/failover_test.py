"""Kills one gateway while people are chatting, and times how long they take to recover.

The gateway gets no warning, so every socket on it drops at once. The clients here do what a real
app must do: reconnect after a short random wait, resend whatever got no ACK, and load the history
to find what they missed. Run with the whole system up:
    python -m scripts.failover_test
"""
import argparse
import asyncio
import random
import subprocess
import sys
import time
from contextlib import AsyncExitStack
import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake

from scripts.demo import socket_url
from scripts.live import FRONT_DOOR, Client, compose, make_pairs, percentile, steady, table, wait_until

VICTIM = "gateway-a"
SECONDS_BEFORE = 5
SECONDS_AFTER = 10
MAX_BACKOFF_SECONDS = 5

class ReconnectingClient(Client):
    def __init__(self, user:dict, chat_id:int, http:httpx.AsyncClient):
        super().__init__(user)
        self.chat_id = chat_id
        self.http = http
        self.unacked = {}        # text -> True, in the order sent
        self.from_history = {}   # content -> time it was found in the history
        self.dropped_at = None
        self.back_at = None

    async def _read(self):
        while True:
            await super()._read()   # returns when the socket closes
            self.dropped_at = self.dropped_at or time.perf_counter()
            await self._reconnect()

    async def _reconnect(self):
        backoff = 0.5
        while True:
            # Random, or everyone who was dropped would come back in the same instant
            await asyncio.sleep(random.uniform(0, backoff))
            try:
                self.socket = await connect(socket_url(self.base_url, self.user), open_timeout=10, ping_interval=None)
                self.back_at = time.perf_counter()
                # The same client_msg_id, so a message whose ACK was lost isn't stored twice
                for text in list(self.unacked):
                    await super().send(self.chat_id, text)
                await self._catch_up()
                return
            except (OSError, TimeoutError, InvalidHandshake, ConnectionClosed, httpx.HTTPError):
                backoff = min(backoff*2, MAX_BACKOFF_SECONDS)

    async def _catch_up(self):
        response = await self.http.get(f"/chats/{self.chat_id}/messages", params={"limit": 200},
                                       headers={"Authorization": "Bearer "+self.user["access_token"]})
        response.raise_for_status()
        now = time.perf_counter()
        for message in response.json():
            if message["sender_id"] != self.user["user_id"] and message["content"] not in self.received:
                self.from_history[message["content"]] = now

    async def _ping(self):
        while True:
            await super()._ping()   # returns when the socket closes
            await asyncio.sleep(1)

    def on_envelope(self, envelope:dict):
        super().on_envelope(envelope)
        if envelope["type"] == "ACK":
            self.unacked.pop(envelope["client_msg_id"], None)

    async def send(self, chat_id:int, text:str):
        self.unacked[text] = True
        try:
            await super().send(chat_id, text)
        except ConnectionClosed:
            pass   # _reconnect sends it again

    def arrival(self, text:str):
        times = [found[text] for found in (self.received, self.from_history) if text in found]
        return min(times, default=None)

async def run_once(name:str, pairs:list, rate:int):
    victim = compose("ps", "-q", VICTIM).strip()
    async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=10) as http, AsyncExitStack() as sockets:
        chats = [(ReconnectingClient(sender, chat_id, http), ReconnectingClient(receiver, chat_id, http), chat_id)
                 for sender, receiver, chat_id in pairs]
        clients = [client for s, r, _ in chats for client in (s, r)]
        # Nginx alternates between the gateways. In a random order, some pairs share a gateway
        for client in random.sample(clients, len(clients)):
            await sockets.enter_async_context(client)

        sent, killed_at, kill = {}, None, None
        async for n in steady(rate):
            if n == rate*SECONDS_BEFORE:
                killed_at = time.perf_counter()
                kill = asyncio.create_task(asyncio.to_thread(
                    subprocess.run, ["docker", "kill", victim], check=True, capture_output=True))
            if n == rate*(SECONDS_BEFORE+SECONDS_AFTER):
                break
            sender, receiver, chat_id = chats[n % len(chats)]
            text = f"{name} {n}"
            sent[text] = (time.perf_counter(), sender, receiver)
            await sender.send(chat_id, text)
        await kill
        await wait_until(lambda: all(text in s.acked and r.arrival(text) for text, (_, s, r) in sent.items()), 30)

        dropped = [c for c in clients if c.dropped_at]
        back = [c.back_at-killed_at for c in dropped if c.back_at]
        lost = sum(text in s.acked and r.arrival(text) is None for text, (_, s, r) in sent.items())
        unsent = sum(text not in s.acked for text, (_, s, _) in sent.items())
        from_history = sum(text not in r.received and r.arrival(text) is not None for text, (_, _, r) in sent.items())
        slowest = max(r.arrival(text)-at for text, (at, _, r) in sent.items() if r.arrival(text))
        # Chats where neither person was on the dead gateway
        others = [r.received[text]-at for text, (at, s, r) in sent.items()
                  if at > killed_at and not s.dropped_at and not r.dropped_at and text in r.received]

        row = [name, f"{len(dropped)} of {len(clients)}",
               f"{percentile(back, 50):.1f} s", f"{percentile(back, 100):.1f} s", f"{slowest:.1f} s", f"{percentile(others, 95)*1000:.0f} ms", len(sent), from_history, lost]
        return row, bool(dropped) and len(back) == len(dropped) and lost == 0 and unsent == 0

async def wait_for_nginx():
    """Nginx only trusts a recovered gateway after a request to it has finished, so make some."""
    async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=10) as http:
        answers = 0
        while answers < 3:
            answers += (await http.get("/health")).json()["gateway"] == VICTIM
            await asyncio.sleep(0.1)

async def main(users:int, rate:int, runs:int):
    pairs = await make_pairs(users//2)
    results = []
    for n in range(1, runs+1):
        try:
            results.append(await run_once(f"Run {n}", pairs, rate))
        finally:
            compose("up", "-d", "--wait", VICTIM)
        await wait_for_nginx()
    print(table(["Run", "Users dropped", "Back online, median", "Back online, last user", "Slowest message",
                 "Other chats, 95%", "Messages sent", "Found in history", "Lost"], *[row for row, _ in results]))
    return all(passed for _, passed in results)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--users", type=int, default=300)
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    sys.exit(0 if asyncio.run(main(args.users, args.rate, args.runs)) else 1)
