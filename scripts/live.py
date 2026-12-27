"""What the live tests share: test users, their sockets, and tables for the README.

The tests need the whole system running: docker compose up -d --build --wait
"""
import asyncio
import json
import subprocess
import time
import uuid
import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from scripts.demo import socket_url

FRONT_DOOR = "http://127.0.0.1:8000"
GATEWAYS = ["http://127.0.0.1:8001", "http://127.0.0.1:8002"]
# Must be shorter than REGISTRY_TTL_SECONDS in app/connection_manager.py
PING_SECONDS = 20

def compose(*args:str):
    return subprocess.run(["docker", "compose", *args], check=True, capture_output=True, text=True).stdout

def sql(query:str):
    """Run a query in Postgres and return its rows as lists of strings."""
    out = compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "whatsapp_clone", "-At", "-c", query)
    return [line.split("|") for line in out.splitlines() if line]

def percentile(values, percent:int):
    ordered = sorted(values)
    return ordered[min(len(ordered)-1, len(ordered)*percent//100)] if ordered else float("nan")

def table(header:list, *rows:list):
    lines = [header, ["---"]*len(header), *rows]
    return "\n".join("| "+" | ".join(str(cell) for cell in line)+" |" for line in lines)

async def make_pairs(count:int, base_url:str=FRONT_DOOR):
    """Register count pairs of users, each pair sharing a chat. Returns (sender, receiver, chat_id) tuples."""
    # Password hashing is slow on purpose, so only a few at a time
    limit = asyncio.Semaphore(16)
    async with httpx.AsyncClient(base_url=base_url, timeout=60) as http:
        async def register(name:str):
            response = await http.post("/auth/register", json={
                "username": f"{name}-{uuid.uuid4().hex[:12]}", "password": "test-password"})
            response.raise_for_status()
            return response.json()

        async def make_pair():
            async with limit:
                sender, receiver = await register("sender"), await register("receiver")
                response = await http.post("/chats", json={"member_usernames": [receiver["username"]]},
                                           headers={"Authorization": "Bearer "+sender["access_token"]})
                response.raise_for_status()
                return sender, receiver, response.json()["id"]
        return await asyncio.gather(*[make_pair() for _ in range(count)])

class Client:
    """One user's app: stays connected, pings, and records when each ACK and message arrives."""

    def __init__(self, user:dict, base_url:str=FRONT_DOOR):
        self.user = user
        self.base_url = base_url
        self.socket = None
        self.device_id = "demo"
        self.acked = {}      # client_msg_id -> time of the ACK
        self.received = {}   # content -> time it first arrived
        self.copies = 0      # how many messages arrived, repeats included

    async def __aenter__(self):
        self.socket = await connect(socket_url(self.base_url, self.user, self.device_id), open_timeout=30, ping_interval=None)
        self.tasks = [asyncio.create_task(self._read()), asyncio.create_task(self._ping())]
        return self

    async def __aexit__(self, *error):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.socket.close()

    async def _read(self):
        try:
            async for raw in self.socket:
                self.on_envelope(json.loads(raw))
        except ConnectionClosed:
            pass

    def on_envelope(self, envelope:dict):
        now = time.perf_counter()
        if envelope["type"] == "ACK":
            self.acked.setdefault(envelope["client_msg_id"], now)
        elif envelope["type"] == "MESSAGE":
            self.copies += 1
            self.received.setdefault(envelope["content"], now)

    async def _ping(self):
        while True:
            await asyncio.sleep(PING_SECONDS)
            try:
                await self.socket.send('{"type": "PING"}')
            except ConnectionClosed:
                return

    async def send(self, chat_id:int, text:str):
        """The text doubles as the client_msg_id, so it must be unique."""
        await self.socket.send(json.dumps(
            {"type": "MESSAGE", "chat_id": chat_id, "content": text, "client_msg_id": text}))

async def steady(per_second:float):
    """Yield 0, 1, 2... at a fixed rate. Sleeping between sends would drift, because sending takes
    time too and short sleeps are inaccurate, so each number has its own time on the clock."""
    start, n = time.perf_counter(), 0
    while True:
        await asyncio.sleep(max(0, start + n/per_second - time.perf_counter()))
        yield n
        n += 1

async def wait_until(condition, seconds:float):
    deadline = time.perf_counter() + seconds
    while not condition():
        if time.perf_counter() > deadline:
            return False
        await asyncio.sleep(0.05)
    return True
