"""Tens of thousands of WebSocket clients in little memory. Used by scripts/channel_test.py.

A normal client library keeps several objects and buffers per connection. These clients only connect,
send PING, answer the server's pings, and note when each post arrives, so a small Protocol is enough.
"""
import asyncio
import json
import multiprocessing
import re
import time
from collections import defaultdict

CONNECTS_AT_ONCE = 50
PING_SECONDS = 40
POST_NUMBER = re.compile(rb'"content": ?"post (\d+) ')

def client_frame(opcode:int, payload:bytes):
    # Clients must mask what they send. A mask of zeros is allowed and leaves the bytes as they are
    size = bytes([0x80 | len(payload)]) if len(payload) < 126 else bytes([0x80 | 126]) + len(payload).to_bytes(2, "big")
    return bytes([0x80 | opcode]) + size + b"\0\0\0\0" + payload

PING = client_frame(1, b'{"type": "PING"}')

class Subscriber(asyncio.Protocol):
    def __init__(self, token:str, host:str, arrivals:dict, copies:dict, closed:dict):
        self.request = (f"GET /ws HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").encode()
        self.login = client_frame(1, json.dumps({"type": "AUTH", "token": token, "device_id": "phone"}).encode())
        self.arrivals = arrivals
        self.copies = copies
        self.closed = closed
        self.seen = set()
        self.buffer = b""
        self.open = False
        self.reason = None
        self.loop = asyncio.get_running_loop()
        self.ready = self.loop.create_future()

    def connection_made(self, transport):
        self.transport = transport
        transport.write(self.request)
        self.request = None

    def ping(self):
        # Timed from each client's own start, so the PINGs are as spread out as the connections were
        if self.open:
            self.transport.write(PING)
            self.loop.call_later(PING_SECONDS, self.ping)

    def connection_lost(self, error):
        if self.open:
            self.closed[self.reason or f"no reason given ({error!r})"] += 1
        self.open = False
        if not self.ready.done():
            self.ready.set_exception(ConnectionError("Closed during the handshake"))

    def data_received(self, data:bytes):
        self.buffer += data
        if not self.open:
            head, end, rest = self.buffer.partition(b"\r\n\r\n")
            if not end:
                return
            if b" 101 " not in head.split(b"\r\n")[0]:
                self.transport.close()
                return
            self.open, self.buffer = True, rest
            self.transport.write(self.login)
            self.login = None
        while len(self.buffer) >= 2:
            length, start = self.buffer[1] & 0x7F, 2
            if length == 126:
                if len(self.buffer) < 4:
                    return
                length, start = int.from_bytes(self.buffer[2:4], "big"), 4
            if len(self.buffer) < start+length:
                return
            opcode, payload = self.buffer[0] & 0x0F, self.buffer[start:start+length]
            self.buffer = self.buffer[start+length:]
            if opcode == 9:
                self.transport.write(client_frame(10, payload))
            elif opcode == 8:
                self.reason = f"{int.from_bytes(payload[:2], 'big')} {payload[2:].decode()}"
            elif opcode == 1 and not self.ready.done():
                # The first message is READY. A refused login closes the connection instead
                self.ready.set_result(None)
                self.loop.call_later(PING_SECONDS, self.ping)
            elif opcode == 1 and (post := POST_NUMBER.search(payload)):
                number = int(post[1])
                self.copies[number] += 1
                if number not in self.seen:
                    self.seen.add(number)
                    # On Linux this clock is shared by all processes, so other processes can use it
                    self.arrivals[number].append(time.perf_counter())

async def _swarm(targets:list, pipe):
    arrivals, copies, closed = defaultdict(list), defaultdict(int), defaultdict(int)
    limit = asyncio.Semaphore(CONNECTS_AT_ONCE)
    clients = []

    async def join(host:str, port:int, token:str):
        async with limit:
            for attempt in range(5):
                try:
                    _, client = await asyncio.get_running_loop().create_connection(
                        lambda: Subscriber(token, host, arrivals, copies, closed), host, port)
                    await asyncio.wait_for(client.ready, 30)
                    clients.append(client)
                    return
                except (OSError, TimeoutError):
                    await asyncio.sleep(1+attempt)

    await asyncio.gather(*[join(*target) for target in targets])
    pipe.send(sum(c.open for c in clients))

    while True:
        question = await asyncio.to_thread(pipe.recv)
        if question == "stop":
            return
        if question == "online":
            pipe.send((sum(c.open for c in clients), dict(closed)))
        elif question[0] == "count":
            pipe.send(len(arrivals[question[1]]))
        else:
            pipe.send((arrivals[question[1]], copies[question[1]]))

def _run(targets:list, pipe):
    asyncio.run(_swarm(targets, pipe))

class Swarm:
    """Splits the clients over several processes, and asks all of them the same questions."""

    def __init__(self, targets:list, processes:int):
        context = multiprocessing.get_context("spawn")
        self.pipes, self.processes = [], []
        for n in range(processes):
            ours, theirs = context.Pipe()
            process = context.Process(target=_run, args=(targets[n::processes], theirs), daemon=True)
            process.start()
            self.pipes.append(ours)
            self.processes.append(process)

    def connected(self):
        """Waits until every client has connected or given up."""
        return sum(pipe.recv() for pipe in self.pipes)

    def ask(self, question):
        for pipe in self.pipes:
            pipe.send(question)
        return [pipe.recv() for pipe in self.pipes]

    def stop(self):
        for pipe in self.pipes:
            pipe.send("stop")
        for process in self.processes:
            process.join(20)
