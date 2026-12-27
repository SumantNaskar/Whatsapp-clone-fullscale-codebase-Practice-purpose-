"""Finds which gateway holds a user's socket, and gets a message to it.

A socket lives in the memory of one process, so other processes can't write to it. Redis holds
the shared part:

    conn:{user}:{device}       which gateway has the socket; expires unless the client pings
    devices:{user}             every device that has connected; never expires
    last_seen:{user}           Unix time of the last disconnect
    gateway-channel:{gateway}  Pub/Sub channel each gateway listens on, for chats
    gateway-bulk:{gateway}     the same for channel posts, so they can't hold up chats
    gateway-control            every gateway listens: login sessions that have ended, devices that moved
"""
import asyncio
import json
import time
import redis.asyncio as redis
from fastapi import WebSocket
from app import metrics, tracing
from app.config import REDIS_HOST, REDIS_PORT, GATEWAY_ID
from app.logs import fields, log

# The default pool raises an error when all its connections are busy. In a rush that drops sockets,
# and their cleanup needs Redis too, which makes the rush worse. This one makes callers wait instead.
redis_client = redis.Redis(connection_pool=redis.BlockingConnectionPool(
    host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, max_connections=50, timeout=None
))

# Clients must send PING more often than this, or they count as offline
REGISTRY_TTL_SECONDS = 60

# A channel post is written to this many sockets before other work on the gateway gets a turn
BULK_CHUNK = 50
# How long one chunk waits for slow phones. They can still find the post in the history
BULK_SEND_SECONDS = 1

# A socket whose device has moved to another gateway must not claim it back. Looking and writing in two steps
# would leave a gap in which the device can move
KEEP_IF_MINE = """
local owner = redis.call('GET', KEYS[1])
if owner and owner ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 1
"""

def _registry_key(user_id:int, device_id:str):
    return "conn:" + str(user_id) + ":" + device_id

class ConnectionManager:
    def __init__(self):
        self.local_connection:dict[tuple, WebSocket] = {}
        self.sessions:dict[tuple, str] = {}   # which login each local socket belongs to

    async def start_pubsub_listener(self):
        # Separate lanes. With one, a chat message would wait behind every channel batch before it
        await asyncio.gather(
            self._listen("gateway-channel:"+GATEWAY_ID, self._on_chat_payload),
            self._listen("gateway-bulk:"+GATEWAY_ID, self._on_bulk_payload),
            self._listen("gateway-control", self._on_control_payload)
        )

    async def close_session(self, session_id):
        """Close a login's sockets, on whichever gateway they are."""
        await redis_client.publish("gateway-control", json.dumps({"ended": str(session_id)}))

    async def _on_control_payload(self, payload:dict):
        if "moved" in payload:
            user_id, device_id = payload["moved"]
            # Look again: it may have come back here while this notice was on its way
            if await redis_client.get(_registry_key(user_id, device_id)) != GATEWAY_ID:
                await self._drop_replaced(user_id, device_id)
            return
        ended = [key for key, session_id in self.sessions.items() if session_id == payload["ended"]]
        for key in ended:
            websocket = self.local_connection[key]
            await self.disconnect(*key, websocket)
            try:
                await websocket.close(4001)
            except Exception:
                pass  # It was already gone

    async def _on_chat_payload(self, payload:dict):
        # Fields added later, like this one, may be missing while old and new versions run side by side
        with tracing.resume(payload.get("traceparent"), "deliver"):
            envelope = payload["envelope"]
            written = await self._deliver_local(payload["user_id"], payload["device_id"], envelope)
            if "event_id" in envelope:   # not for typing notices and receipts
                log.info("Delivered" if written else "Socket was gone", extra=fields(
                    event_id=envelope["event_id"], user_id=payload["user_id"], device_id=payload["device_id"]))

    async def _on_bulk_payload(self, payload:dict):
        targets = payload["targets"]
        # One span for the whole batch. One per reader would make a trace of 50,000 spans
        with tracing.resume(payload.get("traceparent"), "deliver batch", sockets=len(targets)):
            await self._deliver_many(targets, payload["envelope"])
            log.info("Delivered a batch", extra=fields(event_id=payload["envelope"].get("event_id"), sockets=len(targets)))

    async def _deliver_many(self, targets:list, envelope:dict):
        for start in range(0, len(targets), BULK_CHUNK):
            sends = [asyncio.create_task(self._deliver_local(user_id, device_id, envelope))
                     for user_id, device_id in targets[start:start+BULK_CHUNK]]
            # Waiting hands control to the event loop, which is when chats get their turn
            _, too_slow = await asyncio.wait(sends, timeout=BULK_SEND_SECONDS)
            for send in too_slow:
                send.cancel()

    async def _listen(self, channel:str, handle_payload):
        while True:
            try:
                async with redis_client.pubsub() as pubsub:
                    await pubsub.subscribe(channel)
                    async for message in pubsub.listen():
                        if message["type"] != "message":
                            continue
                        await handle_payload(json.loads(message["data"]))
            except redis.RedisError as e:
                # Without this, one Redis restart would leave the gateway deaf until redeployed
                log.warning("Pubsub listener lost Redis, reconnecting", extra=fields(channel=channel, reason=repr(e)))
                await asyncio.sleep(1)

    async def connect(self, user_id:int, device_id:str, websocket:WebSocket, session_id):
        # Register first, say READY second. After READY the client loads its history and trusts the
        # socket for everything newer. If messages were still being routed to its old gateway,
        # one could arrive after the history was read and before the switch, and nobody would notice.
        key = (user_id, device_id)
        replaced = self.local_connection.get(key)
        self.local_connection[key] = websocket
        self.sessions[key] = str(session_id)
        before = await redis_client.set(_registry_key(user_id, device_id), GATEWAY_ID, ex=REGISTRY_TTL_SECONDS, get=True)
        if before not in (None, GATEWAY_ID):
            # The old socket is on another gateway, which can't know that it has been replaced
            await redis_client.publish("gateway-control", json.dumps({"moved": [user_id, device_id]}))
        await redis_client.sadd("devices:"+str(user_id), device_id)
        await websocket.send_json({"type": "READY"})

        if replaced is not None:
            try:
                await replaced.close(4000)
            except Exception:
                pass  # It was already dead, which is why the client reconnected

    async def disconnect(self, user_id:int, device_id:str, websocket:WebSocket):
        # After a quick reconnect, the old socket's cleanup must not remove the new socket
        if self.local_connection.get((user_id, device_id)) is not websocket:
            return
        del self.local_connection[(user_id, device_id)]
        self.sessions.pop((user_id, device_id), None)

        # The device may already have reconnected through another gateway
        if await redis_client.get(_registry_key(user_id, device_id)) in (GATEWAY_ID, None):
            await redis_client.delete(_registry_key(user_id, device_id))
            await redis_client.srem("devices:"+str(user_id), device_id)

        if not await self.is_online(user_id):
            await redis_client.set("last_seen:"+str(user_id), str(int(time.time())))

    async def heartbeat(self, user_id:int, device_id:str):
        """False if the device is connected elsewhere. Its socket here is closed then."""
        # SET, not EXPIRE: that can't bring back a key that already timed out
        mine = await redis_client.eval(KEEP_IF_MINE, 1, _registry_key(user_id, device_id), GATEWAY_ID, REGISTRY_TTL_SECONDS)
        if not mine:
            await self._drop_replaced(user_id, device_id)  # the notice about it got lost
        return bool(mine)

    async def _drop_replaced(self, user_id:int, device_id:str):
        """Close a socket whose device is connected elsewhere now. The registry is about the new one, so leave it."""
        websocket = self.local_connection.pop((user_id, device_id), None)
        self.sessions.pop((user_id, device_id), None)
        if websocket is not None:
            try:
                await websocket.close(4000)
            except Exception:
                pass  # It was already gone

    async def is_online(self, user_id:int):
        # The devices set never expires, so it can list devices from a crashed gateway.
        # The conn: keys do expire, so only they prove a device is still connected.
        devices = await redis_client.smembers("devices:"+str(user_id))
        if not devices:
            return False
        return await redis_client.exists(*[_registry_key(user_id, d) for d in devices]) > 0

    async def get_last_seen(self, user_id:int):
        value = await redis_client.get("last_seen:"+str(user_id))
        return int(value) if value else None

    async def _deliver_local(self, user_id:int, device_id:str, envelope:dict):
        ws = self.local_connection.get((user_id, device_id))
        if ws is None:
            return False
        try:
            await ws.send_json(envelope)
            metrics.record_delivery(envelope)
            return True
        except Exception:
            await self.disconnect(user_id, device_id, ws)
            return False

    async def send_to_user(self, user_id:int, envelope:dict):
        """Send to all of a user's devices. True if at least one gateway took the message."""
        any_delivered = False
        for device_id in await redis_client.smembers("devices:"+str(user_id)):
            gateway = await redis_client.get(_registry_key(user_id, device_id))
            if gateway is None:
                continue
            # Check for the socket itself: the Kafka consumers run in their own process,
            # where GATEWAY_ID can match but the sockets live in the API process
            if (user_id, device_id) in self.local_connection and gateway == GATEWAY_ID:
                delivered = await self._deliver_local(user_id, device_id, envelope)
            else:
                receivers = await redis_client.publish(
                    "gateway-channel:"+gateway,
                    json.dumps({"user_id": user_id, "device_id": device_id, "envelope": envelope,
                                "traceparent": tracing.current()})
                )
                delivered = receivers > 0
            any_delivered = delivered or any_delivered

        return any_delivered

    async def _find_devices(self, user_ids:list):
        """Every connected device of these users, as (user_id, device_id, gateway), in two trips to Redis."""
        if not user_ids:
            return []
        async with redis_client.pipeline(transaction=False) as pipe:
            for user_id in user_ids:
                pipe.smembers("devices:"+str(user_id))
            devices = await pipe.execute()
        known = [(user_id, device_id) for user_id, ids in zip(user_ids, devices) for device_id in ids]
        if not known:
            return []
        gateways = await redis_client.mget([_registry_key(*device) for device in known])
        return [(*device, gateway) for device, gateway in zip(known, gateways) if gateway is not None]

    async def online_among(self, user_ids:list):
        return {user_id for user_id, _, _ in await self._find_devices(user_ids)}

    async def send_to_many(self, user_ids:list, envelope:dict):
        """Send one envelope to many users in three trips to Redis, instead of several per user."""
        by_gateway = {}
        for user_id, device_id, gateway in await self._find_devices(user_ids):
            by_gateway.setdefault(gateway, []).append((user_id, device_id))
        async with redis_client.pipeline(transaction=False) as pipe:
            for gateway, connected in by_gateway.items():
                pipe.publish("gateway-bulk:"+gateway, json.dumps(
                    {"targets": connected, "envelope": envelope, "traceparent": tracing.current()}))
            await pipe.execute()

manager = ConnectionManager()
# Counted when asked, so it can't drift away from the truth the way adding and subtracting would
metrics.open_sockets.set_function(lambda: len(manager.local_connection))
