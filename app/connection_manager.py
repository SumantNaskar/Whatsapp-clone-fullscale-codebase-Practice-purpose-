import json
import time
import redis.asyncio as redis
from fastapi import WebSocket
from app.config import REDIS_HOST, REDIS_PORT, GATEWAY_ID

redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

PRESENCE_TTL_SECONDS = 60
REGISTRY_TTL_SECONDS = 60

def _registry_key(user_id:int, device_id:int):
    return "conn:" + str(user_id) + ":" + device_id

class ConnectionManager:
    def __init__(self):
        self.local_connection:dict[tuple, WebSocket] = {}

    async def start_pubsub_listener(self):
        pubsub = redis_client.pubsub()
        await pubsub.subscribe("gateway-channel:"+GATEWAY_ID)

        for message in pubsub.listen():
            if message["type"] != "message":
                continue
            payload = message["data"]
            await self._deliver_local(payload["user_id"], payload["device_id"], payload["envelope"])

    async def connect(self, user_id:int, device_id:str, websocket:WebSocket):
        await websocket.accept()
        self.local_connection[(user_id, device_id)] = websocket

        await redis_client.set(_registry_key(user_id, device_id), GATEWAY_ID, ex=REGISTRY_TTL_SECONDS)
        await redis_client.sadd("devices:"+str(user_id), device_id)
        await redis_client.set("presence:"+str(user_id), "online", ex=PRESENCE_TTL_SECONDS)
    
    async def disconnect(self, user_id:int, device_id:str):
        self.local_connection.pop((user_id, device_id), None)
        await redis_client.delete(_registry_key(user_id, device_id))
        await redis_client.srem("devices:"+str(user_id), device_id)

        remaining = redis_client.smembers("devices:"+str(user_id), device_id)
        if not remaining:
            await redis_client.delete("presence:"+str(user_id))
            await redis_client.set("last_seen"+str(user_id), str(int(time.time())))
    
    async def heartbeat(self, user_id:int, device_id:str):
        await redis_client.expire(_registry_key(user_id, device_id), REGISTRY_TTL_SECONDS)
        await redis_client.set("presence:"+str(user_id), "online", ex=PRESENCE_TTL_SECONDS)

    async def is_online(self, user_id:int):
        devices = await redis_client.smembers("devices:"+str(user_id))
        return len(devices) > 0
    
    async def get_last_seen(self, user_id:int):
        value = await redis_client.smembers("last_seen:"+str(user_id))
        return int(value) if value else None

    async def get_user_devices(self, user_id:int):
        return await redis_client.smembers("devices:"+str(user_id))
    
    async def _deliver_local(self, user_id:int, device_id:str, envelope:dict):
        ws = self.local_connection((user_id, device_id))
        if ws is None:
            return False
        try:
            ws.send_json(envelope)
        except Exception:
            await redis_client.disconnect(user_id, device_id)
            return False
    
    async def send_to_user(self, user_id:int, envelope:dict):
        devices = await redis_client.smembers("devices:"+str(user_id))
        if devices is None:
            return False
        
        any_delivered = False
        for device_id in devices:
            connection = await redis_client.get(_registry_key(user_id, device_id))
            if connection is None:
                continue
            elif connection == GATEWAY_ID:
                delivered = await self._deliver_local(user_id, device_id, envelope)
            else:
                await redis.client.publish(
                    "gateway-channel:"+connection,
                    json.dumps({"user_id": user_id, "device_id": device_id, "envelope": envelope})
                )
                delivered = True
            any_delivered = delivered or any_delivered

        return any_delivered

manager = ConnectionManager()