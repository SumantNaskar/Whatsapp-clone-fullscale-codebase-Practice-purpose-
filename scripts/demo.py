"""Two users chat through a running system, printing every step.

Start the API, the outbox relay and the fan-out consumer first (see README.md), then run:
    python -m scripts.demo
    python -m scripts.demo --bob-url http://127.0.0.1:8001    (Bob on a second gateway)
"""
import argparse
import asyncio
import json
import uuid
import httpx
from websockets.asyncio.client import connect

def register(base_url:str, name:str):
    username = f"{name}-{uuid.uuid4().hex[:6]}"
    response = httpx.post(base_url+"/auth/register", json={"username": username, "password": "demo-password"})
    response.raise_for_status()
    return response.json()

async def open_socket(base_url:str, user:dict, device_id:str="demo", **options):
    """Connect and log in. Use the result with "async with", or close it yourself."""
    socket = await connect(base_url.replace("http", "ws", 1)+"/ws", **options)
    try:
        await socket.send(json.dumps({"type": "AUTH", "token": user["access_token"], "device_id": device_id}))
        # A message that arrives before READY is also in the history, which is read after READY
        while json.loads(await asyncio.wait_for(socket.recv(), 15))["type"] != "READY":
            pass
    except BaseException:
        await socket.close()
        raise
    return socket

async def receive(socket, name:str):
    envelope = json.loads(await asyncio.wait_for(socket.recv(), 15))
    print(f"  {name} <- {envelope}")
    return envelope

async def send(socket, name:str, envelope:dict):
    print(f"  {name} -> {envelope}")
    await socket.send(json.dumps(envelope))

async def main(alice_url:str, bob_url:str):
    alice, bob = register(alice_url, "alice"), register(alice_url, "bob")
    headers = {"Authorization": "Bearer "+alice["access_token"]}
    response = httpx.post(alice_url+"/chats", json={"member_usernames": [bob["username"]]}, headers=headers)
    response.raise_for_status()
    chat_id = response.json()["id"]
    print(f"Alice is on {alice_url}, Bob is on {bob_url}, and they share chat {chat_id}")

    async with await open_socket(alice_url, alice) as a, await open_socket(bob_url, bob) as b:
        print("\n1. Bob types. This only goes through Redis")
        await send(b, "bob  ", {"type": "TYPING", "chat_id": chat_id})
        await receive(a, "alice")

        print("\n2. Alice sends. The ACK means it is committed in Postgres")
        message = {"type": "MESSAGE", "chat_id": chat_id, "content": "Hello Bob!", "client_msg_id": str(uuid.uuid4())}
        await send(a, "alice", message)
        ack = await receive(a, "alice")

        print("\n3. The relay writes to Cassandra and Kafka, and the fan-out consumer reaches Bob")
        received = await receive(b, "bob  ")

        print("\n4. Alice's client retries the same message and gets the same id back")
        await send(a, "alice", message)
        retry = await receive(a, "alice")
        print("  same message id:", retry["msg_id"] == ack["msg_id"])

        print("\n5. Bob reads it")
        await send(b, "bob  ", {
            "type": "RECEIPT", "chat_id": chat_id, "msg_id": received["message_id"],
            "sent_at": received["sent_at"], "status": "READ"
        })
        await receive(a, "alice")

    history = httpx.get(f"{alice_url}/chats/{chat_id}/messages", headers=headers).json()
    marks = httpx.get(f"{alice_url}/chats/{chat_id}/receipts", headers=headers).json()
    read = marks[0]["read_upto"]["msg_id"] == history[-1]["message_id"]
    print(f"\n6. History from Cassandra: {len(history)} message, read by Bob: {read}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--alice-url", default="http://127.0.0.1:8000")
    parser.add_argument("--bob-url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    asyncio.run(main(args.alice_url, args.bob_url))
