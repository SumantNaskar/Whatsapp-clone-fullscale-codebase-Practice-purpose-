"""Concepts: failing closed, cross-gateway routing, failure detection, authorisation."""
import asyncio
import json
import uuid
import pytest
from starlette.websockets import WebSocketDisconnect
from app import connection_manager, models, websocket
from app.connection_manager import manager
from tests.conftest import connect, token, wait_for

@pytest.mark.parametrize("first", [
    {"type": "AUTH", "token": "bad", "device_id": "phone"},
    {"type": "AUTH", "token": token(1), "device_id": ""},
    {"type": "AUTH", "device_id": "phone"},
    {"type": "PING"},
    {"type": "MESSAGE", "chat_id": 1, "content": "hi"},
])
def test_nothing_works_before_a_valid_login(client, redis, sessions, first):
    with client.websocket_connect("/ws") as stranger:
        stranger.send_json(first)
        with pytest.raises(WebSocketDisconnect) as closed:
            stranger.receive_json()
    assert closed.value.code == 4001
    assert redis.keys("*") == []
    with sessions() as db:
        assert db.query(models.OutboxEvent).count() == 0

def test_a_silent_stranger_is_disconnected(client, redis, monkeypatch):
    monkeypatch.setattr(websocket, "AUTH_SECONDS", 0.1)
    with client.websocket_connect("/ws") as stranger:
        with pytest.raises(WebSocketDisconnect) as closed:
            stranger.receive_json()
    assert closed.value.code == 4001

def test_a_token_in_the_url_is_worth_nothing(client, monkeypatch):
    monkeypatch.setattr(websocket, "AUTH_SECONDS", 0.1)
    with client.websocket_connect(f"/ws?token={token(1)}&device_id=phone") as old_app:
        with pytest.raises(WebSocketDisconnect):
            old_app.receive_json()

def test_a_binary_message_keeps_the_connection(client):
    with connect(client, 1) as alice:
        alice.send_bytes(b"\x00\xff")
        assert alice.receive_json()["detail"] == "Malformed envelope"
        alice.send_json({"type": "PING"})
        assert alice.receive_json() == {"type": "PONG"}

def test_ping_revives_an_expired_registration(client, redis):
    with connect(client, 1) as alice:
        redis.delete("conn:1:phone")
        alice.send_json({"type": "PING"})
        assert alice.receive_json() == {"type": "PONG"}
        assert redis.ttl("conn:1:phone") > 0

@pytest.mark.parametrize("raw", ["not json", "[]", '{"type": "MESSAGE", "chat_id": 1, "content": "a\\u0000b"}', '{"type": "NOPE"}', '{"type": "MESSAGE", "chat_id": 1}'])
def test_malformed_envelope_keeps_the_connection(client, raw):
    with connect(client, 1) as alice:
        alice.send_text(raw)
        assert alice.receive_json()["type"] == "ERROR"
        alice.send_json({"type": "PING"})
        assert alice.receive_json() == {"type": "PONG"}

@pytest.mark.parametrize("envelope", [
    {"type": "MESSAGE", "chat_id": 1, "content": "hi"},
    {"type": "TYPING", "chat_id": 1},
    {"type": "RECEIPT", "chat_id": 1, "msg_id": str(uuid.uuid4()), "sent_at": "2026-01-01T00:00:00Z", "status": "READ"},
])
def test_non_member_is_refused(client, envelope):
    with connect(client, 3) as eve:
        eve.send_json(envelope)
        assert eve.receive_json()["detail"] == "Not a member of this chat"

def test_typing_goes_to_the_other_member(client):
    with connect(client, 1) as alice, connect(client, 2) as bob:
        bob.send_json({"type": "TYPING", "chat_id": 1})
        assert alice.receive_json() == {"type": "TYPING", "chat_id": 1, "user_id": 2}

def test_message_for_another_gateway_goes_through_redis(client, redis):
    redis.sadd("devices:2", "phone")
    redis.set("conn:2:phone", "gateway-b")
    gateway_b = redis.pubsub()
    gateway_b.subscribe("gateway-channel:gateway-b")
    gateway_b.get_message(timeout=1)
    assert client.portal.call(manager.send_to_user, 2, {"type": "X"})
    assert json.loads(gateway_b.get_message(timeout=2)["data"])["envelope"] == {"type": "X"}

def test_message_from_another_gateway_reaches_the_socket(client, redis):
    with connect(client, 1) as alice:
        redis.publish("gateway-channel:gateway-local",
                      json.dumps({"user_id": 1, "device_id": "phone", "envelope": {"type": "X"}}))
        assert alice.receive_json() == {"type": "X"}

def test_device_on_a_crashed_gateway_is_offline(client, redis):
    redis.sadd("devices:2", "phone")  # its conn: key has expired
    assert client.portal.call(manager.is_online, 2) is False

def test_disconnect_cleans_up_and_records_last_seen(client, redis):
    with connect(client, 1):
        pass
    assert wait_for(lambda: redis.get("last_seen:1"))
    assert not redis.keys("conn:*") and not redis.keys("devices:*")
    assert client.portal.call(manager.get_last_seen, 1) > 0

def test_reconnecting_replaces_the_old_socket(client, redis):
    with connect(client, 1) as old, connect(client, 1) as new:
        with pytest.raises(WebSocketDisconnect):
            old.receive_json()
        new.send_json({"type": "PING"})
        assert new.receive_json() == {"type": "PONG"}
        assert redis.exists("conn:1:phone") and client.portal.call(manager.send_to_user, 1, {"type": "X"})
        assert new.receive_json() == {"type": "X"}

def test_socket_is_registered_before_ready(redis):
    """Otherwise a message sent in between goes to the old gateway, and the client never misses it."""
    registered_at_ready = []
    class Socket:
        async def send_json(self, envelope):
            assert envelope == {"type": "READY"} and manager.local_connection[(2, "phone")] is self
            registered_at_ready.append(redis.get("conn:2:phone"))
    manager = connection_manager.ConnectionManager()
    asyncio.run(manager.connect(2, "phone", Socket(), "login"))
    assert registered_at_ready == ["gateway-local"]

def test_listener_recovers_when_redis_drops(client, redis, monkeypatch):
    broken = connection_manager.ConnectionManager()
    attempts = []
    real_client = connection_manager.redis_client
    class Flaky:
        def pubsub(self):
            attempts.append(1)
            if len(attempts) == 1:
                raise connection_manager.redis.ConnectionError("down")
            return real_client.pubsub()
    monkeypatch.setattr(connection_manager, "redis_client", Flaky())
    listener = client.portal.start_task_soon(broken.start_pubsub_listener)
    assert wait_for(lambda: redis.pubsub_numsub("gateway-channel:gateway-local")[0][1] == 2)
    listener.cancel()

def test_health_names_the_gateway(client):
    assert client.get("/health").json() == {"status": "ok", "gateway": "gateway-local"}

def test_a_device_that_moves_to_another_gateway_loses_its_old_socket(client, redis):
    with connect(client, 1) as old:
        redis.set("conn:1:phone", "gateway-b")  # what the other gateway does
        redis.publish("gateway-control", json.dumps({"moved": [1, "phone"]}))
        with pytest.raises(WebSocketDisconnect) as closed:
            old.receive_json()
        assert closed.value.code == 4000
    assert redis.get("conn:1:phone") == "gateway-b" and redis.smembers("devices:1") == {"phone"}

def test_the_old_socket_cannot_claim_the_device_back(client, redis):
    with connect(client, 1) as old:
        redis.set("conn:1:phone", "gateway-b")
        old.send_json({"type": "PING"})
        with pytest.raises(WebSocketDisconnect):
            while True:
                old.receive_json()
    assert redis.get("conn:1:phone") == "gateway-b"

def test_moving_here_tells_the_other_gateways_and_a_late_notice_is_ignored(client, redis):
    listener = redis.pubsub()
    listener.subscribe("gateway-control")
    listener.get_message(timeout=2)
    redis.set("conn:1:phone", "gateway-b")
    with connect(client, 1) as phone:
        # Our own gateway hears it too, and must not close the new socket
        assert json.loads(listener.get_message(timeout=2)["data"]) == {"moved": [1, "phone"]}
        phone.send_json({"type": "PING"})
        assert phone.receive_json() == {"type": "PONG"}
