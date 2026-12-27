"""Runs the real app code with no servers: SQLite for Postgres, fakeredis for Redis, a small fake
for Cassandra, and the mock broker built into the Kafka client. Only the edges are faked."""
import os
os.environ["SECRET_KEY"] = "test-key"

import time
from contextlib import contextmanager
from unittest.mock import patch
from uuid import UUID

import fakeredis
import pytest
from confluent_kafka import Producer
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

_mock_kafka = Producer({"bootstrap.servers": "ignored", "test.mock.num.brokers": 1})
_broker = next(iter(_mock_kafka.list_topics(timeout=10).brokers.values()))

import app.config
app.config.KAFKA_BOOTSTRAP_SERVERS = f"{_broker.host}:{_broker.port}"

from app import (
    auth, cassandra_db, channel_fanout, connection_manager, kafka_consumer, kafka_fanout_consumer,
    login_limit, main, models, offline_push_consumer, outbox, rate_limit, routes, sync, websocket
)
from app.database import Base, get_db
from tests.fakes import FakeCassandra

def wait_for(condition, seconds=10):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return False

@pytest.fixture
def sessions(tmp_path, monkeypatch):
    """Alice (1) and Bob (2) share chat 1. Eve (3) isn't in it."""
    engine = create_engine(f"sqlite:///{(tmp_path/'test.db').as_posix()}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    for module in (websocket, sync, channel_fanout, kafka_fanout_consumer, offline_push_consumer, outbox):
        monkeypatch.setattr(module, "SessionLocal", factory)
    with factory() as db:
        password_hash = auth.hash_password("password1")
        db.add_all(models.User(username=n, password_hash=password_hash) for n in ("alice", "bob", "eve"))
        db.add_all(models.LoginSession(id=session_of(u), user_id=u) for u in (1, 2, 3))
        db.add(models.Chat(is_group=False))
        db.flush()
        db.add_all(models.ChatMember(chat_id=1, user_id=u) for u in (1, 2))
        db.commit()
    yield factory
    engine.dispose()

@pytest.fixture
def cassandra(monkeypatch):
    fake = FakeCassandra()
    monkeypatch.setattr(cassandra_db, "get_cassandra_session", lambda: fake)
    return fake

@pytest.fixture
def redis(monkeypatch):
    """The app gets an async client; the test gets a normal one on the same fake server."""
    server = fakeredis.FakeServer()
    client = fakeredis.FakeAsyncRedis(server=server, decode_responses=True)
    monkeypatch.setattr(connection_manager, "redis_client", client)
    monkeypatch.setattr(kafka_consumer, "redis_client", client)
    monkeypatch.setattr(rate_limit, "redis_client", client)
    monkeypatch.setattr(login_limit, "redis_client", client)
    return fakeredis.FakeRedis(server=server, decode_responses=True)

@pytest.fixture
def client(sessions, cassandra, redis, monkeypatch):
    def test_db():
        with sessions() as db:
            yield db
    monkeypatch.setitem(main.app.dependency_overrides, get_db, test_db)
    with patch.object(main, "init_db"), patch.object(main, "get_cassandra_session"):
        with TestClient(main.app) as test_client:
            assert wait_for(lambda: redis.pubsub_numsub("gateway-channel:gateway-local")[0][1] == 1)
            yield test_client

def session_of(user_id):
    return UUID(int=user_id)

def token(user_id):
    return auth.create_access_token(user_id, "x", session_of(user_id))

def headers(user_id):
    return {"Authorization": "Bearer "+token(user_id)}

@contextmanager
def connect(client, user_id, device_id="phone"):
    """A socket that has logged in."""
    with client.websocket_connect("/ws") as socket:
        socket.send_json({"type": "AUTH", "token": token(user_id), "device_id": device_id})
        assert socket.receive_json() == {"type": "READY"}
        yield socket
