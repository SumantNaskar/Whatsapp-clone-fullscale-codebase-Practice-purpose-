"""Concepts: token buckets, atomic read-modify-write, failing open."""
import asyncio
import pytest
from redis.exceptions import ConnectionError
from app import rate_limit
from tests.conftest import ws_url
from tests.test_changes import say

@pytest.fixture
def clock(redis, monkeypatch):
    """The script with Redis's clock replaced by one the test moves."""
    now = [1000.0]
    script = rate_limit.TOKEN_BUCKET
    async def take(user_id=1, cost=1):
        fixed = script.replace("redis.call('TIME')", f"{{'{int(now[0])}', '{round(now[0] % 1 * 1e6)}'}}")
        monkeypatch.setattr(rate_limit, "TOKEN_BUCKET", fixed)
        return await rate_limit.take(user_id, cost)
    take.now = now
    return take

def test_burst_then_steady_rate(clock):
    async def scenario():
        assert [await clock() for _ in range(30)] == [0]*30
        assert await clock() == 100          # one token takes a tenth of a second
        clock.now[0] += 0.05
        assert 49 <= await clock() <= 51     # asking again doesn't start the wait over
        clock.now[0] += 0.06
        assert await clock() == 0
        assert await clock() > 0
        assert await clock(user_id=2) == 0   # everyone has their own bucket
        clock.now[0] += 3600
        assert [await clock() > 0 for _ in range(31)] == [False]*30 + [True]  # it never overflows
    asyncio.run(scenario())

@pytest.mark.parametrize("window", [1, 7])
def test_no_window_gets_more_than_burst_plus_rate(clock, window):
    async def scenario():
        accepted = 0
        for _ in range(window*50):           # five times too fast
            accepted += await clock() == 0
            clock.now[0] += 0.02
        assert 30 + window*10 - 1 <= accepted <= 30 + window*10
    asyncio.run(scenario())

def test_the_sender_learns_what_to_resend_and_when(client, sessions, cassandra, redis):
    with client.websocket_connect(ws_url(1)) as alice:
        answers = [say(alice, type="MESSAGE", content="x", client_msg_id=f"m{n}") for n in range(60)]
        refused = [a for a in answers if a["type"] == "ERROR"]
        assert refused and all(a["retry_after_ms"] > 0 and a["client_msg_id"].startswith("m") for a in refused)
        alice.send_json({"type": "TYPING", "chat_id": 1})
        alice.send_json({"type": "PING"})
        assert alice.receive_json()["type"] == "PONG"  # pings always work, or a busy user would seem offline
    assert 0 < redis.ttl("bucket:1") <= 4

def test_people_can_still_chat_without_the_limiter(monkeypatch):
    class Broken:
        async def eval(self, *args):
            raise ConnectionError("Redis is down")
    monkeypatch.setattr(rate_limit, "redis_client", Broken())
    assert asyncio.run(rate_limit.take(1)) == 0
