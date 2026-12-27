"""Concepts: counting before checking, two kinds of guessing, failing closed, headers that can't be trusted."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import pytest
from fastapi import HTTPException
from redis.exceptions import ConnectionError
from app import login_limit, logins

def attempt(client, password="wrong", username="alice"):
    return client.post("/auth/login", json={"username": username, "password": password})

def test_five_failures_lock_the_account(client, redis):
    assert [attempt(client).status_code for _ in range(5)] == [401]*5
    refused = attempt(client, "password1")  # the right password
    assert refused.status_code == 429 and 290 < int(refused.headers["retry-after"]) <= 300
    redis.delete("login-failures:ip:testclient")
    assert attempt(client, "password1").status_code == 429  # from any address
    assert attempt(client, "password1", "bob").status_code == 200

def test_the_lock_opens_again_and_refused_attempts_do_not_extend_it(client, redis):
    for _ in range(5):
        attempt(client)
    for key in redis.keys("login-failures:*"):
        redis.expire(key, 100)
    attempt(client)
    assert all(redis.ttl(key) <= 100 for key in redis.keys("login-failures:*"))
    for key in redis.keys("login-failures:*"):
        redis.delete(key)  # what Redis does when the time is up
    assert attempt(client, "password1").status_code == 200

def test_logging_in_clears_the_account(client):
    for _ in range(3):
        assert [attempt(client).status_code for _ in range(1)] == [401]
        assert attempt(client, "password1").status_code == 200

def test_one_address_trying_many_accounts(client):
    assert [attempt(client, username=f"user{n}").status_code for n in range(5)] == [401]*5
    assert attempt(client, "password1", "bob").status_code == 429

def test_an_attackers_own_account_does_not_reset_the_address(client):
    codes = []
    for n in range(6):
        codes.append(attempt(client, username=f"victim{n}").status_code)
        attempt(client, "password1", "bob")
    assert codes == [401]*5 + [429]

def test_guesses_sent_together_are_all_counted(client, monkeypatch):
    checked = []
    real = logins.verify_password
    monkeypatch.setattr(logins, "verify_password", lambda *args: checked.append(1) or real(*args))
    with ThreadPoolExecutor(12) as pool:
        codes = list(pool.map(lambda n: attempt(client, f"guess {n}").status_code, range(12)))
    assert sorted(codes) == [401]*5 + [429]*7 and len(checked) == 5

def test_unknown_names_take_as_long_as_known_ones(client, monkeypatch):
    checked = []
    monkeypatch.setattr(logins, "verify_password", lambda *args: checked.append(args) or False)
    assert attempt(client).json() == attempt(client, username="nobody").json()
    assert len(checked) == 2

def test_nobody_logs_in_without_the_counters(monkeypatch):
    class Broken:
        async def eval(self, *args):
            raise ConnectionError("Redis is down")
    monkeypatch.setattr(login_limit, "redis_client", Broken())
    with pytest.raises(HTTPException) as refused:
        asyncio.run(login_limit.take_attempt("alice", "1.2.3.4"))
    assert refused.value.status_code == 503

@pytest.mark.parametrize("proxy, peer, address", [
    ("127.0.0.1", "127.0.0.1", "9.9.9.9"),   # from our proxy
    ("127.0.0.1", "8.8.8.8", "8.8.8.8"),     # straight to the gateway, with a made-up header
    ("", "8.8.8.8", "8.8.8.8"),
    ("no.such.host.invalid", "8.8.8.8", "8.8.8.8"),
])
def test_only_the_proxy_may_name_the_address(monkeypatch, proxy, peer, address):
    monkeypatch.setattr(login_limit, "TRUSTED_PROXY", proxy)
    request = SimpleNamespace(client=SimpleNamespace(host=peer), headers={"x-real-ip": "9.9.9.9"})
    assert login_limit.client_address(request) == address
