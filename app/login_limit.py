"""Slows down password guessing.

Two counters per attempt, because there are two ways to guess:

    login-failures:user:{hash}   many passwords for one account, perhaps from many addresses
    login-failures:ip:{address}  one common password for many accounts, from one address

After five failures on either, further attempts are refused for five minutes, without looking at the password.
"""
import hashlib
import socket
from fastapi import HTTPException, Request
from redis.exceptions import RedisError

from app import metrics
from app.config import LOGIN_LOCKOUT_SECONDS, LOGIN_MAX_FAILURES, TRUSTED_PROXY
from app.connection_manager import redis_client

# Counts the attempt before the password is checked. Checking takes about 0.2 seconds, and if failures were
# only counted afterwards, hundreds of guesses sent together would all be let in before the first one counted.
# Refused attempts aren't counted, so nobody can keep an account locked by simply going on
TAKE_ATTEMPT = """
local wait = 0
for _, key in ipairs(KEYS) do
    if tonumber(redis.call('GET', key) or '0') >= tonumber(ARGV[1]) then
        wait = math.max(wait, redis.call('TTL', key), 1)
    end
end
if wait > 0 then return wait end
for _, key in ipairs(KEYS) do
    redis.call('INCR', key)
    redis.call('EXPIRE', key, ARGV[2])
end
return 0
"""

# The account starts from zero again. The address only gets this one attempt back: otherwise an attacker could
# clear it by logging in to an account of their own after every fourth guess
FORGIVE = """
redis.call('DEL', KEYS[1])
if tonumber(redis.call('GET', KEYS[2]) or '0') > 0 then redis.call('DECR', KEYS[2]) end
"""

def client_address(request:Request):
    """The address of the person, not of nginx. Anyone can send the header, so only nginx's is believed."""
    peer = request.client.host
    if TRUSTED_PROXY:
        try:
            if peer in socket.gethostbyname_ex(TRUSTED_PROXY)[2]:
                return request.headers.get("x-real-ip", peer)
        except OSError:
            pass  # No such host, so this can't have come from it
    return peer

def _keys(username:str, address:str):
    # Usernames that don't exist are counted too, or the difference would show which ones do
    return ("login-failures:user:"+hashlib.sha256(username.encode()).hexdigest(), "login-failures:ip:"+address)

async def take_attempt(username:str, address:str):
    try:
        wait = await redis_client.eval(
            TAKE_ATTEMPT, 2, *_keys(username, address), LOGIN_MAX_FAILURES, LOGIN_LOCKOUT_SECONDS)
    except RedisError:
        # The message limit lets everyone through when Redis is down. This one protects accounts, so it doesn't
        raise HTTPException(status_code=503, detail="Logging in isn't possible right now")
    if wait:
        metrics.rejected.labels("login").inc()
        raise HTTPException(status_code=429, detail="Too many failed attempts. Try again later",
                            headers={"Retry-After": str(wait)})

async def forgive(username:str, address:str):
    try:
        await redis_client.eval(FORGIVE, 2, *_keys(username, address))
    except RedisError:
        pass  # The password was right. The counters expire by themselves
