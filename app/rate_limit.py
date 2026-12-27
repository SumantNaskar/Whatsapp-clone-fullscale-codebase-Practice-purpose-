"""Limits how fast one user can send, with a token bucket.

The bucket holds up to SEND_BURST tokens and refills at SEND_RATE per second. Sending takes one. So a person
can type a few quick messages, but no program can keep up a flood.

A user's devices may sit on different gateways, so the bucket is in Redis. Reading it, deciding and writing
it back has to be one step, or two gateways would both spend the last token. Redis runs a script without
letting anything else in between.
"""
from redis.exceptions import RedisError

from app.config import SEND_BURST, SEND_RATE
from app.connection_manager import redis_client
from app.logs import fields, log

# Nothing refills a bucket in the background. The script works out how much time has passed since the last
# visit. It uses Redis's own clock, because the gateways' clocks differ
TOKEN_BUCKET = """
local rate, burst, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local time = redis.call('TIME')
local now = tonumber(time[1]) + tonumber(time[2]) / 1000000

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = tonumber(bucket[1]) or burst
local at = tonumber(bucket[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - at) * rate)

local wait = 0
if tokens >= cost then
    tokens = tokens - cost
else
    wait = math.ceil((cost - tokens) / rate * 1000)
end

redis.call('HSET', KEYS[1], 'tokens', string.format('%.6f', tokens), 'at', string.format('%.6f', now))
-- By then it would be full again, and a missing bucket counts as full
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return wait
"""

async def take(user_id:int, cost:int=1):
    """Spend tokens. Returns 0, or how many milliseconds to wait before trying again."""
    try:
        return await redis_client.eval(TOKEN_BUCKET, 1, f"bucket:{user_id}", SEND_RATE, SEND_BURST, cost)
    except RedisError as e:
        # The limit protects the system from too much work. It shouldn't be what stops people from chatting
        log.warning("Rate limit skipped, Redis failed", extra=fields(reason=repr(e)))
        return 0
