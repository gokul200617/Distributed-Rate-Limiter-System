from dataclasses import dataclass

from redis.asyncio import Redis


TOKEN_BUCKET_SCRIPT = """
local user_key = KEYS[1]
local global_key = KEYS[2]

local user_rate = tonumber(ARGV[1])
local user_capacity = tonumber(ARGV[2])
local global_rate = tonumber(ARGV[3])
local global_capacity = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

local time = redis.call('TIME')
local now_ms = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)

local function refill_bucket(key, rate, capacity)
    local tokens = tonumber(redis.call('HGET', key, 'tokens'))
    local last_refill = tonumber(redis.call('HGET', key, 'last_refill'))

    if tokens == nil then
        tokens = capacity
        last_refill = now_ms
    end

    local elapsed_ms = math.max(0, now_ms - last_refill)
    local refill = (elapsed_ms / 1000.0) * rate
    tokens = math.min(capacity, tokens + refill)

    return tokens, now_ms
end

local user_tokens, user_ts = refill_bucket(user_key, user_rate, user_capacity)
local global_tokens, global_ts = refill_bucket(global_key, global_rate, global_capacity)

if user_tokens >= 1 and global_tokens >= 1 then
    user_tokens = user_tokens - 1
    global_tokens = global_tokens - 1

    redis.call('HSET', user_key, 'tokens', user_tokens, 'last_refill', user_ts)
    redis.call('PEXPIRE', user_key, ttl_ms)
    redis.call('HSET', global_key, 'tokens', global_tokens, 'last_refill', global_ts)
    redis.call('PEXPIRE', global_key, ttl_ms)

    return {1, math.floor(math.min(user_tokens, global_tokens)), 0}
end

redis.call('HSET', user_key, 'tokens', user_tokens, 'last_refill', user_ts)
redis.call('PEXPIRE', user_key, ttl_ms)
redis.call('HSET', global_key, 'tokens', global_tokens, 'last_refill', global_ts)
redis.call('PEXPIRE', global_key, ttl_ms)

local user_wait = 0
if user_tokens < 1 then
    user_wait = (1 - user_tokens) / user_rate
end

local global_wait = 0
if global_tokens < 1 then
    global_wait = (1 - global_tokens) / global_rate
end

return {0, math.floor(math.min(user_tokens, global_tokens)), math.ceil(math.max(user_wait, global_wait) * 1000)}
"""


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    remaining_tokens: int
    retry_after: float


class TokenBucketLimiter:
    def __init__(
        self,
        redis: Redis,
        key_prefix: str,
        user_rate: float,
        user_capacity: int,
        global_rate: float,
        global_capacity: int,
    ) -> None:
        self.redis = redis
        self.key_prefix = key_prefix
        self.user_rate = user_rate
        self.user_capacity = user_capacity
        self.global_rate = global_rate
        self.global_capacity = global_capacity
        self._script = redis.register_script(TOKEN_BUCKET_SCRIPT)

    async def allow(self, user_id: str) -> RateLimitResult:
        # TTL covers at least two full refill periods so idle buckets disappear safely.
        refill_seconds = max(
            self.user_capacity / self.user_rate,
            self.global_capacity / self.global_rate,
            1,
        )
        ttl_ms = int(refill_seconds * 2 * 1000)

        raw = await self._script(
            keys=[self._user_key(user_id), self._global_key()],
            args=[
                self.user_rate,
                self.user_capacity,
                self.global_rate,
                self.global_capacity,
                ttl_ms,
            ],
        )
        return RateLimitResult(
            allowed=bool(int(raw[0])),
            remaining_tokens=max(0, int(raw[1])),
            retry_after=float(raw[2]) / 1000,
        )

    def _user_key(self, user_id: str) -> str:
        return f"{self.key_prefix}:tb:user:{user_id}"

    def _global_key(self) -> str:
        return f"{self.key_prefix}:tb:global"
