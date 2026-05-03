import uuid
from dataclasses import dataclass

from redis.asyncio import Redis


SLIDING_WINDOW_SCRIPT = """
local user_key = KEYS[1]
local global_key = KEYS[2]

local user_limit = tonumber(ARGV[1])
local global_limit = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])
local nonce = ARGV[5]

local time = redis.call('TIME')
local now_ms = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)
local cutoff = now_ms - window_ms

local function prune_and_count(key)
    redis.call('ZREMRANGEBYSCORE', key, 0, cutoff)
    return redis.call('ZCARD', key)
end

local user_count = prune_and_count(user_key)
local global_count = prune_and_count(global_key)

if user_count < user_limit and global_count < global_limit then
    local member = tostring(now_ms) .. '-' .. nonce
    redis.call('ZADD', user_key, now_ms, member)
    redis.call('PEXPIRE', user_key, ttl_ms)
    redis.call('ZADD', global_key, now_ms, member)
    redis.call('PEXPIRE', global_key, ttl_ms)

    local remaining = math.min(user_limit - user_count - 1, global_limit - global_count - 1)
    return {1, remaining, 0}
end

local retry_after_ms = 0

if user_count >= user_limit then
    local oldest = redis.call('ZRANGE', user_key, 0, 0, 'WITHSCORES')
    if oldest[2] ~= nil then
        retry_after_ms = math.max(retry_after_ms, tonumber(oldest[2]) + window_ms - now_ms)
    else
        retry_after_ms = math.max(retry_after_ms, window_ms)
    end
end

if global_count >= global_limit then
    local oldest = redis.call('ZRANGE', global_key, 0, 0, 'WITHSCORES')
    if oldest[2] ~= nil then
        retry_after_ms = math.max(retry_after_ms, tonumber(oldest[2]) + window_ms - now_ms)
    else
        retry_after_ms = math.max(retry_after_ms, window_ms)
    end
end

redis.call('PEXPIRE', user_key, ttl_ms)
redis.call('PEXPIRE', global_key, ttl_ms)

local remaining = math.min(math.max(0, user_limit - user_count), math.max(0, global_limit - global_count))
return {0, remaining, math.ceil(math.max(0, retry_after_ms))}
"""


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    remaining_tokens: int
    retry_after: float


class SlidingWindowLimiter:
    def __init__(
        self,
        redis: Redis,
        key_prefix: str,
        user_limit: int,
        global_limit: int,
        window_seconds: int,
    ) -> None:
        self.redis = redis
        self.key_prefix = key_prefix
        self.user_limit = user_limit
        self.global_limit = global_limit
        self.window_seconds = window_seconds
        self._script = redis.register_script(SLIDING_WINDOW_SCRIPT)

    async def allow(self, user_id: str) -> RateLimitResult:
        window_ms = self.window_seconds * 1000
        ttl_ms = window_ms + 1000

        raw = await self._script(
            keys=[self._user_key(user_id), self._global_key()],
            args=[
                self.user_limit,
                self.global_limit,
                window_ms,
                ttl_ms,
                uuid.uuid4().hex,
            ],
        )
        return RateLimitResult(
            allowed=bool(int(raw[0])),
            remaining_tokens=max(0, int(raw[1])),
            retry_after=float(raw[2]) / 1000,
        )

    def _user_key(self, user_id: str) -> str:
        return f"{self.key_prefix}:sw:user:{user_id}"

    def _global_key(self) -> str:
        return f"{self.key_prefix}:sw:global"
