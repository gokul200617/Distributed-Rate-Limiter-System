from typing import Protocol

from app.limiter.redis_client import Settings
from app.limiter.sliding_window import SlidingWindowLimiter
from app.limiter.token_bucket import TokenBucketLimiter


class Limiter(Protocol):
    async def allow(self, user_id: str):
        ...


def build_limiter(redis, settings: Settings) -> Limiter:
    algorithm = settings.limiter_algorithm.lower().strip()
    if algorithm == "token_bucket":
        return TokenBucketLimiter(
            redis=redis,
            key_prefix=settings.redis_key_prefix,
            user_rate=settings.user_rate_per_second,
            user_capacity=settings.user_burst_capacity,
            global_rate=settings.global_rate_per_second,
            global_capacity=settings.global_burst_capacity,
        )
    if algorithm == "sliding_window":
        return SlidingWindowLimiter(
            redis=redis,
            key_prefix=settings.redis_key_prefix,
            user_limit=settings.user_window_limit,
            global_limit=settings.global_window_limit,
            window_seconds=settings.window_seconds,
        )
    raise ValueError("LIMITER_ALGORITHM must be token_bucket or sliding_window")
