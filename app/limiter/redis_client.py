from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict
from redis.asyncio import Redis


class Settings(BaseSettings):
    redis_url: str = "redis://redis:6379/0"
    limiter_algorithm: str = "token_bucket"

    user_rate_per_second: float = 20.0
    user_burst_capacity: int = 100
    global_rate_per_second: float = 5000.0
    global_burst_capacity: int = 10000

    user_window_limit: int = 100
    global_window_limit: int = 10000
    window_seconds: int = 60

    redis_key_prefix: str = "rate_limiter"

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")


@lru_cache
def get_settings() -> Settings:
    return Settings()


@lru_cache
def get_redis() -> Redis:
    settings = get_settings()
    return Redis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=True,
        socket_connect_timeout=1,
        socket_timeout=1,
        health_check_interval=30,
    )
