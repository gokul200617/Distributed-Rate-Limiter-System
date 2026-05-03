from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router
from app.limiter.limiter_service import build_limiter
from app.limiter.redis_client import get_redis, get_settings


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    redis = get_redis()
    await redis.ping()
    app.state.redis = redis
    app.state.limiter = build_limiter(redis, settings)
    yield
    await redis.aclose()


app = FastAPI(
    title="Distributed Rate Limiter",
    version="1.0.0",
    description="Redis-backed token bucket and sliding window rate limiter.",
    lifespan=lifespan,
)

app.include_router(router)


@app.get("/health")
async def health():
    return {"status": "ok"}
