import time

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from app.utils.metrics import metrics_collector

router = APIRouter()


class RateLimitRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=256)


class RateLimitResponse(BaseModel):
    allowed: bool
    remaining_tokens: int
    retry_after: float


def get_limiter(request: Request):
    return request.app.state.limiter


@router.post("/request", response_model=RateLimitResponse)
async def request_access(payload: RateLimitRequest, limiter=Depends(get_limiter)) -> RateLimitResponse:
    start = time.perf_counter()
    result = await limiter.allow(payload.user_id)
    latency_ms = (time.perf_counter() - start) * 1000
    metrics_collector.record(result.allowed, latency_ms)

    return RateLimitResponse(
        allowed=result.allowed,
        remaining_tokens=result.remaining_tokens,
        retry_after=round(result.retry_after, 3),
    )


@router.get("/metrics")
async def get_metrics():
    return metrics_collector.snapshot()
