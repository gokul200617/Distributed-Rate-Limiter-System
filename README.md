# Distributed Rate Limiter

A production-style distributed rate limiter built with FastAPI, Redis, and Docker. It supports a primary token bucket algorithm and a secondary sliding window algorithm, with per-user and global limits enforced atomically in Redis Lua scripts.

## Folder Structure

```text
rate_limiter/
|-- app/
|   |-- main.py
|   |-- limiter/
|   |   |-- token_bucket.py
|   |   |-- sliding_window.py
|   |   |-- redis_client.py
|   |   |-- limiter_service.py
|   |-- api/
|   |   |-- routes.py
|   |-- utils/
|   |   |-- metrics.py
|-- docker/
|   |-- Dockerfile
|-- scripts/
|   |-- load_test.py
|-- docker-compose.yml
|-- requirements.txt
|-- README.md
```

## Design

The API exposes `POST /request` for rate-limit decisions and `GET /metrics` for process-local service metrics. Redis stores the distributed limiter state so multiple API replicas can make consistent decisions against shared counters.

Each request checks two limits:

- Per-user limit: protects individual users from exceeding their allocation.
- Global limit: protects the whole service from aggregate overload.

Both limits are evaluated inside a single Redis Lua script. If either limit rejects, neither limit consumes capacity. This gives atomic, race-free behavior under high concurrency and across horizontally scaled FastAPI workers.

## Algorithms

Token bucket is the default and primary algorithm. Redis stores `tokens` and `last_refill` for each user bucket and the global bucket. The Lua script refills both buckets based on Redis server time, caps tokens at burst capacity, and consumes one token from both buckets only when both have capacity. This allows bursts while preserving a stable long-term rate.

Sliding window is the secondary algorithm. Redis sorted sets store request timestamps. The Lua script removes expired entries, counts the active rolling window, and inserts the current request into both the user and global windows only when both are below limit.

## Tradeoffs

- Token bucket is lower overhead and better for high-throughput systems because each decision updates a small hash. It permits configured bursts.
- Sliding window is stricter and more intuitive for exact rolling-window policies, but it stores one Redis sorted-set entry per accepted request during the window and costs more under very high throughput.

## Scaling Strategy

Run multiple API containers behind a load balancer. All replicas share Redis, and Lua scripts keep decisions atomic. For very high throughput, use Redis Cluster and key tags to co-locate related user/global keys, or shard by tenant with a separate global limiter per shard plus a higher-level admission controller. Keep Redis close to the API nodes to preserve low latency.

## Configuration

Environment variables:

```text
REDIS_URL=redis://redis:6379/0
LIMITER_ALGORITHM=token_bucket
USER_RATE_PER_SECOND=20
USER_BURST_CAPACITY=100
GLOBAL_RATE_PER_SECOND=5000
GLOBAL_BURST_CAPACITY=10000
USER_WINDOW_LIMIT=100
GLOBAL_WINDOW_LIMIT=10000
WINDOW_SECONDS=60
REDIS_KEY_PREFIX=rate_limiter
```

Set `LIMITER_ALGORITHM=sliding_window` to switch algorithms.

## Run With Docker

```bash
docker compose up --build
```

The API listens on `http://127.0.0.1:8000`.

## Local Development

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

For local development outside Docker, run Redis locally and set:

```bash
export REDIS_URL=redis://127.0.0.1:6379/0
```

## API Usage

```bash
curl -X POST http://127.0.0.1:8000/request \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user-123"}'
```

Response:

```json
{
  "allowed": true,
  "remaining_tokens": 99,
  "retry_after": 0
}
```

Metrics:

```bash
curl http://127.0.0.1:8000/metrics
```

Example response:

```json
{
  "total_requests": 10000,
  "allowed_requests": 9500,
  "rejected_requests": 500,
  "requests_per_second": 166.67,
  "rejection_rate": 0.05,
  "average_latency_ms": 2.31
}
```

## Benchmark Script

Simulate 1000 concurrent users:

```bash
python scripts/load_test.py --base-url http://127.0.0.1:8000 --users 1000 --concurrency 1000 --duration 30
```

The script reports total throughput, rejection count, average latency, and p95 latency.

## Production Notes

- Keep Lua scripts small and deterministic. They run atomically and block Redis while executing.
- Use Redis server time inside scripts to avoid clock skew between API replicas.
- TTLs are applied to all limiter keys so idle user state is cleaned up automatically.
- For strict global caps across Redis Cluster shards, keep the global key in the same hash slot as the user key or introduce a dedicated global admission tier.
- The included metrics are process-local. In production, export them to Prometheus or OpenTelemetry and aggregate across replicas.
