import argparse
import asyncio
import random
import time

import httpx


async def worker(client: httpx.AsyncClient, base_url: str, user_count: int, stop_at: float, stats: dict) -> None:
    while time.perf_counter() < stop_at:
        user_id = f"user-{random.randint(1, user_count)}"
        started = time.perf_counter()
        try:
            response = await client.post(f"{base_url}/request", json={"user_id": user_id})
            latency_ms = (time.perf_counter() - started) * 1000
            data = response.json()
            stats["latencies"].append(latency_ms)
            stats["total"] += 1
            if data.get("allowed"):
                stats["allowed"] += 1
            else:
                stats["rejected"] += 1
        except Exception:
            stats["errors"] += 1


async def run(args: argparse.Namespace) -> None:
    stats = {"total": 0, "allowed": 0, "rejected": 0, "errors": 0, "latencies": []}
    stop_at = time.perf_counter() + args.duration
    limits = httpx.Limits(max_connections=args.concurrency, max_keepalive_connections=args.concurrency)
    timeout = httpx.Timeout(5.0)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        started = time.perf_counter()
        tasks = [
            asyncio.create_task(worker(client, args.base_url, args.users, stop_at, stats))
            for _ in range(args.concurrency)
        ]
        await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - started

    latencies = sorted(stats["latencies"])
    p95 = latencies[int(len(latencies) * 0.95)] if latencies else 0
    avg = sum(latencies) / len(latencies) if latencies else 0

    print(f"duration_seconds={elapsed:.2f}")
    print(f"total_requests={stats['total']}")
    print(f"requests_per_second={stats['total'] / elapsed:.2f}")
    print(f"allowed={stats['allowed']}")
    print(f"rejected={stats['rejected']}")
    print(f"errors={stats['errors']}")
    print(f"average_latency_ms={avg:.2f}")
    print(f"p95_latency_ms={p95:.2f}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Async load test for the distributed rate limiter.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--users", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=1000)
    parser.add_argument("--duration", type=int, default=30)
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(run(parse_args()))
