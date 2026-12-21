import argparse
import asyncio
import json
import math
import os
import time
import uuid

import httpx


def percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return None
    index = min(len(ordered) - 1, int((len(ordered) - 1) * fraction))
    return round(ordered[index], 2)


async def run(base_url, admin_token, concurrency, threshold_ms):
    limits = httpx.Limits(
        max_connections=max(100, concurrency * 2),
        max_keepalive_connections=max(50, concurrency),
    )
    async with httpx.AsyncClient(base_url=base_url, timeout=60, limits=limits) as client:
        name = "load-" + uuid.uuid4().hex[:12]
        created = await client.post("/api/eval/team", json={
            "name": name,
            "rpm": max(100, concurrency + 10),
            "budget_inr": 1_000_000,
            "token_budget": 10_000_000,
        })
        created.raise_for_status()
        api_key = created.json()["api_key"]
        admin_headers = {"X-Tomato-Admin-Token": admin_token}
        teams_response = await client.get("/api/teams", headers=admin_headers)
        teams_response.raise_for_status()
        team = next(row for row in teams_response.json()["teams"] if row["name"] == name)

        payload = {
            "model": "auto",
            "stream": True,
            "messages": [{"role": "user", "content": "Concurrent streaming load test."}],
        }

        async def send_request():
            async with client.stream(
                "POST",
                "/v1/chat/completions",
                headers={"Authorization": "Bearer " + api_key},
                json=payload,
            ) as response:
                body = await response.aread()
                return response.status_code, b"data: [DONE]" in body

        started = time.perf_counter()
        results = await asyncio.gather(*(send_request() for _ in range(concurrency)))
        wall_ms = round((time.perf_counter() - started) * 1000, 2)

        traces = []
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            response = await client.get(
                "/api/traces",
                params={"team_id": team["id"], "limit": min(500, concurrency)},
                headers=admin_headers,
            )
            response.raise_for_status()
            traces = response.json()["traces"]
            if len(traces) >= concurrency:
                break
            await asyncio.sleep(0.1)

        overhead = [float(trace["overhead_ms"] or 0) for trace in traces]
        provider = [float(trace["provider_ms"] or 0) for trace in traces]
        p95_overhead = percentile(overhead, 0.95)
        report = {
            "requests": concurrency,
            "http_200": sum(status == 200 for status, _ in results),
            "streams_done": sum(done for _, done in results),
            "wall_ms": wall_ms,
            "persisted_traces": len(traces),
            "provider_p95_ms": percentile(provider, 0.95),
            "gateway_overhead_p95_ms": p95_overhead,
            "target_ms": threshold_ms,
            "target_met": p95_overhead is not None and p95_overhead < threshold_ms,
        }
        print(json.dumps(report, indent=2))
        return 0 if (
            report["http_200"] == concurrency
            and report["streams_done"] == concurrency
            and report["persisted_traces"] == concurrency
            and report["target_met"]
        ) else 1


def main():
    parser = argparse.ArgumentParser(description="Measure concurrent SSE gateway overhead.")
    parser.add_argument("--base-url", default=os.getenv("TOMATO_BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--admin-token", default=os.getenv("TOMATO_ADMIN_TOKEN", "tomato-local-admin"))
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--threshold-ms", type=float, default=50)
    args = parser.parse_args()
    if args.concurrency < 1 or args.concurrency > 500:
        parser.error("--concurrency must be between 1 and 500")
    if not math.isfinite(args.threshold_ms) or args.threshold_ms <= 0:
        parser.error("--threshold-ms must be positive and finite")
    return asyncio.run(run(args.base_url.rstrip("/"), args.admin_token, args.concurrency, args.threshold_ms))


if __name__ == "__main__":
    raise SystemExit(main())
