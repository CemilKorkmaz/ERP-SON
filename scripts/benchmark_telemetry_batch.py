#!/usr/bin/env python3
"""Measure HTTP batch ingestion against an explicitly supplied JSONL payload file.

Required environment: GATEWAY_TOKEN (never passed on argv). This reports client-side
measurements only; it does not claim Supabase/PLC or production performance.
"""
from __future__ import annotations
import argparse, json, os, statistics, time
from urllib.parse import urlsplit
import httpx


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True, help="API base URL, e.g. http://127.0.0.1:8000")
    parser.add_argument("--jsonl", required=True, help="One validated telemetry JSON object per line")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--timeout", type=float, default=10)
    args = parser.parse_args()
    token = os.environ.get("GATEWAY_TOKEN")
    if not token:
        parser.error("Set GATEWAY_TOKEN in the environment; do not pass credentials as an argument")
    parsed_url = urlsplit(args.url)
    if parsed_url.scheme not in {"http", "https"} or not parsed_url.hostname:
        parser.error("API URL must be an http(s) base URL")
    if parsed_url.username or parsed_url.password or parsed_url.query or parsed_url.fragment:
        parser.error("API URL must not embed credentials or query-string secrets")
    safe_target = f"{parsed_url.scheme}://{parsed_url.hostname or ''}{':' + str(parsed_url.port) if parsed_url.port else ''}"
    messages = [json.loads(line) for line in open(args.jsonl, encoding="utf-8") if line.strip()]
    batch_size = max(1, min(args.batch_size, 500))
    durations, accepted, rejected = [], 0, 0
    started = time.perf_counter()
    with httpx.Client(timeout=args.timeout) as client:
        for start in range(0, len(messages), batch_size):
            batch = messages[start:start + batch_size]
            before = time.perf_counter()
            response = client.post(args.url.rstrip("/") + "/api/telemetry/ingest/batch",
                                   json={"messages": batch}, headers={"X-Gateway-Token": token})
            response.raise_for_status()
            outcomes = response.json()["results"]
            durations.append(time.perf_counter() - before)
            accepted += sum(bool(row.get("accepted")) for row in outcomes)
            rejected += sum(not bool(row.get("accepted")) for row in outcomes)
    elapsed = time.perf_counter() - started
    p95 = sorted(durations)[min(len(durations)-1, int(0.95 * (len(durations)-1)))] if durations else 0
    print(json.dumps({"target": safe_target, "messages": len(messages), "accepted": accepted, "rejected": rejected,
        "batch_size": batch_size, "batches": len(durations), "elapsed_seconds": round(elapsed, 3),
        "messages_per_second": round(accepted / elapsed, 2) if elapsed else 0,
        "batch_latency_p50_ms": round(statistics.median(durations) * 1000, 2) if durations else 0,
        "batch_latency_p95_ms": round(p95 * 1000, 2)}, indent=2))
    return 0 if rejected == 0 else 1

if __name__ == "__main__":
    raise SystemExit(main())
