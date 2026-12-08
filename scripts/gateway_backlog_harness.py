"""Shared real-Gateway harness for Phase 2.3.2 backlog integration.

Uses the production StoreAndForward schema/enqueue path, OPC UA collector, Gateway process,
HTTP sender, batch construction, retry logic, SQLite leases and ACK deletions. It intentionally
contains no PostgreSQL client; all persistence occurs through the real FastAPI HTTP endpoint.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import math
from datetime import datetime, timedelta, timezone
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
HISTORICAL_COUNT = 3500
LIVE_WINDOW_SECONDS = 120.0
LIVE_MINIMUM_COUNT = 180
POLL_INTERVAL_SECONDS = 2.0
BATCH_SIZE = 50
SENDER_CONCURRENCY = 2
ACTIVE_DEADLINE_SECONDS = 600.0
DRAIN_TIMEOUT_SECONDS = 180.0


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def write_private_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        os.chmod(temporary, 0o600)
        json.dump(data, stream, sort_keys=True, separators=(",", ":"))
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)
    path.chmod(0o600)


def create_history_manifest(path: Path, machine_ids: tuple[str, ...], *, count: int = HISTORICAL_COUNT,
                            now: datetime | None = None) -> list[dict[str, str]]:
    """Create and fsync an independent source manifest before any queue insert/delivery."""
    if count != HISTORICAL_COUNT or len(machine_ids) != 3:
        raise ValueError("backlog profile is fixed at 3,500 messages and three machines")
    source_now = now or datetime.now(timezone.utc)
    oldest = source_now - timedelta(days=1)
    messages = []
    for index in range(count):
        stamp = oldest + timedelta(milliseconds=index)
        messages.append({"message_id": str(uuid4()), "machine_id": machine_ids[index % 3],
                         "timestamp": stamp.isoformat()})
    write_private_json(path, {"profile": "phase232_gateway_history", "messages": messages})
    return messages


def historical_payload(item: dict[str, str], tenant_id: str, factory_id: str, gateway_id: str,
                       now: datetime | None = None) -> dict:
    timestamp = datetime.fromisoformat(item["timestamp"])
    received = now or datetime.now(timezone.utc)
    return {"schema_version": 1, "message_id": item["message_id"], "tenant_id": tenant_id,
            "factory_id": factory_id, "gateway_id": gateway_id, "machine_id": item["machine_id"],
            "timestamp": timestamp.isoformat(), "gateway_received_at": received.isoformat(),
            "source": "opcua", "quality": "GOOD",
            "values": {"temperature_actual": 660.0 + (int(item["message_id"][-2:], 16) % 80),
                       "temperature_target": 750.0, "machine_state": "historical"}}


def seed_historical_queue(sqlite_path: Path, manifest_path: Path, machine_ids: tuple[str, ...],
                          tenant_id: str, factory_id: str, gateway_id: str) -> set[str]:
    from gateway.core import StoreAndForward

    manifest = create_history_manifest(manifest_path, machine_ids)
    ids = {item["message_id"] for item in manifest}
    if len(ids) != HISTORICAL_COUNT:
        raise RuntimeError("historical_manifest_not_unique")
    store = StoreAndForward(str(sqlite_path), audit_enabled=True)
    try:
        for item in manifest:
            store.enqueue(historical_payload(item, tenant_id, factory_id, gateway_id))
        metrics = store.metrics()
        if store.count() != HISTORICAL_COUNT or metrics["history_pending"] != HISTORICAL_COUNT:
            raise RuntimeError("historical_initial_queue_mismatch")
        if metrics["live_pending"] or metrics["blocked_pending"] or metrics["in_flight"]:
            raise RuntimeError("historical_initial_queue_state_invalid")
    finally:
        store.close()
    return ids


def queue_snapshot(sqlite_path: Path, historical_ids: set[str] | None = None) -> dict:
    """Read safe queue counts plus private audit evidence; raw IDs stay in this process."""
    if not sqlite_path.is_file():
        return {"exists": False, "total": 0, "history": 0, "live": 0, "blocked": 0,
                "in_flight": 0, "in_flight_batches": 0, "failed": 0, "generated_ids": set(), "attempted_ids": set(),
                "acknowledged_ids": set(), "live_source_ids": set(), "live_origin_pending_ids": set(),
                "audit": [], "timing_audit": []}
    try:
        connection = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True, timeout=3)
        try:
            rows = connection.execute("""SELECT
                count(*),
                coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                coalesce(sum(CASE WHEN error_blocked=1 THEN 1 ELSE 0 END),0),
                coalesce(sum(CASE WHEN lease_until>? THEN 1 ELSE 0 END),0)
                FROM outbound""", (time.time(),)).fetchone()
            failed = int(connection.execute("SELECT count(*) FROM error_queue").fetchone()[0])
            in_flight_batches = int(connection.execute(
                "SELECT count(DISTINCT lease_owner) FROM outbound WHERE lease_until>? AND lease_owner IS NOT NULL",
                (time.time(),)).fetchone()[0])
            audit_rows = connection.execute("SELECT event,message_id,recorded_at,monotonic_ns FROM gateway_audit ORDER BY event_id").fetchall()
            audit = [row[:3] for row in audit_rows]
            timing_audit = [{"event": row[0], "message_id": row[1], "recorded_at": row[2],
                             "monotonic_ns": row[3]} for row in audit_rows]
            outbound_ids = {row[0] for row in connection.execute("SELECT message_id FROM outbound")}
            error_ids = {row[0] for row in connection.execute("SELECT message_id FROM error_queue")}
        finally:
            connection.close()
    except sqlite3.OperationalError:
        return {"exists": True, "total": None, "history": None, "live": None, "blocked": None,
                "in_flight": None, "in_flight_batches": None, "failed": None, "generated_ids": set(), "attempted_ids": set(),
                "acknowledged_ids": set(), "live_source_ids": set(), "live_origin_pending_ids": set(),
                "audit": [], "timing_audit": []}
    generated = {message_id for event, message_id, _ in audit if event == "generated"}
    attempted = {message_id for event, message_id, _ in audit if event == "claimed"}
    acknowledged = {message_id for event, message_id, _ in audit
                    if event in {"acknowledged", "duplicate_ack"}}
    source_read_times = {message_id: recorded_at for event, message_id, recorded_at in audit if event == "source_read"}
    source_read_ids = set(source_read_times)
    live_origin_pending_ids = source_read_ids - acknowledged
    pending_ages = [time.time() - source_read_times[mid] for mid in live_origin_pending_ids
                    if isinstance(source_read_times.get(mid), (int, float)) and time.time() >= source_read_times[mid]]
    invalid_live_source_clock_count = sum(1 for mid in live_origin_pending_ids
                    if not isinstance(source_read_times.get(mid), (int, float)) or time.time() < source_read_times[mid])
    history = historical_ids or set()
    return {"exists": True, "total": int(rows[0]), "history": int(rows[1]), "live": int(rows[2]),
            "blocked": int(rows[3]), "in_flight": int(rows[4]), "in_flight_batches": in_flight_batches, "failed": failed,
            "outbound_ids": outbound_ids, "error_ids": error_ids, "generated_ids": generated,
            "live_generated_ids": generated - history, "live_source_ids": source_read_ids,
            "live_origin_pending_ids": live_origin_pending_ids,
            "oldest_live_origin_pending_age_seconds": round(max(pending_ages), 3) if pending_ages else None,
            "invalid_live_source_clock_count": invalid_live_source_clock_count,
            "attempted_ids": attempted,
            "acknowledged_ids": acknowledged, "audit": audit, "timing_audit": timing_audit}


def _percentiles(values: list[float]) -> dict[str, float | None]:
    """Nearest-rank percentiles; values stay process-local and only aggregates are returned."""
    if not values:
        return {"p50": None, "p95": None, "p99": None, "max": None}
    ordered = sorted(values)
    def nearest_rank(percentile: float) -> float:
        return ordered[max(0, math.ceil(percentile * len(ordered)) - 1)]
    return {"p50": round(nearest_rank(.50), 3), "p95": round(nearest_rank(.95), 3),
            "p99": round(nearest_rank(.99), 3), "max": round(ordered[-1], 3)}


def timing_aggregates(snapshot: dict) -> dict:
    """Reduce private per-message monotonic audit events to sanitized stage summaries."""
    by_id: dict[str, dict[str, list[dict]]] = {}
    invalid_stamps = 0
    for row in snapshot.get("timing_audit", []):
        stamp = row.get("monotonic_ns")
        if not isinstance(stamp, int) or stamp < 0 or not math.isfinite(float(row.get("recorded_at", float("nan")))):
            invalid_stamps += 1
            continue
        by_id.setdefault(row["message_id"], {}).setdefault(row["event"], []).append(row)
    stage_values: dict[str, list[float]] = {name: [] for name in (
        "source_to_enqueue_ms", "enqueue_to_first_claim_ms", "claim_to_request_ms",
        "request_round_trip_ms", "response_to_ack_commit_ms", "source_to_ack_ms")}
    demoted_ids: set[str] = set()
    claimed_lanes = {"live": set(), "history": set()}
    delayed = {"over_5s": 0, "over_10s": 0, "over_30s": 0, "over_60s": 0}
    delayed_by_lane = {lane: dict.fromkeys(delayed, 0) for lane in ("live", "history", "unclaimed")}
    source_read_ids = {mid for mid, events in by_id.items() if events.get("source_read")}
    generated_ids = {mid for mid, events in by_id.items() if events.get("generated")}
    acked = 0
    for message_id, events in by_id.items():
        def first(event: str):
            candidates = events.get(event, [])
            return min(candidates, key=lambda item: item["monotonic_ns"]) if candidates else None
        def elapsed(start: str, end: str) -> float | None:
            left, right = first(start), first(end)
            if not left or not right:
                return None
            delta = (right["monotonic_ns"] - left["monotonic_ns"]) / 1_000_000
            if delta < 0:
                nonlocal invalid_stamps
                invalid_stamps += 1
                return None
            return delta
        for name, start, end in (
            ("source_to_enqueue_ms", "source_read", "generated"),
            ("enqueue_to_first_claim_ms", "generated", "claimed"),
            ("claim_to_request_ms", "claimed", "http_request_started"),
            ("request_round_trip_ms", "http_request_started", "http_response_received"),
            ("response_to_ack_commit_ms", "http_response_received", "sqlite_ack_commit_complete"),
            ("source_to_ack_ms", "source_read", "sqlite_ack_commit_complete")):
            value = elapsed(start, end)
            if value is not None:
                stage_values[name].append(value)
        if message_id in source_read_ids and any(event.startswith("lane_transition_") for event in events):
            demoted_ids.add(message_id)
        if message_id in source_read_ids and first("lane_claimed_live"):
            claimed_lanes["live"].add(message_id)
        if message_id in source_read_ids and first("lane_claimed_history"):
            claimed_lanes["history"].add(message_id)
        delivery = elapsed("source_read", "sqlite_ack_commit_complete")
        if delivery is not None:
            acked += 1
            seconds = delivery / 1000
            lane = "live" if first("lane_claimed_live") else "history" if first("lane_claimed_history") else "unclaimed"
            for threshold in (5, 10, 30, 60):
                key = f"over_{threshold}s"
                if seconds > threshold:
                    delayed[key] += 1
                    delayed_by_lane[lane][key] += 1
    return {"message_count_with_stage_events": len(by_id),
            "source_read_message_count": len(source_read_ids),
            "source_read_without_durable_enqueue_count": len(source_read_ids - generated_ids),
            "durable_enqueue_without_source_read_count": len(generated_ids - source_read_ids),
            "acknowledged_with_source_witness": acked,
            "demoted_message_count": len(demoted_ids),
            "delivery_claimed_by_lane": {name: len(ids) for name, ids in claimed_lanes.items()},
            "delays": delayed, "delays_by_first_claim_lane": delayed_by_lane,
            "clock_or_stamp_anomaly_count": invalid_stamps,
            "clock_uncertainty_ms": None,
            "stages": {name: _percentiles(values) for name, values in stage_values.items()},
            "coverage_note": "API auth/pool/transaction sub-stages and cross-host clock uncertainty are not instrumented here"}


def gateway_config(endpoint: str, sqlite_path: Path, status_path: Path, run_id: str,
                   tenant_id: str, factory_id: str, gateway_id: str,
                   machine_ids: tuple[str, ...]) -> dict:
    machines = [{"machine_id": machine_id, "tags": [
        {"name": "temperature_actual", "node_id": f"ns=2;s={machine_id}.temperature_actual"},
        {"name": "machine_state", "node_id": f"ns=2;s={machine_id}.machine_state"},
    ]} for machine_id in machine_ids]
    return {"tenant_id": tenant_id, "factory_id": factory_id, "gateway_id": gateway_id,
            "source": "opcua", "transport": "http", "backend_url": "http://127.0.0.1:8000",
            "endpoint": endpoint, "poll_interval_seconds": POLL_INTERVAL_SECONDS,
            "timeout_seconds": 5, "http_timeout_seconds": 30,
            "http_connect_timeout_seconds": 5, "http_read_timeout_seconds": 30,
            "http_write_timeout_seconds": 10, "http_pool_timeout_seconds": 5,
            "http_max_connections": 3, "http_max_keepalive_connections": 3,
            "batch_size": BATCH_SIZE, "max_concurrency": SENDER_CONCURRENCY,
            "live_flush_interval_seconds": 0.2, "flush_interval_seconds": 0.5,
            "heartbeat_interval_seconds": 5, "metrics_interval_seconds": 5,
            "reconnect_delay_seconds": 0.5, "reconnect_max_seconds": 3,
            "sqlite_path": str(sqlite_path), "e2e_audit_enabled": True,
            "benchmark_run_id": run_id, "opcua_disconnect_timeout_seconds": 4,
            "shutdown_collector_timeout_seconds": 12,
            "shutdown_drain_timeout_seconds": DRAIN_TIMEOUT_SECONDS,
            "shutdown_status_path": str(status_path), "machines": machines}


async def _poll_simulator(simulator, stop: asyncio.Event) -> None:
    while not stop.is_set():
        await simulator.step()
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.5)
        except asyncio.TimeoutError:
            pass


def shutdown_budget_seconds() -> float:
    return 12 + DRAIN_TIMEOUT_SECONDS + 5 + 30 + 10 + 5 + 5


async def run_gateway_backlog(*, sqlite_path: Path, manifest_path: Path, config_path: Path,
                              status_path: Path, gateway_log_path: Path, api_url: str,
                              token: str, run_id: str, tenant_id: str, factory_id: str,
                              gateway_id: str, machine_ids: tuple[str, ...],
                              active_deadline_seconds: float = ACTIVE_DEADLINE_SECONDS,
                              live_window_seconds: float = LIVE_WINDOW_SECONDS,
                              live_minimum_count: int = LIVE_MINIMUM_COUNT) -> dict:
    """Run the real OPC UA producer and production Gateway sender until bounded acceptance."""
    from simulator.server import FactorySimulator

    endpoint = f"opc.tcp://127.0.0.1:{free_port()}/freeopcua/server/"
    config = gateway_config(endpoint, sqlite_path, status_path, run_id, tenant_id, factory_id,
                            gateway_id, machine_ids)
    config["backend_url"] = api_url.rstrip("/")
    write_private_json(config_path, config)
    simulator = FactorySimulator(seed=232)
    for machine, machine_id in zip(simulator.machines, machine_ids):
        machine.machine_id = machine_id
    await simulator.start(endpoint)
    simulator_stop = asyncio.Event()
    simulator_task = asyncio.create_task(_poll_simulator(simulator, simulator_stop))
    gateway_log_path.parent.mkdir(parents=True, exist_ok=True)
    gateway_log_path.touch(mode=0o600, exist_ok=True)
    os.chmod(gateway_log_path, 0o600)
    log_stream = gateway_log_path.open("ab")
    child_env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(ROOT),
                 "APP_ENV": "cloud_test", "PYTHONUNBUFFERED": "1", "GATEWAY_TOKEN": token,
                 "GATEWAY_LOG_LEVEL": "WARNING"}
    process = None
    history_ids = _manifest_ids(manifest_path)
    if len(history_ids) != HISTORICAL_COUNT:
        await simulator.stop()
        simulator_stop.set()
        await asyncio.gather(simulator_task, return_exceptions=True)
        log_stream.close()
        raise RuntimeError("historical_manifest_unavailable")
    started = time.monotonic()
    signal_time = None
    signal_epoch = None
    first_live_generated_epoch = None
    outcome = "not_started"
    monitor = []
    final = {}
    try:
        process = subprocess.Popen([sys.executable, str(ROOT / "gateway/core.py"),
                                    "--config", str(config_path)], cwd=ROOT, env=child_env,
                                   stdin=subprocess.DEVNULL, stdout=log_stream, stderr=subprocess.STDOUT)
        outcome = "running"
        deadline = started + active_deadline_seconds
        while time.monotonic() < deadline:
            if process.poll() is not None:
                outcome = "gateway_exited_before_stop"
                break
            snapshot = queue_snapshot(sqlite_path, history_ids)
            elapsed = time.monotonic() - started
            live_generated_times = [float(recorded_at) for event, message_id, recorded_at in snapshot["audit"]
                                    if event == "generated" and message_id not in history_ids]
            if live_generated_times:
                first_live_generated_epoch = min(live_generated_times)
            live_window_elapsed = (time.time() - first_live_generated_epoch) if first_live_generated_epoch else 0.0
            monitor.append({"elapsed": elapsed, "live_window_elapsed": live_window_elapsed, "total": snapshot["total"],
                            "history": snapshot["history"], "live": snapshot["live"],
                            "in_flight": snapshot["in_flight"], "in_flight_batches": snapshot["in_flight_batches"],
                            "blocked": snapshot["blocked"],
                            "failed": snapshot["failed"],
                            "history_acked": len(snapshot["acknowledged_ids"] & history_ids),
                            "live_generated": len(snapshot["live_generated_ids"]),
                            "live_origin_pending": len(snapshot["live_origin_pending_ids"]),
                            "oldest_live_origin_pending_age_seconds": snapshot["oldest_live_origin_pending_age_seconds"],
                            "invalid_live_source_clock_count": snapshot["invalid_live_source_clock_count"]})
            if (live_window_elapsed >= live_window_seconds
                    and len(snapshot["live_generated_ids"]) >= live_minimum_count
                    and len(snapshot["acknowledged_ids"] & history_ids) == HISTORICAL_COUNT):
                outcome = "healthy_window_and_history_complete"
                break
            await asyncio.sleep(1.0)
        else:
            outcome = "active_deadline_exceeded"
    finally:
        if process is not None and process.poll() is None:
            signal_time = time.monotonic()
            signal_epoch = time.time()
            process.send_signal(signal.SIGTERM)
            try:
                await asyncio.to_thread(process.wait, timeout=shutdown_budget_seconds())
            except subprocess.TimeoutExpired:
                outcome = "gateway_shutdown_deadline_exceeded"
                process.kill()
                await asyncio.to_thread(process.wait, timeout=5)
        simulator_stop.set()
        await asyncio.gather(simulator_task, return_exceptions=True)
        await simulator.stop()
        log_stream.close()
    final = queue_snapshot(sqlite_path, _manifest_ids(manifest_path))
    status = {}
    if status_path.is_file():
        try:
            status = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            status = {}
    final_live_times = [float(recorded_at) for event, message_id, recorded_at in final.get("audit", [])
                        if event == "generated" and message_id not in history_ids]
    final_window = (max(0.0, signal_epoch - min(final_live_times)) if signal_epoch is not None
                    else max(0.0, max(final_live_times) - min(final_live_times))) if final_live_times else 0.0
    return {"outcome": outcome, "process_exit_code": process.returncode if process else None,
            "gateway_started": process is not None, "active_elapsed_seconds": round(time.monotonic() - started, 3),
            "live_generation_window_seconds": round(final_window, 3),
            "monitor": monitor, "sqlite": final, "shutdown": status,
            "live_origin_peak_pending_count": max((sample["live_origin_pending"] for sample in monitor), default=0),
            "live_origin_oldest_pending_age_seconds_max": max(
                (sample["oldest_live_origin_pending_age_seconds"] or 0 for sample in monitor), default=0),
            "forced_termination": bool(process and process.returncode is not None and process.returncode < 0),
            "process_exit_zero": bool(process and process.returncode == 0)}


def _manifest_ids(path: Path) -> set[str]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {str(item["message_id"]) for item in data["messages"]}
    except (OSError, ValueError, KeyError, TypeError):
        return set()
