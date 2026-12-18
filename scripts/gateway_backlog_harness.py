"""Shared real-Gateway harness for Phase 2.3.2 backlog integration.

Uses the production StoreAndForward schema/enqueue path, OPC UA collector, Gateway process,
HTTP sender, batch construction, retry logic, SQLite leases and ACK deletions. It intentionally
contains no PostgreSQL client; all persistence occurs through the real FastAPI HTTP endpoint.
"""
from __future__ import annotations
from gateway_test_process import launch_gateway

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
try:
    import resource as _resource
except ImportError:  # pragma: no cover - the acceptance runner is Linux, keep local use portable.
    _resource = None
from datetime import datetime, timedelta, timezone
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
HISTORICAL_COUNT = 3500
LIVE_WINDOW_SECONDS = 120.0
LIVE_MINIMUM_COUNT = 180
POLL_INTERVAL_SECONDS = 2.0
BATCH_SIZE = 50
SENDER_CONCURRENCY = 3
LIVE_SENDER_WORKERS = 2
ACTIVE_DEADLINE_SECONDS = 600.0
DRAIN_TIMEOUT_SECONDS = 180.0


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _runner_resource_sample(gateway_pid: int | None = None) -> dict:
    """Return a sanitized monotonic sample of runner/Gateway scheduling pressure."""
    sample = {"monotonic_ns": time.monotonic_ns(), "cpu_count": os.cpu_count(),
        "load_average_1m": None, "load_average_5m": None, "load_average_15m": None,
        "test_runner_cpu_user_seconds": None, "test_runner_cpu_system_seconds": None,
        "test_runner_context_switches": None, "gateway_cpu_seconds": None,
        "gateway_rss_mb": None, "gateway_threads": None,
        "gateway_context_switches": None, "cgroup_cpu_nr_throttled": None,
        "cgroup_cpu_throttled_usec": None}
    try:
        loads = os.getloadavg()
        sample.update({"load_average_1m": round(float(loads[0]), 3),
            "load_average_5m": round(float(loads[1]), 3), "load_average_15m": round(float(loads[2]), 3)})
    except (AttributeError, OSError):
        pass
    if _resource is not None:
        try:
            usage = _resource.getrusage(_resource.RUSAGE_SELF)
            sample.update({"test_runner_cpu_user_seconds": round(float(usage.ru_utime), 3),
                "test_runner_cpu_system_seconds": round(float(usage.ru_stime), 3),
                "test_runner_context_switches": int(usage.ru_nvcsw + usage.ru_nivcsw)})
        except (OSError, ValueError):
            pass
    if gateway_pid is not None:
        try:
            stat_text = Path(f"/proc/{int(gateway_pid)}/stat").read_text(encoding="ascii")
            fields = stat_text[stat_text.rfind(")") + 2:].split()
            ticks = os.sysconf("SC_CLK_TCK")
            page_size = os.sysconf("SC_PAGE_SIZE")
            sample["gateway_cpu_seconds"] = round((int(fields[11]) + int(fields[12])) / ticks, 3)
            sample["gateway_threads"] = int(fields[17])
            sample["gateway_rss_mb"] = round(int(fields[21]) * page_size / (1024 * 1024), 2)
            status = Path(f"/proc/{int(gateway_pid)}/status").read_text(encoding="ascii")
            switches = {}
            for line in status.splitlines():
                if line.startswith(("voluntary_ctxt_switches:", "nonvoluntary_ctxt_switches:")):
                    key, value = line.split(":", 1)
                    switches[key] = int(value.strip())
            if len(switches) == 2:
                sample["gateway_context_switches"] = sum(switches.values())
        except (OSError, ValueError, IndexError):
            pass
    try:
        cpu_stat = Path("/sys/fs/cgroup/cpu.stat").read_text(encoding="ascii")
        values = dict(line.split() for line in cpu_stat.splitlines() if len(line.split()) == 2)
        if "nr_throttled" in values:
            sample["cgroup_cpu_nr_throttled"] = int(values["nr_throttled"])
        if "throttled_usec" in values:
            sample["cgroup_cpu_throttled_usec"] = int(values["throttled_usec"])
    except (OSError, ValueError):
        pass
    return sample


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


def queue_snapshot(sqlite_path: Path, historical_ids: set[str] | None = None, *,
                   monitor_only: bool = False) -> dict:
    """Read safe queue counts plus private audit evidence; raw IDs stay in this process."""
    if not sqlite_path.is_file():
        return {"exists": False, "total": None, "history": None, "live": None, "blocked": None,
                "in_flight": None, "in_flight_batches": None, "failed": None, "generated_ids": set(), "attempted_ids": set(),
                "acknowledged_ids": set(), "live_source_ids": set(), "live_source_manifest_ids": set(),
                "live_source_manifest_count": 0, "live_origin_pending_ids": set(),
                "retrying_pending_count": 0, "retry_attempts_max": 0, "retry_wait_seconds_max": 0.0,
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
            retrying_pending_count, retry_attempts_max, retry_wait_seconds_max = connection.execute(
                "SELECT count(CASE WHEN attempts>0 THEN 1 END), coalesce(max(attempts),0), "
                "coalesce(max(max(0.0,retry_after-?)),0.0) FROM outbound", (time.time(),)).fetchone()
            in_flight_batches = int(connection.execute(
                "SELECT count(DISTINCT lease_owner) FROM outbound WHERE lease_until>? AND lease_owner IS NOT NULL",
                (time.time(),)).fetchone()[0])
            # The periodic monitor needs the full ID populations but never consumes the
            # per-stage JSON. Decode that once after shutdown, including every ACK.
            if monitor_only:
                audit_rows = ()
                audit = connection.execute("""SELECT event,message_id,recorded_at
                    FROM gateway_audit WHERE event IN ('generated','claimed','source_read',
                    'acknowledged','duplicate_ack') ORDER BY event_id""").fetchall()
            else:
                audit_rows = connection.execute("""SELECT event,message_id,recorded_at,monotonic_ns,duration_ms,
                    remote_utc,batch_fingerprint,lane,context_json FROM gateway_audit ORDER BY event_id""").fetchall()
                audit = [row[:3] for row in audit_rows]
            timing_audit = []
            for row in audit_rows:
                try:
                    context = json.loads(row[8]) if row[8] else {}
                except (TypeError, ValueError):
                    context = {}
                timing_audit.append({"event": row[0], "message_id": row[1], "recorded_at": row[2],
                    "monotonic_ns": row[3], "duration_ms": row[4], "remote_utc": row[5],
                    "batch_fingerprint": row[6], "lane": row[7], "context": context})
            outbound_ids = {row[0] for row in connection.execute("SELECT message_id FROM outbound")}
            error_ids = {row[0] for row in connection.execute("SELECT message_id FROM error_queue")}
        finally:
            connection.close()
    except sqlite3.OperationalError:
        return {"exists": True, "total": None, "history": None, "live": None, "blocked": None,
                "in_flight": None, "in_flight_batches": None, "failed": None, "generated_ids": set(), "attempted_ids": set(),
                "acknowledged_ids": set(), "live_source_ids": set(), "live_source_manifest_ids": set(),
                "live_source_manifest_count": 0, "live_origin_pending_ids": set(),
                "retrying_pending_count": 0, "retry_attempts_max": 0, "retry_wait_seconds_max": 0.0,
                "audit": [], "timing_audit": []}
    manifest_ids = set()
    manifest_path = sqlite_path.with_name("live-source-manifest.jsonl")
    if manifest_path.is_file():
        try:
            with manifest_path.open("r", encoding="utf-8") as stream:
                for line in stream:
                    item = json.loads(line)
                    if isinstance(item, dict) and isinstance(item.get("message_id"), str):
                        manifest_ids.add(item["message_id"])
        except (OSError, ValueError):
            manifest_ids = set()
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
            "live_source_manifest_ids": manifest_ids, "live_source_manifest_count": len(manifest_ids),
            "live_origin_pending_ids": live_origin_pending_ids,
            "retrying_pending_count": int(retrying_pending_count),
            "retry_attempts_max": int(retry_attempts_max),
            "retry_wait_seconds_max": round(float(retry_wait_seconds_max), 3),
            "oldest_live_origin_pending_age_seconds": round(max(pending_ages), 3) if pending_ages else None,
            "invalid_live_source_clock_count": invalid_live_source_clock_count,
            "attempted_ids": attempted,
            "acknowledged_ids": acknowledged, "audit": audit, "timing_audit": timing_audit}


def _percentiles(values: list[float]) -> dict[str, float | None]:
    """Nearest-rank percentiles; values stay process-local and only aggregates are returned."""
    if not values:
        return {"count": 0, "p50": None, "p95": None, "p99": None, "max": None}
    ordered = sorted(values)
    def nearest_rank(percentile: float) -> float:
        return ordered[max(0, math.ceil(percentile * len(ordered)) - 1)]
    return {"count": len(ordered), "p50": round(nearest_rank(.50), 3), "p95": round(nearest_rank(.95), 3),
            "p99": round(nearest_rank(.99), 3), "max": round(ordered[-1], 3)}


def timing_aggregates(snapshot: dict) -> dict:
    """Reduce private per-message monotonic audit events to sanitized stage summaries."""
    by_id: dict[str, dict[str, list[dict]]] = {}
    invalid_stamps = 0
    api_stage_values: dict[str, list[float]] = {}
    polling_measurements: dict[str, list[float]] = {name: [] for name in (
        "opcua_machine_read_ms", "poll_start_drift_ms", "poll_elapsed_to_sample_ms")}
    server_receive_timestamp_count = 0
    for row in snapshot.get("timing_audit", []):
        stamp = row.get("monotonic_ns")
        if not isinstance(stamp, int) or stamp < 0 or not math.isfinite(float(row.get("recorded_at", float("nan")))):
            invalid_stamps += 1
            continue
        by_id.setdefault(row["message_id"], {}).setdefault(row["event"], []).append(row)
        if row["event"] in polling_measurements:
            value = row.get("duration_ms")
            if not isinstance(value, (int, float)) or not math.isfinite(float(value)) or value < 0:
                invalid_stamps += 1
            else:
                polling_measurements[row["event"]].append(float(value))
        if row["event"].startswith("api_") and row["event"].endswith("_ms"):
            value = row.get("duration_ms")
            if not isinstance(value, (int, float)) or not math.isfinite(float(value)) or value < 0:
                invalid_stamps += 1
            else:
                api_stage_values.setdefault(row["event"], []).append(float(value))
        if row["event"] == "server_receive_utc":
            try:
                remote_stamp = datetime.fromisoformat(str(row.get("remote_utc", "")).replace("Z", "+00:00"))
                if remote_stamp.tzinfo is None:
                    raise ValueError("server receive stamp has no timezone")
                server_receive_timestamp_count += 1
            except (TypeError, ValueError):
                invalid_stamps += 1
    stage_values: dict[str, list[float]] = {name: [] for name in (
        "source_sample_to_gateway_receive_ms", "gateway_receive_to_enqueue_ms", "source_to_enqueue_ms",
        "enqueue_to_first_claim_ms", "claim_to_request_ms", "request_round_trip_ms",
        "response_to_valid_ack_ms", "response_to_ack_commit_ms", "gateway_source_read_to_ack_ms",
        "source_sample_to_ack_ms")}
    demoted_ids: set[str] = set()
    transition_reasons = {"superseded": set(), "window_expired": set()}
    initial_lanes = {"live": set(), "history": set()}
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
        def source_utc_delta(end_event: str) -> float | None:
            source = first("source_sample_utc")
            target = first(end_event)
            if not source or not target:
                return None
            try:
                source_stamp = datetime.fromisoformat(str(source.get("remote_utc", "")).replace("Z", "+00:00"))
                if source_stamp.tzinfo is None:
                    raise ValueError("source stamp has no timezone")
                value = (float(target["recorded_at"]) - source_stamp.timestamp()) * 1000
                if not math.isfinite(value) or value < 0:
                    raise ValueError("negative or invalid cross-clock delta")
                return value
            except (TypeError, ValueError, OverflowError):
                nonlocal invalid_stamps
                invalid_stamps += 1
                return None
        source_receive = source_utc_delta("gateway_received")
        if source_receive is not None:
            stage_values["source_sample_to_gateway_receive_ms"].append(source_receive)
        for name, start, end in (
            ("gateway_receive_to_enqueue_ms", "gateway_received", "generated"),
            ("source_to_enqueue_ms", "source_read", "generated"),
            ("enqueue_to_first_claim_ms", "generated", "claimed"),
            ("claim_to_request_ms", "claimed", "http_request_started"),
            ("request_round_trip_ms", "http_request_started", "http_response_received"),
            ("response_to_valid_ack_ms", "http_response_received", "valid_ack_received"),
            ("response_to_ack_commit_ms", "http_response_received", "sqlite_ack_commit_complete")):
            value = elapsed(start, end)
            if value is not None:
                stage_values[name].append(value)
        if message_id in source_read_ids:
            if first("lane_assigned_live"):
                initial_lanes["live"].add(message_id)
            if first("lane_assigned_history"):
                initial_lanes["history"].add(message_id)
            if any(event.startswith("lane_transition_") for event in events):
                demoted_ids.add(message_id)
            for event in events:
                if event.startswith("lane_transition_superseded"):
                    transition_reasons["superseded"].add(message_id)
                elif event.startswith("lane_transition_window_expired"):
                    transition_reasons["window_expired"].add(message_id)
        if message_id in source_read_ids and first("lane_claimed_live"):
            claimed_lanes["live"].add(message_id)
        if message_id in source_read_ids and first("lane_claimed_history"):
            claimed_lanes["history"].add(message_id)
        delivery_local = elapsed("source_read", "sqlite_ack_commit_complete")
        if delivery_local is not None:
            acked += 1
            stage_values["gateway_source_read_to_ack_ms"].append(delivery_local)
        delivery = source_utc_delta("sqlite_ack_commit_complete")
        if delivery is not None:
            stage_values["source_sample_to_ack_ms"].append(delivery)
            seconds = delivery / 1000
            lane = "live" if first("lane_claimed_live") else "history" if first("lane_claimed_history") else "unclaimed"
            for threshold in (5, 10, 30, 60):
                key = f"over_{threshold}s"
                if seconds > threshold:
                    delayed[key] += 1
                    delayed_by_lane[lane][key] += 1
    manifest_ids = snapshot.get("live_source_manifest_ids", set())
    return {"message_count_with_stage_events": len(by_id),
            "source_read_message_count": len(source_read_ids),
            "independent_source_manifest_count": len(manifest_ids),
            "manifest_source_witness_mismatch_count": len(manifest_ids ^ source_read_ids),
            "source_read_without_durable_enqueue_count": len(source_read_ids - generated_ids),
            "durable_enqueue_without_source_read_count": len(generated_ids - source_read_ids),
            "acknowledged_with_source_witness": acked,
            "demoted_message_count": len(demoted_ids),
            "lane_transition_message_count_by_reason": {name: len(ids) for name, ids in transition_reasons.items()},
            "initial_lane_assignment_count": {name: len(ids) for name, ids in initial_lanes.items()},
            "delivery_claimed_by_lane": {name: len(ids) for name, ids in claimed_lanes.items()},
            "server_receive_timestamp_count": server_receive_timestamp_count,
            "api_reported_stage_durations_ms": {name: _percentiles(values) for name, values in api_stage_values.items()},
            "delays": delayed, "delays_by_first_claim_lane": delayed_by_lane,
            "clock_or_stamp_anomaly_count": invalid_stamps,
            "clock_uncertainty_ms": None,
            "stages": {name: _percentiles(values) for name, values in stage_values.items()},
            "polling_diagnostics_ms": {name: _percentiles(values) for name, values in polling_measurements.items()},
            "coverage_note": "Gateway stages use monotonic clocks; FastAPI reports per-batch auth/pool/transaction/commit durations and server-receive UTC. Latest-snapshot update gaps/ages are inferred from persisted source timestamps and DB arrival times; cross-host clock uncertainty remains unmeasured. API durations are batch-level mapped to each message."}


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
            "live_sender_workers": LIVE_SENDER_WORKERS,
            "live_flush_interval_seconds": 0.2, "flush_interval_seconds": 0.5,
            "heartbeat_interval_seconds": 5, "metrics_interval_seconds": 5,
            "reconnect_delay_seconds": 0.5, "reconnect_max_seconds": 3,
            "sqlite_path": str(sqlite_path), "e2e_audit_enabled": True,
            "e2e_live_manifest_path": str(sqlite_path.with_name("live-source-manifest.jsonl")),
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
    runner_resource_samples = []
    final = {}
    try:
        process = launch_gateway([sys.executable, str(ROOT / "gateway/core.py"),
                                    "--config", str(config_path)], cwd=ROOT, env=child_env,
                                   stdin=subprocess.DEVNULL, stdout=log_stream, stderr=subprocess.STDOUT)
        outcome = "running"
        deadline = started + active_deadline_seconds
        while time.monotonic() < deadline:
            if process.poll() is not None:
                outcome = "gateway_exited_before_stop"
                break
            snapshot = await asyncio.to_thread(queue_snapshot, sqlite_path, history_ids, monitor_only=True)
            if len(runner_resource_samples) < 1024:
                runner_resource_samples.append(_runner_resource_sample(process.pid))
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
            "monitor": monitor, "runner_resource_samples": runner_resource_samples,
            "sqlite": final, "shutdown": status,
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
