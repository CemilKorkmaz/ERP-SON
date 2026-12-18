"""Shared, bounded short-regression and authorized one-hour Gateway soak harness.

Both profiles exercise the production Gateway subprocess, SQLite WAL queue, OPC UA
simulator and real HTTP API. The only simulated component is the deterministic local
transport interruption proxy; it forwards all healthy traffic to the real API.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import time
from pathlib import Path
from typing import Any

from gateway_backlog_harness import queue_snapshot
from gateway_recovery_harness import GatewayFaultProxy, ProductionGatewayRun

PROFILES = {
    "short": {"generation_seconds": 180, "faults": ((45, 30),),
              "description": "short regression; not a one-hour soak"},
    "long": {"generation_seconds": 3600, "faults": ((300, 30), (900, 120), (1800, 300)),
             "description": "authorized one-hour generation soak"},
}
MACHINE_COUNT = 3
POLL_INTERVAL_SECONDS = 2
HEALTHY_RECOVERY_WINDOW_SECONDS = 30
SAMPLE_INTERVAL_SECONDS = 5


def _queue_depth(path: Path) -> dict:
    """Cheap counter-only SQLite observation; full ID/audit reads happen at phase boundaries."""
    import sqlite3
    try:
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3) as db:
            row = db.execute("SELECT count(*), coalesce(sum(lane='history' AND error_blocked=0),0), "
                "coalesce(sum(lane='live' AND error_blocked=0),0), "
                "coalesce(sum(error_blocked=1),0), coalesce(sum(lease_until>? ),0) FROM outbound",
                (time.time(),)).fetchone()
            failed = db.execute("SELECT count(*) FROM error_queue").fetchone()[0]
        return {"total": int(row[0]), "history": int(row[1]), "live": int(row[2]),
                "blocked": int(row[3]), "in_flight": int(row[4]), "failed": int(failed)}
    except (OSError, sqlite3.Error):
        return {"total": None, "history": None, "live": None, "blocked": None,
                "in_flight": None, "failed": None}


def _proc_sample(pid: int | None) -> dict[str, Any]:
    """Return bounded process metrics; unavailable values remain null."""
    if not isinstance(pid, int) or pid <= 0:
        return {"available": False, "rss_bytes": None, "vms_bytes": None,
                "thread_count": None, "fd_count": None, "cpu_time_seconds": None}
    if os.name == "nt":
        import psutil
        try:
            process = psutil.Process(pid)
            # A Windows venv PID can refer to the launcher rather than the worker.
            processes = [process] + process.children(recursive=True)
            memory = [p.memory_info() for p in processes]
            return {"available": True, "rss_bytes": sum(m.rss for m in memory),
                    "vms_bytes": sum(m.vms for m in memory),
                    "thread_count": sum(p.num_threads() for p in processes),
                    "fd_count": sum(p.num_handles() for p in processes),
                    "cpu_time_seconds": sum(sum(p.cpu_times()[:2]) for p in processes)}
        except psutil.Error:
            return _proc_sample(None)
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="ascii")
        values = {}
        for line in status.splitlines():
            key, _, value = line.partition(":")
            if key in {"VmRSS", "VmSize", "Threads"}:
                values[key] = int(value.strip().split()[0])
        fd_count = len(list(Path(f"/proc/{pid}/fd").iterdir()))
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
        stat_fields = stat[stat.rfind(")") + 2:].split()
        cpu_ticks = int(stat_fields[11]) + int(stat_fields[12])
        cpu_time_seconds = cpu_ticks / os.sysconf("SC_CLK_TCK")
        return {"available": all(k in values for k in ("VmRSS", "VmSize", "Threads")),
                "rss_bytes": values.get("VmRSS", 0) * 1024 if "VmRSS" in values else None,
                "vms_bytes": values.get("VmSize", 0) * 1024 if "VmSize" in values else None,
                "thread_count": values.get("Threads"), "fd_count": fd_count,
                "cpu_time_seconds": cpu_time_seconds}
    except (OSError, ValueError, IndexError):
        return {"available": False, "rss_bytes": None, "vms_bytes": None,
                "thread_count": None, "fd_count": None, "cpu_time_seconds": None}


def _offline_origin_backlog_metrics(fault: dict, source_epoch_by_id: dict[str, float],
                                    ack_epoch_by_id: dict[str, float]) -> dict:
    """Measure completion of messages sourced during one outage, independent of fresh ACK recovery."""
    start_epoch, end_epoch = fault.get("started_epoch"), fault.get("ended_epoch")
    if (not isinstance(start_epoch, (int, float)) or isinstance(start_epoch, bool)
            or not isinstance(end_epoch, (int, float)) or isinstance(end_epoch, bool)
            or not math.isfinite(start_epoch) or not math.isfinite(end_epoch)):
        return {"offline_origin_source_count": None, "offline_origin_acknowledged_count": None,
                "offline_origin_backlog_completion_seconds": None}
    origin_ids = {message_id for message_id, stamp in source_epoch_by_id.items()
        if isinstance(stamp, (int, float)) and not isinstance(stamp, bool)
        and math.isfinite(stamp) and start_epoch <= stamp <= end_epoch}
    acknowledged_ids = {message_id for message_id in origin_ids if message_id in ack_epoch_by_id
        and isinstance(ack_epoch_by_id[message_id], (int, float))
        and not isinstance(ack_epoch_by_id[message_id], bool)
        and math.isfinite(ack_epoch_by_id[message_id])}
    completed = (round(max(ack_epoch_by_id[mid] for mid in origin_ids) - end_epoch, 3)
        if origin_ids and len(acknowledged_ids) == len(origin_ids) else None)
    return {"offline_origin_source_count": len(origin_ids),
        "offline_origin_acknowledged_count": len(acknowledged_ids),
        "offline_origin_backlog_completion_seconds": completed}


def _summary(samples: list[float]) -> dict[str, float | int | None]:
    if not samples:
        return {"count": 0, "p50": None, "p95": None, "max": None, "end": None,
                "trend_per_hour": None}
    ordered = sorted(samples)
    def pct(fraction: float) -> float:
        return round(ordered[min(len(ordered)-1, int((len(ordered)-1)*fraction))], 3)
    trend = (samples[-1] - samples[0]) / max(1, len(samples)-1)
    return {"count": len(samples), "p50": pct(.50), "p95": pct(.95),
            "max": round(max(samples), 3), "end": round(samples[-1], 3),
            "trend_per_hour": round(trend * 3600 / SAMPLE_INTERVAL_SECONDS, 3)}


def _summary_with_elapsed(samples: list[float], elapsed_seconds: list[float]) -> dict:
    """Summarize ordered resource samples with a trend based on measured timestamps."""
    result = _summary(samples)
    if len(samples) != len(elapsed_seconds) or len(samples) < 2:
        result["trend_per_hour"] = None
        result["trend_elapsed_seconds"] = None
        return result
    span = float(elapsed_seconds[-1]) - float(elapsed_seconds[0])
    if not math.isfinite(span) or span <= 0:
        result["trend_per_hour"] = None
        result["trend_elapsed_seconds"] = None
        return result
    result["trend_per_hour"] = round((float(samples[-1]) - float(samples[0])) * 3600 / span, 3)
    result["trend_elapsed_seconds"] = round(span, 3)
    return result


def _cpu_percent_samples(rows: list[dict], process_name: str) -> list[tuple[float, float]]:
    """Derive process CPU utilization from cumulative Linux /proc CPU time samples."""
    result = []
    previous = None
    for row in rows:
        sample = row.get(process_name) if isinstance(row, dict) else None
        elapsed = row.get("elapsed") if isinstance(row, dict) else None
        cpu_time = sample.get("cpu_time_seconds") if isinstance(sample, dict) else None
        if (not isinstance(elapsed, (int, float)) or isinstance(elapsed, bool)
                or not isinstance(cpu_time, (int, float)) or isinstance(cpu_time, bool)
                or not sample.get("available")):
            previous = None
            continue
        current = (float(elapsed), float(cpu_time))
        if previous is not None:
            delta_wall = current[0] - previous[0]
            delta_cpu = current[1] - previous[1]
            if delta_wall > 0 and delta_cpu >= 0:
                result.append((current[0], round(100 * delta_cpu / delta_wall, 3)))
        previous = current
    return result


def _sampling_summary(workdir: Path) -> dict:
    import json
    from datetime import datetime, timezone
    per_machine: dict[str, list[float]] = {}
    manifest = workdir / "live-source-manifest.jsonl"
    anomalies = 0
    try:
        with manifest.open("r", encoding="utf-8") as stream:
            for line in stream:
                item = json.loads(line)
                machine = item.get("machine_id")
                stamp = item.get("source_timestamp")
                parsed = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
                if parsed.tzinfo is None: parsed = parsed.replace(tzinfo=timezone.utc)
                per_machine.setdefault(str(machine), []).append(parsed.timestamp())
    except (OSError, ValueError, TypeError):
        return {"available": False, "machine_count": 0, "interval_seconds": _summary([]),
                "delay_ms": _summary([]), "clock_anomaly_count": None,
                "source_read_count_by_machine": None, "reference_delay_p95_ms": 250}
    intervals, delays = [], []
    counts = {}
    for machine, stamps in per_machine.items():
        ordered = sorted(stamps)
        counts[machine] = len(ordered)
        for left, right in zip(ordered, ordered[1:]):
            delta = right-left
            if delta < 0:
                anomalies += 1
                continue
            intervals.append(delta)
            delays.append((delta-POLL_INTERVAL_SECONDS)*1000)
    return {"available": bool(intervals), "machine_count": len(per_machine),
        "interval_seconds": _summary(intervals), "delay_ms": _summary(delays),
        "clock_anomaly_count": anomalies, "source_read_count_by_machine": counts,
        "reference_delay_p95_ms": 250,
        "reference_is_acceptance_gate": False}


def _resource_report(rows: list[dict], generation_ended: float, final_queue: dict,
                     post_drain_first: dict, post_drain_second: dict,
                     post_drain_interval: float) -> dict:
    result = {}
    warmup_end = min(60.0, max(10.0, generation_ended * .1))
    for process_name in ("gateway", "api"):
        selected_rows = [row for row in rows if isinstance(row.get(process_name), dict)]
        selected = [row[process_name] for row in selected_rows]
        metrics = {}
        for key in ("rss_bytes", "vms_bytes", "thread_count", "fd_count"):
            def extract(window_rows):
                observed = [(float(row[process_name][key]), float(row["elapsed"])) for row in window_rows
                    if row[process_name].get("available") is True
                    and isinstance(row[process_name].get(key), (int, float))
                    and not isinstance(row[process_name].get(key), bool)
                    and math.isfinite(row[process_name][key])]
                return _summary_with_elapsed([value for value, _elapsed in observed],
                    [elapsed for _value, elapsed in observed])
            baseline_rows = selected_rows[:1]
            warmup_rows = [row for row in selected_rows if row["elapsed"] <= warmup_end]
            metrics[key] = {"baseline": extract(baseline_rows),
                "warmup": extract(warmup_rows), "full_run": extract(selected_rows)}
        cpu_samples = _cpu_percent_samples(rows, process_name)
        metrics["cpu_percent"] = {"baseline": _summary_with_elapsed([], []),
            "warmup": _summary_with_elapsed([value for elapsed, value in cpu_samples if elapsed <= warmup_end],
                [elapsed for elapsed, _value in cpu_samples if elapsed <= warmup_end]),
            "full_run": _summary_with_elapsed([value for _elapsed, value in cpu_samples],
                [elapsed for elapsed, _value in cpu_samples])}
        metrics["availability"] = bool(selected) and all(x.get("available") is True for x in selected)
        metrics["sample_count"] = len(selected)
        metrics["warmup_window_seconds"] = round(warmup_end, 3)
        metrics["fd_count"]["unit"] = "windows_handles" if os.name == "nt" else "file_descriptors"
        result[process_name] = metrics
    post_drain_row = next((row for row in reversed(rows)
        if row.get("phase") == "drain" and row.get("queue", {}).get("total") == 0
        and row.get("gateway", {}).get("available") is True), None)
    result["post_drain_process_observation"] = ({"available": True,
        "elapsed_seconds": round(float(post_drain_row["elapsed"]), 3), "queue_depth": 0,
        **{name: {key: post_drain_row.get(name, {}).get(key)
            for key in ("rss_bytes", "vms_bytes", "cpu_time_seconds", "thread_count", "fd_count", "available")}
           for name in ("gateway", "api")}} if post_drain_row is not None else {
        "available": False, "elapsed_seconds": None, "queue_depth": None,
        **{name: {key: None for key in
            ("rss_bytes", "vms_bytes", "cpu_time_seconds", "thread_count", "fd_count", "available")}
            for name in ("gateway", "api")}})
    queue_values = [float(r["queue"]["total"]) for r in rows if r["queue"].get("total") is not None]
    post_drain = [float(r["queue"]["total"]) for r in rows
                  if r["elapsed"] >= generation_ended and r["queue"].get("total") is not None]
    boundary_rows = [r for r in rows if r["phase"] == "drain" and r["elapsed"] == generation_ended]
    boundary_depth = boundary_rows[-1]["queue"].get("total") if boundary_rows else None
    drain_end_depth = post_drain_first.get("total")
    generation_values = [float(r["queue"]["total"]) for r in rows
        if r["elapsed"] < generation_ended and r["queue"].get("total") is not None]
    result["queue"] = {"backlog_growth_during_generation": (round(generation_values[-1]-generation_values[0], 3)
                           if len(generation_values) > 1 else None),
        "drain_growth_after_generation_end": (float(drain_end_depth - boundary_depth)
                           if drain_end_depth is not None and boundary_depth is not None else None),
        "post_drain_queue_depth": final_queue.get("total"),
        "post_drain_growth": (float(post_drain_second["total"] - post_drain_first["total"])
            if post_drain_first.get("total") is not None and post_drain_second.get("total") is not None else None),
        "post_drain_samples": 2 if post_drain_first.get("total") is not None
            and post_drain_second.get("total") is not None else 0,
        "post_drain_observation_interval_seconds": round(post_drain_interval, 3),
        "availability": {"backlog_growth_during_generation": len(generation_values) > 1,
            "drain_growth_after_generation_end": drain_end_depth is not None and boundary_depth is not None,
            "post_drain_growth": post_drain_first.get("total") is not None
                and post_drain_second.get("total") is not None}}
    result["sampling"] = {"sample_interval_seconds": SAMPLE_INTERVAL_SECONDS,
                          "sample_count": len(rows), "availability": bool(rows)}
    return result


def validate_required_resource_measurements(run: dict) -> dict:
    """Validate required evidence without conflating numeric zero with unavailable data.

    This is shared by the disposable-PostgreSQL short regression and the protected cloud
    runner. Availability is a schema/type/finiteness question; the zero-growth requirement
    is reported separately as a performance criterion.
    """
    sentinel = object()

    def is_finite_number(value):
        try:
            return math.isfinite(value)
        except (OverflowError, TypeError, ValueError):
            return False

    resource = run.get("resource_report") if isinstance(run, dict) else None
    resource = resource if isinstance(resource, dict) else {}
    final = run.get("final_queue") if isinstance(run, dict) else None
    final = final if isinstance(final, dict) else {}
    checks: dict[str, dict] = {}

    def store(name: str, value, valid: bool, reason: str | None = None):
        safe_value = value if (isinstance(value, bool) or
            (isinstance(value, (int, float)) and not isinstance(value, bool) and is_finite_number(value))) else None
        checks[name] = {"valid": bool(valid), "value": safe_value,
                        "reason": None if valid else (reason or "invalid_value")}
        return bool(valid)

    def get_path(root, *keys):
        value = root
        for key in keys:
            if not isinstance(value, dict) or key not in value:
                return sentinel
            value = value[key]
        return value

    def boolean(name: str, value, expected=True):
        if value is sentinel: return store(name, None, False, "missing")
        if value is None: return store(name, None, False, "null")
        if not isinstance(value, bool): return store(name, value, False, "not_boolean")
        return store(name, value, value is expected, None if value is expected else "not_available")

    def finite(name: str, value, *, positive=False, nonnegative=False):
        if value is sentinel: return store(name, None, False, "missing")
        if value is None: return store(name, None, False, "null")
        if isinstance(value, bool): return store(name, None, False, "boolean_not_numeric")
        if not isinstance(value, (int, float)): return store(name, value, False, "not_numeric")
        if not is_finite_number(value): return store(name, None, False, "non_finite")
        if positive and value <= 0: return store(name, value, False, "not_positive")
        if nonnegative and value < 0: return store(name, value, False, "negative")
        return store(name, value, True)

    def integer(name: str, value, *, positive=False, nonnegative=False):
        if value is sentinel: return store(name, None, False, "missing")
        if value is None: return store(name, None, False, "null")
        if isinstance(value, bool): return store(name, None, False, "boolean_not_integer")
        if not isinstance(value, int): return store(name, value, False, "not_integer")
        if positive and value <= 0: return store(name, value, False, "not_positive")
        if nonnegative and value < 0: return store(name, value, False, "negative")
        return store(name, value, True)

    for name in ("gateway", "api"):
        process = get_path(resource, name)
        process = process if isinstance(process, dict) else {}
        boolean(f"{name}.availability", get_path(process, "availability"))
        process_sample_count = get_path(process, "sample_count")
        integer(f"{name}.sample_count", process_sample_count, positive=True)
        resource_sample_count = get_path(resource, "sampling", "sample_count")
        if (isinstance(process_sample_count, int) and not isinstance(process_sample_count, bool)
                and isinstance(resource_sample_count, int) and not isinstance(resource_sample_count, bool)
                and process_sample_count != resource_sample_count):
            store(f"{name}.sample_count_matches_resource_samples", None, False, "sample_count_mismatch")
        for metric in ("rss_bytes", "vms_bytes", "thread_count", "fd_count", "cpu_percent"):
            summary = get_path(process, metric, "full_run")
            if not isinstance(summary, dict): summary = {}
            integer(f"{name}.{metric}.full_run.count", get_path(summary, "count"), positive=True)
            for statistic in ("p50", "p95", "max", "end"):
                finite(f"{name}.{metric}.full_run.{statistic}", get_path(summary, statistic), nonnegative=True)

    queue_availability = get_path(resource, "queue", "availability")
    queue_availability = queue_availability if isinstance(queue_availability, dict) else {}
    queue_growth_values = {}
    for key in ("backlog_growth_during_generation", "drain_growth_after_generation_end", "post_drain_growth"):
        boolean(f"queue.availability.{key}", get_path(queue_availability, key))
        value = get_path(resource, "queue", key)
        queue_growth_values[key] = value
        finite(f"queue.{key}", value)
    integer("sqlite.bytes", get_path(final, "sqlite_bytes"), nonnegative=True)
    integer("sqlite.wal_bytes", get_path(final, "wal_bytes"), nonnegative=True)
    boolean("resource_report.sampling.availability", get_path(resource, "sampling", "availability"))
    integer("resource_report.sampling.sample_count", get_path(resource, "sampling", "sample_count"), positive=True)
    sqlite_integrity = get_path(final, "sqlite_integrity")
    if sqlite_integrity is sentinel:
        store("sqlite.integrity", None, False, "missing")
    elif sqlite_integrity is None:
        store("sqlite.integrity", None, False, "null")
    else:
        store("sqlite.integrity", sqlite_integrity == "ok", sqlite_integrity == "ok", "not_ok")

    for metric in ("opcua_metrics", "scheduling_metrics", "sampling_metrics"):
        block = get_path(run, metric)
        if not isinstance(block, dict): block = {}
        boolean(f"{metric}.available", get_path(block, "available"))
    integer("sampling.machine_count", get_path(run, "sampling_metrics", "machine_count"), positive=True)
    if get_path(run, "sampling_metrics", "machine_count") != MACHINE_COUNT:
        store("sampling.machine_count_is_three", get_path(run, "sampling_metrics", "machine_count"), False, "wrong_machine_count")
    integer("sampling.clock_anomaly_count", get_path(run, "sampling_metrics", "clock_anomaly_count"), nonnegative=True)
    if get_path(run, "sampling_metrics", "clock_anomaly_count") != 0:
        store("sampling.clock_anomaly_count_is_zero", get_path(run, "sampling_metrics", "clock_anomaly_count"), False, "clock_anomaly_observed")
    finite("sampling.interval_seconds.p95", get_path(run, "sampling_metrics", "interval_seconds", "p95"), nonnegative=True)
    finite("sampling.delay_ms.p95", get_path(run, "sampling_metrics", "delay_ms", "p95"))
    machine_counts = get_path(run, "sampling_metrics", "source_read_count_by_machine")
    if not isinstance(machine_counts, dict): machine_counts = {}
    integer("sampling.machine_source_counts_count", len(machine_counts), positive=True)
    for index, (_machine, count) in enumerate(sorted(machine_counts.items())[:MACHINE_COUNT], 1):
        integer(f"sampling.source_count.machine_{index}", count, positive=True)
    if len(machine_counts) != MACHINE_COUNT:
        store("sampling.source_counts_for_all_machines", len(machine_counts), False, "wrong_machine_count")

    finite("opcua.machine_read_latency_ms.p95", get_path(run, "opcua_metrics", "machine_read_latency_ms", "p95"), nonnegative=True)
    integer("opcua.source_read_count", get_path(run, "opcua_metrics", "source_read_count"), positive=True)
    for metric in ("poll_start_drift_ms", "poll_elapsed_to_sample_ms"):
        integer(f"scheduling.{metric}.count", get_path(run, "scheduling_metrics", metric, "count"), positive=True)
        finite(f"scheduling.{metric}.p95", get_path(run, "scheduling_metrics", metric, "p95"), nonnegative=True)

    integer("http.response_latency_ms.count", get_path(run, "http_metrics", "response_latency_ms", "count"), positive=True)
    finite("http.response_latency_ms.p95", get_path(run, "http_metrics", "response_latency_ms", "p95"), nonnegative=True)
    for metric in ("gateway_source_read_to_ack_ms", "source_sample_to_ack_ms"):
        integer(f"ack_timing.{metric}.count", get_path(run, "gateway_timing_aggregates", metric, "count"), positive=True)
        finite(f"ack_timing.{metric}.p95", get_path(run, "gateway_timing_aggregates", metric, "p95"), nonnegative=True)
    timing_anomalies = get_path(run, "gateway_timing_aggregates", "clock_or_stamp_anomaly_count")
    integer("ack_timing.clock_or_stamp_anomaly_count", timing_anomalies, nonnegative=True)
    if timing_anomalies != 0:
        store("ack_timing.clock_anomaly_free", timing_anomalies, False, "clock_anomaly_observed")

    boolean("latency.populations_are_disjoint", get_path(run, "live_latency_populations_ms", "populations_are_disjoint"))
    for population in ("healthy_source_read_to_ack", "interruption_origin_source_read_to_ack"):
        integer(f"latency.{population}.count", get_path(run, "live_latency_populations_ms", population, "count"), positive=True)
        finite(f"latency.{population}.p95", get_path(run, "live_latency_populations_ms", population, "p95"), nonnegative=True)

    failed = [name for name, result in checks.items() if result["valid"] is not True]
    post_drain = queue_growth_values.get("post_drain_growth", sentinel)
    post_drain_zero_passed = (post_drain is not sentinel and not isinstance(post_drain, bool)
        and isinstance(post_drain, (int, float)) and is_finite_number(post_drain) and post_drain == 0)
    performance = {"post_drain_growth_zero": {"passed": post_drain_zero_passed,
        "value": post_drain if post_drain is not sentinel and isinstance(post_drain, (int, float))
            and not isinstance(post_drain, bool) and is_finite_number(post_drain) else None,
        "reason": None if post_drain_zero_passed else
            ("measurement_unavailable_or_invalid" if "queue.post_drain_growth" in failed else "nonzero_growth")}}
    return {"available": not failed, "failed_measurements": failed,
        "measurements": checks, "performance_criteria": performance}


async def run_profile(*, profile: str, workdir: Path, api_url: str, token: str,
                      run_id: str, tenant_id: str, factory_id: str, gateway_id: str,
                      machine_ids: tuple[str, ...], gateway_pid: int | None = None,
                      api_pid: int | None = None, generation_seconds: float | None = None,
                      recovery_window_seconds: float = HEALTHY_RECOVERY_WINDOW_SECONDS,
                      fault_plan: tuple[tuple[float, float], ...] | None = None) -> dict:
    """Run one profile and return private in-memory ID sets plus JSON-safe evidence."""
    if profile not in PROFILES:
        raise ValueError("unsupported_soak_profile")
    if len(machine_ids) != MACHINE_COUNT:
        raise ValueError("soak_requires_exactly_three_machines")
    spec = PROFILES[profile]
    duration = float(generation_seconds if generation_seconds is not None else spec["generation_seconds"])
    plan = tuple(fault_plan if fault_plan is not None else spec["faults"])
    if duration <= 0 or any(start < 0 or span <= 0 or start + span > duration
                            for start, span in plan):
        raise ValueError("invalid_soak_fault_schedule")
    if any(plan[i][0] + plan[i][1] + recovery_window_seconds > plan[i+1][0]
           for i in range(len(plan)-1)):
        raise ValueError("faults_must_be_nonoverlapping_with_healthy_recovery_windows")

    workdir.mkdir(parents=True, exist_ok=True)
    sqlite_path = workdir / "gateway-soak.sqlite3"
    proxy = GatewayFaultProxy(api_url)
    await proxy.start()
    gateway = ProductionGatewayRun(workdir=workdir, sqlite_path=sqlite_path,
        proxy_url=proxy.url, token=token, run_id=run_id, tenant_id=tenant_id,
        factory_id=factory_id, gateway_id=gateway_id, machine_ids=machine_ids,
        poll_interval_seconds=POLL_INTERVAL_SECONDS, batch_size=10,
        shutdown_drain_timeout_seconds=45)
    observations: list[dict] = []
    interruptions = []
    recovery_proofs = []
    recovery_starts: list[float] = []
    started_epoch = None
    last_snapshot = None
    last_audit_sample = 0.0
    gateway_exit = None
    start = time.monotonic()
    generation_ended = None
    peak = {"total": 0, "live": 0, "history": 0, "in_flight": 0, "blocked": 0, "failed": 0}
    try:
        await gateway.start()
        start = time.monotonic()
        started_epoch = time.time()
        fault_index = 0
        active_fault = None
        while time.monotonic() - start < duration:
            if gateway.process is None or gateway.process.poll() is not None:
                raise RuntimeError("gateway_exited_during_soak")
            elapsed = time.monotonic() - start
            if last_snapshot is None or time.monotonic() - last_audit_sample >= SAMPLE_INTERVAL_SECONDS:
                last_snapshot = queue_snapshot(sqlite_path)
                last_audit_sample = time.monotonic()
            if recovery_proofs and not recovery_proofs[-1]["recovery_observed"]:
                proof = recovery_proofs[-1]
                proof["healthy_window_observed_seconds"] = round(time.monotonic() - recovery_starts[-1], 3)
                if last_snapshot is not None:
                    source_times = {mid: stamp for event, mid, stamp in last_snapshot["audit"]
                                    if event == "source_read"}
                    ack_times = {mid: stamp for event, mid, stamp in last_snapshot["audit"]
                                 if event in {"acknowledged", "duplicate_ack"}}
                    fresh_acks = [mid for mid, stamp in source_times.items()
                                  if stamp >= interruptions[-1]["ended_epoch"]
                                  and mid in ack_times and ack_times[mid] >= interruptions[-1]["ended_epoch"]]
                    proof["successful_live_response_count"] = len(fresh_acks)
                    if fresh_acks and proof["recovery_latency_seconds"] is None:
                        proof["recovery_latency_seconds"] = round(min(
                            ack_times[mid] for mid in fresh_acks) - interruptions[-1]["ended_epoch"], 3)
                if (proof["healthy_window_observed_seconds"] >= recovery_window_seconds
                        and proof["successful_live_response_count"] > 0):
                    proof["recovery_observed"] = True
                    proof["recovery_window_ended_elapsed_seconds"] = round(time.monotonic() - start, 3)
                    proof["recovery_window_ended_epoch"] = time.time()
                    proof["first_fresh_live_ack_latency_seconds"] = proof["recovery_latency_seconds"]
            if fault_index < len(plan) and active_fault is None and elapsed >= plan[fault_index][0]:
                if recovery_proofs and not recovery_proofs[-1]["recovery_observed"]:
                    raise RuntimeError("healthy_recovery_window_not_observed_before_next_fault")
                requested_start, requested_duration = plan[fault_index]
                proxy.reset_fault_window()
                proxy.blocked = True
                active_fault = {"index": fault_index + 1, "requested_start_seconds": requested_start,
                    "requested_duration_seconds": requested_duration, "started_monotonic": time.monotonic(),
                    "started_elapsed_seconds": elapsed, "first_blocked_request_seconds": None,
                    "queue_depth_at_start": _queue_depth(sqlite_path).get("total"),
                    "blocked_requests": 0, "blocked_batches": 0, "blocked_messages": 0}
            if active_fault and time.monotonic() - active_fault["started_monotonic"] >= active_fault["requested_duration_seconds"]:
                proxy.blocked = False
                ended = time.monotonic()
                active_fault["ended_elapsed_seconds"] = ended - start
                active_fault["measured_duration_seconds"] = ended - active_fault["started_monotonic"]
                active_fault["first_blocked_request_seconds"] = (
                    proxy.first_blocked_request_at - active_fault["started_monotonic"]
                    if proxy.first_blocked_request_at is not None else None)
                active_fault["started_epoch"] = time.time() - active_fault["measured_duration_seconds"]
                active_fault["ended_epoch"] = time.time()
                active_fault["blocked_requests"] = proxy.blocked_request_count
                active_fault["blocked_batches"] = proxy.blocked_batch_count
                active_fault["blocked_heartbeat_requests"] = proxy.blocked_heartbeat_count
                active_fault["blocked_other_requests"] = proxy.blocked_other_count
                active_fault["blocked_messages"] = proxy.blocked_message_count
                measured = active_fault["measured_duration_seconds"]
                active_fault["blocked_http_requests_per_second"] = round(proxy.blocked_request_count / measured, 3) if measured else None
                active_fault["blocked_batch_requests_per_second"] = round(proxy.blocked_batch_count / measured, 3) if measured else None
                active_fault["blocked_heartbeat_requests_per_second"] = round(proxy.blocked_heartbeat_count / measured, 3) if measured else None
                for process_name in ("gateway", "api"):
                    cpu_during_fault = [value for sample_elapsed, value in _cpu_percent_samples(observations, process_name)
                        if active_fault["started_elapsed_seconds"] <= sample_elapsed <= active_fault["ended_elapsed_seconds"]]
                    active_fault[f"{process_name}_cpu_percent_during_fault"] = _summary(cpu_during_fault)
                active_fault["queue_depth_before_recovery"] = _queue_depth(sqlite_path)["total"]
                active_fault["queue_growth_during_fault"] = (
                    active_fault["queue_depth_before_recovery"] - active_fault["queue_depth_at_start"]
                    if active_fault["queue_depth_before_recovery"] is not None
                    and active_fault["queue_depth_at_start"] is not None else None)
                interruptions.append({k: v for k, v in active_fault.items() if k != "started_monotonic"})
                recovery_starts.append(ended)
                recovery_proofs.append({"fault_index": active_fault["index"],
                    "healthy_window_target_seconds": recovery_window_seconds,
                    "healthy_window_observed_seconds": 0,
                    "recovery_observed": False, "recovery_latency_seconds": None,
                    "first_fresh_live_ack_latency_seconds": None,
                    "recovery_window_ended_elapsed_seconds": None,
                    "recovery_window_ended_epoch": None,
                    "successful_live_response_count": 0})
                active_fault = None
                fault_index += 1
            snapshot = _queue_depth(sqlite_path)
            peak["total"] = max(peak["total"], snapshot.get("total") or 0)
            peak["live"] = max(peak["live"], snapshot.get("live") or 0)
            peak["history"] = max(peak["history"], snapshot.get("history") or 0)
            for category in ("in_flight", "blocked", "failed"):
                peak[category] = max(peak[category], snapshot.get(category) or 0)
            if not observations or time.monotonic() - observations[-1]["sample_monotonic"] >= SAMPLE_INTERVAL_SECONDS:
                observations.append({"sample_monotonic": time.monotonic(), "elapsed": elapsed,
                    "phase": "generation", "queue": snapshot,
                    "gateway": _proc_sample(gateway.process.pid if gateway.process else gateway_pid),
                    "api": _proc_sample(api_pid)})
            await asyncio.sleep(1.0)
        generation_ended = time.monotonic() - start
        if active_fault:
            proxy.blocked = False
            raise RuntimeError("fault_window_exceeded_generation_boundary")
        if recovery_proofs and not recovery_proofs[-1]["recovery_observed"]:
            raise RuntimeError("final_healthy_recovery_window_not_observed")
        generation_boundary = _queue_depth(sqlite_path)
        observations.append({"sample_monotonic": time.monotonic(), "elapsed": generation_ended,
            "phase": "drain", "queue": generation_boundary,
            "gateway": _proc_sample(gateway.process.pid if gateway.process else gateway_pid),
            "api": _proc_sample(api_pid)})
        # Graceful SIGTERM stops source generation and lets the production sender drain for
        # its configured 45-second bound. Observe queue/resources during that actual window.
        drain_started = time.monotonic()
        stop_task = asyncio.create_task(gateway.stop(graceful=True))
        last_drain_resource_sample = None
        while not stop_task.done() and time.monotonic() - drain_started < 55:
            if gateway.process is not None and gateway.process.poll() is not None:
                break
            now = time.monotonic()
            if last_drain_resource_sample is None or now - last_drain_resource_sample >= .5:
                snapshot = _queue_depth(sqlite_path)
                gateway_sample = _proc_sample(gateway.process.pid if gateway.process else gateway_pid)
                if not gateway_sample.get("available") and gateway.process is not None and gateway.process.poll() is not None:
                    break
                observations.append({"sample_monotonic": now, "elapsed": now-start,
                    "phase": "drain", "queue": snapshot,
                    "gateway": gateway_sample, "api": _proc_sample(api_pid)})
                last_drain_resource_sample = now
            await asyncio.sleep(.1)
        gateway_exit = await stop_task
        drain_duration = time.monotonic() - drain_started
        post_drain_first = _queue_depth(sqlite_path)
        post_drain_start = time.monotonic()
        await asyncio.sleep(5)
        post_drain_second = _queue_depth(sqlite_path)
        post_drain_interval = time.monotonic() - post_drain_start
        final = queue_snapshot(sqlite_path)
        from gateway_backlog_harness import timing_aggregates
        timing = timing_aggregates(final)
        sampling = _sampling_summary(workdir)
        nominal_samples_per_machine = int(duration // POLL_INTERVAL_SECONDS)
        source_counts = sampling.get("source_read_count_by_machine")
        sampling["nominal_expected_source_reads_per_machine"] = nominal_samples_per_machine
        sampling["source_count_delta_from_nominal"] = ({key: value - nominal_samples_per_machine
            for key, value in source_counts.items() if isinstance(value, int) and not isinstance(value, bool)}
            if isinstance(source_counts, dict) else None)
        retry_events = [mid for event, mid, _ in final.get("audit", []) if event == "retry"]
        http_latencies = [row["latency_ms"] for row in proxy.response_observations
                          if isinstance(row.get("latency_ms"), (int, float))]
        http_statuses = {str(code): sum(1 for row in proxy.response_observations if row.get("status") == code)
                         for code in (200, 201, 202, 400, 401, 403, 404, 429, 500, 502, 503)}
        events_by_id: dict[str, dict[str, list[dict]]] = {}
        for row in final.get("timing_audit", []):
            if isinstance(row, dict) and isinstance(row.get("message_id"), str) and isinstance(row.get("event"), str):
                events_by_id.setdefault(row["message_id"], {}).setdefault(row["event"], []).append(row)
        outage_origin_latencies, healthy_origin_latencies = [], []
        recovery_period_latencies, steady_healthy_latencies, unclassified_healthy_latencies = [], [], []
        source_epoch_by_id, ack_epoch_by_id = {}, {}
        recovery_intervals = []
        for fault, proof in zip(interruptions, recovery_proofs):
            window_end = proof.get("recovery_window_ended_epoch")
            recovery_intervals.append((fault.get("ended_epoch"), window_end))
        for message_id, events in events_by_id.items():
            sources = events.get("source_read", [])
            acknowledgements = events.get("sqlite_ack_commit_complete", [])
            if sources:
                source = min(sources, key=lambda item: item.get("monotonic_ns", 0))
                source_epoch = source.get("recorded_at")
                if isinstance(source_epoch, (int, float)) and not isinstance(source_epoch, bool) and math.isfinite(source_epoch):
                    source_epoch_by_id[message_id] = float(source_epoch)
            if acknowledgements:
                ack = min(acknowledgements, key=lambda item: item.get("monotonic_ns", 0))
                ack_epoch = ack.get("recorded_at")
                if isinstance(ack_epoch, (int, float)) and not isinstance(ack_epoch, bool) and math.isfinite(ack_epoch):
                    ack_epoch_by_id[message_id] = float(ack_epoch)
            if not sources or not acknowledgements: continue
            source = min(sources, key=lambda item: item.get("monotonic_ns", 0))
            ack = min(acknowledgements, key=lambda item: item.get("monotonic_ns", 0))
            left, right = source.get("monotonic_ns"), ack.get("monotonic_ns")
            if not isinstance(left, int) or not isinstance(right, int) or right < left: continue
            latency = (right-left)/1_000_000
            origin = source_epoch_by_id.get(message_id)
            if origin is None: continue
            is_outage = any(item["started_epoch"] <= origin <= item["ended_epoch"] for item in interruptions)
            (outage_origin_latencies if is_outage else healthy_origin_latencies).append(latency)
            if not is_outage:
                in_recovery = any(isinstance(begin, (int, float)) and isinstance(end, (int, float))
                    and begin <= origin <= end for begin, end in recovery_intervals)
                recovery_boundary_unknown = any(isinstance(begin, (int, float)) and end is None
                    and begin <= origin for begin, end in recovery_intervals)
                if in_recovery:
                    recovery_period_latencies.append(latency)
                elif recovery_boundary_unknown:
                    unclassified_healthy_latencies.append(latency)
                else:
                    steady_healthy_latencies.append(latency)
        for fault in interruptions:
            fault.update(_offline_origin_backlog_metrics(fault, source_epoch_by_id, ack_epoch_by_id))
        initial_queue = next((row["queue"] for row in observations if row["queue"].get("total") is not None), {})
        return {"profile": profile, "profile_description": spec["description"],
            "generation_target_seconds": duration, "generation_measured_seconds": round(generation_ended, 3),
            "machine_count": MACHINE_COUNT, "sampling_interval_seconds": POLL_INTERVAL_SECONDS,
            "interruption_plan": [{"requested_duration_seconds": span,
                                    "scheduled_generation_second": at} for at, span in plan],
            "interruptions": interruptions, "recovery_proofs": recovery_proofs,
            "fault_measurement_policy": "Actual local fault interval is measured from block toggle to unblock toggle; first blocked request and observed counts are separately reported.",
            "bounded_drain_seconds": 45, "drain_measured_seconds": round(drain_duration, 3),
            "gateway_shutdown": gateway_exit, "gateway_process_terminated_by_harness": False,
            "proxy": {"blocked_requests": proxy.total_blocked_request_count,
                "blocked_batches": proxy.total_blocked_batch_count, "blocked_messages": proxy.total_blocked_message_count,
                "successful_http_requests": proxy.forwarded_request_count,
                "upstream_transport_error_count": proxy.upstream_transport_error_count,
                "upstream_http_error_count": proxy.upstream_http_error_count,
                "successful_live_response_count": proxy.successful_live_response_count,
                "request_count_by_population": proxy.request_count_by_population},
            "retry_populations": {"retry_message_attempt_events": len(retry_events),
                "unique_messages_retried": len(set(retry_events)),
                "attempted_message_ids": len(final["attempted_ids"]),
                "http_batch_request_count": proxy.request_count_by_population["batch"],
                "healthy_forwarded_batch_count": len(proxy.observed_ids),
                "http_request_count_including_heartbeat": proxy.request_count,
                "heartbeat_request_count": proxy.heartbeat_request_count,
                "fault_http_response_count": proxy.total_blocked_request_count,
                "fault_batch_attempt_count": proxy.total_blocked_batch_count,
                "fault_heartbeat_request_count": proxy.total_blocked_heartbeat_count,
                "fault_other_request_count": proxy.total_blocked_other_count,
                "fault_message_attempt_count": proxy.total_blocked_message_count,
                "request_count_by_population": proxy.request_count_by_population},
            "http_metrics": {"response_latency_ms": _summary(http_latencies),
                "response_status_counts": http_statuses,
                "batch_request_count": proxy.request_count_by_population["batch"],
                "healthy_forwarded_batch_count": len(proxy.observed_ids),
                "heartbeat_request_count": proxy.heartbeat_request_count},
            "opcua_metrics": {"available": bool(timing["polling_diagnostics_ms"]["opcua_machine_read_ms"]["count"]),
                "machine_read_latency_ms": timing["polling_diagnostics_ms"]["opcua_machine_read_ms"],
                "source_read_count": timing["source_read_message_count"]},
            "sampling_metrics": sampling,
            "scheduling_metrics": {"available": bool(timing["polling_diagnostics_ms"]["poll_start_drift_ms"]["count"]),
                "poll_start_drift_ms": timing["polling_diagnostics_ms"]["poll_start_drift_ms"],
                "poll_elapsed_to_sample_ms": timing["polling_diagnostics_ms"]["poll_elapsed_to_sample_ms"]},
            "gateway_timing_aggregates": {"clock_or_stamp_anomaly_count": timing["clock_or_stamp_anomaly_count"],
                "gateway_source_read_to_ack_ms": timing["stages"]["gateway_source_read_to_ack_ms"],
                "source_sample_to_ack_ms": timing["stages"]["source_sample_to_ack_ms"],
                "coverage_note": timing["coverage_note"]},
            "live_latency_populations_ms": {"healthy_source_read_to_ack": _summary(healthy_origin_latencies),
                "steady_healthy_source_read_to_ack": _summary(steady_healthy_latencies),
                "recovery_period_source_read_to_ack": _summary(recovery_period_latencies),
                "unclassified_healthy_source_read_to_ack": _summary(unclassified_healthy_latencies),
                "interruption_origin_source_read_to_ack": _summary(outage_origin_latencies),
                "healthy_population_definition": "All source reads outside planned fault intervals; includes recovery-period messages.",
                "recovery_population_definition": "Source reads after fault restoration through the observed healthy-recovery-window boundary.",
                "populations_are_disjoint": True},
            "resource_report": _resource_report(observations, generation_ended, final,
                post_drain_first, post_drain_second, post_drain_interval),
            "post_drain_queue_observation": {"first_depth": post_drain_first.get("total"),
                "second_depth": post_drain_second.get("total"),
                "interval_seconds": round(post_drain_interval, 3),
                "growth": (post_drain_second["total"] - post_drain_first["total"]
                    if post_drain_first.get("total") is not None and post_drain_second.get("total") is not None else None)},
            "resource_samples": [{"elapsed_seconds": round(x["elapsed"], 3), "phase": x["phase"],
                "queue_depth": x["queue"].get("total"), "gateway": x["gateway"], "api": x["api"]}
                for x in observations],
            "queue_initial": {k: initial_queue.get(k) for k in
                ("total", "history", "live", "in_flight", "blocked", "failed")},
            "queue_peak": peak,
            "final_queue": {"pending": final.get("total"), "history_pending": final.get("history"),
                "live_pending": final.get("live"), "in_flight": final.get("in_flight"),
                "blocked_pending": final.get("blocked"), "failed": final.get("failed"),
                "outbound_ids": final.get("outbound_ids", set()), "error_ids": final.get("error_ids", set()),
                "generated_ids": final.get("generated_ids", set()),
                "attempted_ids": final.get("attempted_ids", set()),
                "acknowledged_ids": final.get("acknowledged_ids", set()),
                "source_read_ids": final.get("live_source_ids", set()),
                "manifest_ids": final.get("live_source_manifest_ids", set()),
                "sqlite_integrity": _integrity(sqlite_path),
                "wal_bytes": _file_size(sqlite_path.with_name(sqlite_path.name + "-wal")),
                "sqlite_bytes": _file_size(sqlite_path)},
            "source_reads_continue_during_fault": all(
                any(e == "source_read" and fault["started_epoch"] <= stamp <= fault["ended_epoch"]
                    for e, _mid, stamp in final["audit"])
                for fault in interruptions),
            "observations": observations}
    finally:
        if gateway.process is not None and gateway.process.poll() is None:
            # Only graceful shutdown is permitted; never use the harness's abrupt-termination path.
            await gateway.stop(graceful=True)
        await proxy.close()


def evaluate_acceptance(run: dict, *, generated_ids: set[str], source_ids: set[str],
                        manifest_ids: set[str], attempted_ids: set[str], acknowledged_ids: set[str],
                        persisted_ids: set[str], receipt_ids: set[str], unknown_ids: set[str],
                        missing_ids: set[str], duplicate_rows: int, snapshot_ordering_verified: bool,
                        settlement_confirmed: bool, resource_validation: dict) -> list[str]:
    """Shared fail-closed acceptance used by short disposable-PG and protected long profiles."""
    failures = []
    target_raw = run.get("generation_target_seconds")
    measured_raw = run.get("generation_measured_seconds")
    valid_target = (isinstance(target_raw, (int, float)) and not isinstance(target_raw, bool)
                    and math.isfinite(target_raw) and target_raw > 0)
    valid_measured = (isinstance(measured_raw, (int, float)) and not isinstance(measured_raw, bool)
                      and math.isfinite(measured_raw) and measured_raw >= 0)
    if not valid_target or not valid_measured or measured_raw < target_raw * .98:
        failures.append("generation_window_short")
    if not generated_ids or generated_ids != source_ids or source_ids != manifest_ids:
        failures.append("source_manifest_enqueue_reconciliation_failed")
    if attempted_ids != acknowledged_ids or acknowledged_ids != generated_ids:
        failures.append("gateway_attempt_ack_id_reconciliation_failed")
    if (persisted_ids != generated_ids or receipt_ids != generated_ids
            or isinstance(duplicate_rows, bool) or not isinstance(duplicate_rows, int) or duplicate_rows != 0):
        failures.append("database_telemetry_receipt_reconciliation_failed")
    if unknown_ids or missing_ids:
        failures.append("database_missing_or_unknown_ids")
    queue = run.get("final_queue", {})
    strict = ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")
    if any(not isinstance(queue.get(key), int) or isinstance(queue.get(key), bool)
           or queue.get(key) != 0 for key in strict):
        failures.append("strict_final_queue_categories_not_empty_or_unavailable")
    if queue.get("sqlite_integrity") != "ok": failures.append("sqlite_integrity_failed")
    if run.get("gateway_shutdown", {}).get("graceful") is not True:
        failures.append("gateway_shutdown_not_graceful")
    if run.get("gateway_process_terminated_by_harness") is not False:
        failures.append("gateway_process_forced_termination")
    faults = run.get("interruptions")
    recoveries = run.get("recovery_proofs")
    if faults and (run.get("source_reads_continue_during_fault") is not True
            or not isinstance(recoveries, list) or len(recoveries) != len(faults)
            or not all(isinstance(item, dict) and item.get("recovery_observed") is True
                and isinstance(item.get("healthy_window_target_seconds"), (int, float))
                and not isinstance(item.get("healthy_window_target_seconds"), bool)
                and isinstance(item.get("healthy_window_observed_seconds"), (int, float))
                and not isinstance(item.get("healthy_window_observed_seconds"), bool)
                and math.isfinite(item["healthy_window_observed_seconds"])
                and item["healthy_window_observed_seconds"] >= item["healthy_window_target_seconds"]
                for item in recoveries)):
        failures.append("polling_or_live_recovery_not_proven")
    if snapshot_ordering_verified is not True: failures.append("latest_snapshot_ordering_not_verified")
    if settlement_confirmed is not True: failures.append("server_settlement_unconfirmed")
    proxy = run.get("proxy") if isinstance(run.get("proxy"), dict) else {}
    if any(not isinstance(proxy.get(key), int) or isinstance(proxy.get(key), bool) or proxy.get(key) != 0
           for key in ("upstream_transport_error_count", "upstream_http_error_count")):
        failures.append("unexpected_transport_failure_observed")
    if not isinstance(resource_validation, dict) or resource_validation.get("available") is not True:
        failures.append("required_resource_measurement_unavailable")
    performance = (resource_validation.get("performance_criteria")
        if isinstance(resource_validation, dict) else {})
    zero_growth = performance.get("post_drain_growth_zero") if isinstance(performance, dict) else None
    if isinstance(resource_validation, dict) and resource_validation.get("available") is True:
        if not isinstance(zero_growth, dict) or zero_growth.get("passed") is not True:
            failures.append("post_drain_queue_growth_nonzero")
    if (not isinstance(faults, list) or not faults or not all(
            isinstance(item, dict)
            and isinstance(item.get("blocked_requests"), int) and not isinstance(item.get("blocked_requests"), bool)
            and item["blocked_requests"] > 0
            and isinstance(item.get("blocked_batches"), int) and not isinstance(item.get("blocked_batches"), bool)
            and item["blocked_batches"] > 0
            and isinstance(item.get("blocked_messages"), int) and not isinstance(item.get("blocked_messages"), bool)
            and item["blocked_messages"] > 0
            and isinstance(item.get("requested_duration_seconds"), (int, float))
            and not isinstance(item.get("requested_duration_seconds"), bool)
            and isinstance(item.get("measured_duration_seconds"), (int, float))
            and not isinstance(item.get("measured_duration_seconds"), bool)
            and math.isfinite(item["measured_duration_seconds"])
            and item["measured_duration_seconds"] >= item["requested_duration_seconds"]
            and all(isinstance(item.get(key), int) and not isinstance(item.get(key), bool)
                    and item[key] >= 0 for key in ("queue_depth_at_start", "queue_depth_before_recovery"))
            and isinstance(item.get("queue_growth_during_fault"), (int, float))
            and not isinstance(item.get("queue_growth_during_fault"), bool)
            and math.isfinite(item["queue_growth_during_fault"])
            for item in faults)):
        failures.append("fault_measurement_not_observed")
    return failures


def _file_size(path: Path) -> int | None:
    try:
        return path.stat().st_size
    except OSError:
        return None


def _integrity(path: Path) -> str | None:
    try:
        import sqlite3
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3) as db:
            return str(db.execute("PRAGMA integrity_check").fetchone()[0])
    except Exception:
        return None
