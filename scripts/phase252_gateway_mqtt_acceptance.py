#!/usr/bin/env python3
"""Run the protected Phase 2.5.2 MQTT acceptance workload.

All raw message IDs and private evidence stay under RUNNER_TEMP. The report is assembled
from the production Gateway/SQLite, API-owned consumer/pool, and database evidence paths,
then passed through the strict cloud-report allowlist before it is written.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "scripts", ROOT / "tests" / "integration", ROOT / "backend"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from gateway_mqtt_harness import (  # noqa: E402
    MqttGatewayProcess,
    free_port,
    percentiles,
    proc_sample,
    source_manifest_ids,
    sqlite_mqtt_message_evidence,
    sqlite_mqtt_pending_ids,
    sqlite_mqtt_synthetic_stage_trace,
    sqlite_mqtt_queue_state,
    sqlite_mqtt_snapshot,
    start_simulator,
    write_private_json,
)
from mqtt_acceptance import (  # noqa: E402
    PHASE252_QUEUE_KEYS,
    PHASE252_SCENARIOS,
    evaluate_mqtt_acceptance,
)
from cloud_integration_report import (  # noqa: E402
    PHASE252_MQTT_API_STARTUP_CATEGORIES,
    PHASE252_MQTT_API_STARTUP_STAGES,
    PHASE252_MQTT_CLEANUP_FAILURE_CODES,
    PHASE252_MQTT_FAILURE_CODES,
    PHASE252_MQTT_FAILURE_STAGES,
    PHASE252_MQTT_INTERNAL_MODULE_NAMES,
    PHASE252_MQTT_STARTUP_DIAGNOSTIC_STAGES,
    sanitize_gateway_mqtt,
)
from mqtt_security_helpers import probe as security_probe  # noqa: E402

TENANT_ID = "phase22-int-tenant-a"
FACTORY_ID = "phase231-ci-factory-a"
GATEWAY_ID = "phase231-ci-gateway-a"
IDENTITY = (TENANT_ID, FACTORY_ID, GATEWAY_ID)
IDENTITY_KEY = "/".join(IDENTITY)
MACHINES = (
    "phase231-ci-furnace-melt-01",
    "phase231-ci-furnace-hold-01",
    "phase231-ci-furnace-homo-01",
)
MACHINE_TAGS = (
    "temperature_actual", "temperature_target", "burner_active", "gas_total_nm3",
    "energy_total_kwh", "machine_state", "alarm_active", "sensor_quality",
)
SAMPLE_INTERVAL_SECONDS = 2
INITIAL_DRAIN_DELAY_TEST_MS = 4_500
INITIAL_DRAIN_DELAY_TEST_COUNT = 1
INITIAL_READINESS_TIMEOUT_SECONDS = 20.0
INITIAL_READINESS_SAMPLE_INTERVAL_SECONDS = 0.5
INITIAL_PROGRESS_WINDOW_SECONDS = 5.0
INITIAL_REQUIRED_PROGRESS_WINDOWS = 3
INITIAL_MAX_LIVE_PENDING_AGE_SECONDS = 5.0
FORGED_ACK_PROBE_EVIDENCE_TIMEOUT_SECONDS = 15.0
PRECOMMIT_PUBACK_EVIDENCE_TIMEOUT_SECONDS = 3.0
STEADY_SAMPLE_INTERVAL_SECONDS = 5.0
STEADY_PROGRESS_WINDOW_SECONDS = 10.0
HISTORICAL_BACKLOG_DRAIN_TIMEOUT_SECONDS = 180.0
MQTT_COMPARISON_DRAIN_TIMEOUT_SECONDS = 180.0
BROKER_RECOVERY_BACKLOG_DRAIN_TIMEOUT_SECONDS = 240.0
HTTP_COMPARISON_DRAIN_TIMEOUT_SECONDS = 180.0
GATEWAY_METRICS_INTERVAL_SECONDS = 5.0
CONSUMER_HEALTH_SAMPLE_INTERVAL_SECONDS = 0.5
MQTT_APPLICATION_ACK_TIMEOUT_SECONDS = 5.0
MQTT_MAX_INFLIGHT = 32
MQTT_MAX_QUEUED = 64
MQTT_CONSUMER_QUEUE_SIZE = 32
MQTT_CONSUMER_WORKERS = 2
MQTT_CONSUMER_BATCH_SIZE = 32
DEFAULT_DURATION_SECONDS = 120
DEFAULT_BROKER_OUTAGE_SECONDS = 120
PHASE252_BROKER_CONTAINER = "erp-son-phase252-mqtt"
REMOTE_LATENCY_TEST_ENV = "ERPSON_PHASE252_REMOTE_TXN_LATENCY_TEST"
REMOTE_LATENCY_CONTROL_DIR_ENV = "ERPSON_PHASE252_REMOTE_LATENCY_CONTROL_DIR"
REMOTE_LATENCY_CONTROL_FILES = {
    "readiness_start_request": "phase252-remote-latency-readiness-start-requested.json",
    "readiness_start_ack": "phase252-remote-latency-readiness-start-ack.json",
    "readiness_stop_request": "phase252-remote-latency-readiness-stop-requested.json",
    "readiness_stop_ack": "phase252-remote-latency-readiness-stop-ack.json",
    "start_request": "phase252-remote-latency-start-requested.json",
    "start_ack": "phase252-remote-latency-start-ack.json",
    "stop_request": "phase252-remote-latency-stop-requested.json",
    "stop_ack": "phase252-remote-latency-stop-ack.json",
}
REMOTE_LATENCY_MIN_MS = 1800
REMOTE_LATENCY_MAX_MS = 3000
EVIDENCE_BATCH_SIZE = 250
EVIDENCE_MAX_BATCH_SIZE = 1000
REPORT_MAX_BYTES = 2 * 1024 * 1024
REPORT_FORBIDDEN = re.compile(
    r"(?i)(password|passwd|token|secret(?!_free)|credential(?!s?_rejected)|postgres(ql)?://|mqtts?://|"
    r"opc\.tcp://|user(name)?|host|database_url)"
)
CONTROL_FILES = (
    "fault-plan.json", "persist-hold-target.json", "persist-hold.claimed",
    "persist-hold-entered.json", "persist-hold-timeout.json", "release-persist-hold",
    "forged-ack-published.json", "forged-ack-publish-failed.json",
    "application-ack-drop.claimed", "application-ack-dropped.json",
    "persist-delay-target.json", "persist-delay.claimed",
    "persist-delay-entered.json", "persist-delay-applied.json",
)
_GATEWAY_DATABASE_ENV_KEYS = (
    "DATABASE_URL", "DATABASE_URI", "SQLALCHEMY_DATABASE_URI",
    "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL_RAW",
    "ERPSON_FIXTURE_DATABASE_URL", "ERPSON_CLOUD_CLEANUP_DATABASE_URL",
    "ERPSON_PG_TEST_URL", "ERPSON_CI_ROLE_TEST_URL", "ERPSON_PHASE252_TEST_DATABASE_URL",
    "POSTGRES_URL", "POSTGRESQL_URL", "SUPABASE_DB_URL", "SUPABASE_DATABASE_URL",
    "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "PGSERVICE", "PGSERVICEFILE",
)
_GATEWAY_ENV_KEYS_TO_STRIP = _GATEWAY_DATABASE_ENV_KEYS + (
    "GATEWAY_TOKEN", "ERPSON_CLOUD_TEST_GATEWAY_TOKEN", "ERPSON_SUPABASE_CA_B64",
    "ERPSON_MQTT_GATEWAY_USERNAME", "ERPSON_MQTT_GATEWAY_PASSWORD",
    "ERPSON_MQTT_OTHER_USERNAME", "ERPSON_MQTT_OTHER_PASSWORD",
    "ERPSON_MQTT_TEST_CONTAINER", "MQTT_DATA_DIR", "MQTT_TLS_CERT", "MQTT_TLS_KEY",
    "ERPSON_PG_TEST_URL", "ERPSON_CI_ROLE_TEST_URL", "ERPSON_PHASE252_TEST_DATABASE_URL",
    "ERPSON_PHASE252_TEST_ROLE", "ERPSON_PHASE252_TEST_SCHEMA",
    "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", REMOTE_LATENCY_TEST_ENV,
    REMOTE_LATENCY_CONTROL_DIR_ENV,
)
_GATEWAY_DATABASE_CONFIG_KEYS = {
    "database_url", "database_uri", "sqlalchemy_database_uri", "postgres_url",
    "postgresql_url", "supabase_db_url", "connection_string", "dsn",
}


def _safe_cleanup_failure_code(value: str) -> str | None:
    if value in PHASE252_MQTT_CLEANUP_FAILURE_CODES:
        return value
    if re.fullmatch(
            r"disposable_cleanup_(?:failed|health_snapshot_failed)_[A-Za-z][A-Za-z0-9_]{0,63}",
            value):
        return value
    return None


def _safe_exception_message(exc: BaseException) -> str | None:
    """Read only a literal, single-string argument; never format an exception object."""
    try:
        args = exc.args
        if type(args) is tuple and len(args) == 1 and type(args[0]) is str:
            return args[0]
    except BaseException:
        return None
    return None


def _runner_startup_diagnostic(exc: BaseException, *, stage: str,
                               report: dict[str, Any], cleanup_attempted: bool) -> dict[str, Any]:
    """Return fixed, path-free startup evidence; never serialize exception text or locals."""
    frame = None
    try:
        frames = traceback.extract_tb(exc.__traceback__)
    except BaseException:
        frames = []
    for candidate in reversed(frames):
        try:
            candidate_path = Path(candidate.filename).resolve()
            if candidate_path.is_relative_to(ROOT):
                frame = candidate
                break
        except (OSError, RuntimeError, ValueError):
            continue
    function = getattr(frame, "name", None)
    if not isinstance(function, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", function):
        function = "module_import" if frame is not None else None
    source_line = getattr(frame, "lineno", None)
    if type(source_line) is not int or not 0 <= source_line <= 100000:
        source_line = None
    missing_module = getattr(exc, "name", None)
    if not isinstance(missing_module, str) or missing_module not in PHASE252_MQTT_INTERNAL_MODULE_NAMES:
        missing_module = None
    exception_class = type(exc).__name__
    if not isinstance(exception_class, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
        exception_class = "Exception"
    stage = stage if stage in PHASE252_MQTT_STARTUP_DIAGNOSTIC_STAGES else "runner_initialization"
    attempt = report.get("github_run_attempt")
    try:
        attempt = int(attempt)
    except (TypeError, ValueError):
        attempt = None
    return {
        "stage": stage,
        "exception_class": exception_class,
        "missing_internal_module": missing_module,
        "source_function": function,
        "source_line": source_line,
        "workload_started": report.get("workload_started") is True,
        "cleanup_attempted": cleanup_attempted is True,
        "cleanup_succeeded": report.get("cleanup_succeeded")
            if isinstance(report.get("cleanup_succeeded"), bool) else None,
        "tested_commit": report.get("tested_commit"),
        "github_run_id": report.get("github_run_id"),
        "github_run_attempt": attempt,
    }


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _request_remote_latency_boundary(action: str, control_dir: Path, *, timeout_seconds: float = 20.0) -> dict[str, Any]:
    if action not in {"readiness_start", "readiness_stop", "start", "stop"}:
        raise ValueError("mqtt_remote_latency_boundary_action_invalid")
    request_path = control_dir / REMOTE_LATENCY_CONTROL_FILES[f"{action}_request"]
    ack_path = control_dir / REMOTE_LATENCY_CONTROL_FILES[f"{action}_ack"]
    if request_path.exists() or ack_path.exists():
        raise RuntimeError("mqtt_remote_latency_boundary_reused")
    request = {"schema_version": 1, "action": action,
        "requested_monotonic_ns": time.monotonic_ns(), "requested_unix_seconds": time.time()}
    write_private_json(request_path, request)
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if ack_path.is_file():
            try:
                ack = json.loads(ack_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                raise RuntimeError("mqtt_remote_latency_boundary_ack_invalid") from None
            enabled = action.endswith("_start") or action == "start"
            phase = "readiness" if action.startswith("readiness_") else "sustained"
            controller_ns = ack.get("controller_monotonic_ns") if isinstance(ack, dict) else None
            controller_unix = ack.get("controller_unix_seconds") if isinstance(ack, dict) else None
            ack_request_ns = ack.get("request_monotonic_ns") if isinstance(ack, dict) else None
            ack_request_unix = ack.get("request_unix_seconds") if isinstance(ack, dict) else None
            if (not isinstance(ack, dict) or ack.get("schema_version") != 1
                    or ack.get("action") != action or ack.get("phase") != phase
                    or ack.get("enabled") is not enabled
                    or type(controller_ns) is not int or controller_ns <= 0
                    or type(ack_request_ns) is not int or ack_request_ns != request["requested_monotonic_ns"]
                    or not isinstance(controller_unix, (int, float))
                    or isinstance(controller_unix, bool) or not math.isfinite(float(controller_unix))
                    or not isinstance(ack_request_unix, (int, float))
                    or isinstance(ack_request_unix, bool)
                    or not math.isfinite(float(ack_request_unix))
                    or ack_request_unix != request["requested_unix_seconds"]):
                raise RuntimeError("mqtt_remote_latency_boundary_ack_invalid")
            monotonic_delta_ns = controller_ns - request["requested_monotonic_ns"]
            wall_delta = float(controller_unix) - request["requested_unix_seconds"]
            if (monotonic_delta_ns < 0 or monotonic_delta_ns > 5_000_000_000
                    or abs(wall_delta - monotonic_delta_ns / 1_000_000_000) > 1.0):
                raise RuntimeError("mqtt_remote_latency_clock_comparability_failed")
            clock_sample = ack.get("database_clock_sample")
            if (not isinstance(clock_sample, dict)
                    or clock_sample.get("phase") != action
                    or not all(isinstance(clock_sample.get(key), (int, float))
                        and not isinstance(clock_sample.get(key), bool)
                        and math.isfinite(float(clock_sample[key]))
                        for key in ("round_trip_ms", "offset_lower_bound_ms", "offset_upper_bound_ms"))
                    or clock_sample["round_trip_ms"] < 0
                    or clock_sample["offset_lower_bound_ms"] > clock_sample["offset_upper_bound_ms"]
                    or clock_sample["offset_upper_bound_ms"] - clock_sample["offset_lower_bound_ms"]
                        > clock_sample["round_trip_ms"] + 2.0):
                raise RuntimeError("mqtt_remote_latency_database_clock_sample_invalid")
            return {"action": action, "phase": phase, "enabled": enabled,
                "request_monotonic_ns": request["requested_monotonic_ns"],
                "request_unix_seconds": request["requested_unix_seconds"],
                "controller_monotonic_ns": controller_ns,
                "controller_unix_seconds": float(controller_unix),
                "controller_response_delay_ms": round(monotonic_delta_ns / 1_000_000, 3),
                "wall_monotonic_delta_error_ms": round(
                    (wall_delta - monotonic_delta_ns / 1_000_000_000) * 1000, 3),
                "database_clock_sample": clock_sample}
        time.sleep(0.025)
    raise TimeoutError("mqtt_remote_latency_boundary_timeout")


def _remote_latency_api_timing_sample(value: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    timing = value.get("persistence_timing")
    clean_timing = {}
    if isinstance(timing, dict):
        for name in ("batch_wall_ms", "db_transaction_ms", "transaction_execution_ms",
                     "commit_ms", "pool_acquisition_ms", "advisory_lock_wait_ms",
                     "snapshot_lock_wait_ms"):
            metrics = timing.get(name)
            if not isinstance(metrics, dict):
                continue
            clean_timing[name] = {key: metrics.get(key) for key in ("count", "p50", "p95", "max")
                if ((type(metrics.get(key)) is int and metrics[key] >= 0)
                    or (isinstance(metrics.get(key), (int, float))
                        and not isinstance(metrics.get(key), bool)
                        and math.isfinite(float(metrics[key])) and metrics[key] >= 0))}
    activity = value.get("worker_activity")
    activity = activity if isinstance(activity, dict) else {}
    metrics = value.get("metrics")
    metrics = metrics if isinstance(metrics, dict) else {}

    def count(candidate: Any) -> int | None:
        return candidate if type(candidate) is int and 0 <= candidate <= 1_000_000_000 else None

    return {"sampled_unix_seconds": _finite_nonnegative(value.get("sampled_unix_seconds")),
        "sample_age_seconds": _finite_nonnegative(value.get("sample_age_seconds")),
        "persistence_timing_window_batches": count(value.get("persistence_timing_window_batches")),
        "persistence_timing": clean_timing,
        "active_workers": count(activity.get("active_workers")),
        "pool_size": count(value.get("pool_size")),
        "max_overflow": count(value.get("max_overflow")),
        "pool_checked_out": count(value.get("pool_checked_out")),
        "peak_checked_out_connections": count(value.get("peak_checked_out_connections")),
        "peak_overflow": count(value.get("peak_overflow")),
        "persist_batch_count": count(metrics.get("persist_batch_count")),
        "persist_message_count": count(metrics.get("persist_message_count")),
        "persist_failure_count": count(metrics.get("persist_failure_count"))}


def _remote_latency_api_health_sample(value: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {"available": False, "sampled_unix_seconds": None,
            "sample_age_seconds": None, "persistence_timing": None}
    activity = value.get("worker_activity")
    activity = activity if isinstance(activity, dict) else {}
    metrics = value.get("metrics")
    metrics = metrics if isinstance(metrics, dict) else {}
    timing = _remote_latency_api_timing_sample(value) or {}

    def count(candidate: Any) -> int | None:
        return candidate if type(candidate) is int and 0 <= candidate <= 1_000_000_000 else None

    return {"available": True,
        "sampled_unix_seconds": _finite_nonnegative(value.get("sampled_unix_seconds")),
        "sample_age_seconds": _finite_nonnegative(value.get("sample_age_seconds")),
        "enabled": value.get("enabled") if isinstance(value.get("enabled"), bool) else None,
        "connected": value.get("connected") if isinstance(value.get("connected"), bool) else None,
        "network_loop_alive": value.get("network_loop_alive")
            if isinstance(value.get("network_loop_alive"), bool) else None,
        "worker_count": count(value.get("worker_count")),
        "workers_alive": count(value.get("workers_alive")),
        "active_workers": count(activity.get("active_workers")),
        "pool_size": count(value.get("pool_size")),
        "max_overflow": count(value.get("max_overflow")),
        "pool_checked_out": count(value.get("pool_checked_out")),
        "peak_checked_out_connections": count(value.get("peak_checked_out_connections")),
        "peak_overflow": count(value.get("peak_overflow")),
        "persist_batch_count": count(metrics.get("persist_batch_count")),
        "persist_message_count": count(metrics.get("persist_message_count")),
        "persist_failure_count": count(metrics.get("persist_failure_count")),
        "persistence_timing_window_batches": count(timing.get("persistence_timing_window_batches")),
        "persistence_timing": timing.get("persistence_timing")}


def _hash_values(values: dict[str, Any]) -> str:
    raw = json.dumps(values, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if result.utcoffset() is None:
        return None
    return result.astimezone(timezone.utc)


def _is_canonical_uuid(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except (ValueError, AttributeError):
        return False


def _read_manifest(path: Path) -> tuple[set[str], list[dict[str, Any]]]:
    ids, rows = source_manifest_ids(path, strict=True)
    if len(rows) != len(ids):
        raise RuntimeError("source_manifest_duplicate_or_invalid")
    for row in rows:
        if (not _is_canonical_uuid(row.get("message_id"))
                or row.get("machine_id") not in MACHINES
                or _parse_time(row.get("source_timestamp")) is None
                or _parse_time(row.get("source_read_at")) is None
                or not isinstance(row.get("values_sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", row["values_sha256"])):
            raise RuntimeError("source_manifest_evidence_incomplete")
    return ids, rows


def _steady_window_diagnostic(path: Path, history_started: datetime | None,
                              steady_started: datetime | None,
                              observed_until: datetime) -> dict[str, Any]:
    """Return count-only source overlap evidence for a failed healthy workload window."""
    result: dict[str, Any] = {
        "manifest_read_succeeded": False,
        "manifest_row_count": None,
        "timestamped_source_read_count": None,
        "source_reads_since_history_enqueue": None,
        "source_reads_during_steady_window": None,
        "latest_source_read_age_seconds": None,
    }
    try:
        _ids, rows = _read_manifest(path)
    except Exception:
        return result
    read_times = [stamp for row in rows
        if (stamp := _parse_time(row.get("source_read_at"))) is not None]
    result.update({
        "manifest_read_succeeded": True,
        "manifest_row_count": len(rows),
        "timestamped_source_read_count": len(read_times),
        "source_reads_since_history_enqueue": (
            sum(history_started <= stamp <= observed_until for stamp in read_times)
            if history_started is not None else None),
        "source_reads_during_steady_window": (
            sum(steady_started <= stamp <= observed_until for stamp in read_times)
            if steady_started is not None else None),
        "latest_source_read_age_seconds": (
            round(max(0.0, (observed_until - max(read_times)).total_seconds()), 3)
            if read_times else None),
    })
    return result


def _write_history_manifest(path: Path, messages: list[dict[str, Any]]) -> None:
    write_private_json(path, {"profile": "phase252_offline_origin_history",
        "messages": [{"message_id": item["message_id"], "machine_id": item["machine_id"],
                      "timestamp": item["timestamp"], "values_sha256": _hash_values(item["values"])}
                     for item in messages]})


def _read_history_manifest(path: Path, messages: list[dict[str, Any]]) -> tuple[set[str], list[dict[str, Any]]]:
    try:
        if path.stat().st_size > 2 * 1024 * 1024:
            raise RuntimeError("historical_manifest_exceeds_limit")
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError("historical_manifest_unavailable") from exc
    rows = data.get("messages") if isinstance(data, dict) and data.get("profile") == "phase252_offline_origin_history" else None
    if not isinstance(rows, list) or len(rows) != HISTORY_COUNT:
        raise RuntimeError("historical_manifest_count_invalid")
    ids: set[str] = set()
    expected = {item["message_id"]: item for item in messages}
    for row in rows:
        if (not isinstance(row, dict) or not _is_canonical_uuid(row.get("message_id"))
                or row.get("message_id") in ids or row.get("message_id") not in expected
                or row.get("machine_id") not in MACHINES
                or _parse_time(row.get("timestamp")) is None
                or not isinstance(row.get("values_sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", row["values_sha256"])):
            raise RuntimeError("historical_manifest_record_invalid")
        source = expected[row["message_id"]]
        if (row["machine_id"] != source["machine_id"]
                or _parse_time(row["timestamp"]) != _parse_time(source["timestamp"])
                or row["values_sha256"] != _hash_values(source["values"])):
            raise RuntimeError("historical_manifest_witness_mismatch")
        ids.add(row["message_id"])
    if ids != set(expected):
        raise RuntimeError("historical_manifest_id_set_mismatch")
    return ids, rows


def _history_rows() -> list[dict[str, Any]]:
    """Independent synthetic source population with stable IDs and out-of-window timestamps."""
    if HISTORY_COUNT != 3500:
        raise RuntimeError("historical_profile_constant_invalid")
    source_now = datetime.now(timezone.utc)
    oldest = source_now - timedelta(days=1)
    messages: list[dict[str, Any]] = []
    for index in range(HISTORY_COUNT):
        stamp = oldest + timedelta(milliseconds=index)
        machine_id = MACHINES[index % len(MACHINES)]
        messages.append({
            "schema_version": 1,
            "message_id": str(uuid.uuid4()),
            "tenant_id": TENANT_ID,
            "factory_id": FACTORY_ID,
            "gateway_id": GATEWAY_ID,
            "machine_id": machine_id,
            "timestamp": stamp.isoformat(),
            "gateway_received_at": source_now.isoformat(),
            "source": "simulation",
            "quality": "GOOD",
            "values": {"temperature_actual": 40 + (index % 300) / 10,
                       "pressure": 1.0 + (index % 25) / 10,
                       "vibration": 0.1 + (index % 30) / 100},
        })
    if len({item["message_id"] for item in messages}) != HISTORY_COUNT:
        raise RuntimeError("historical_manifest_not_unique")
    return messages


# Kept explicit so local contract tests can detect an accidental workload reduction.
HISTORY_COUNT = 3500


def _reset_fault_control(control_dir: Path, runner_temp: Path) -> None:
    resolved = control_dir.resolve()
    root = runner_temp.resolve()
    if resolved == root or not resolved.is_relative_to(root):
        raise RuntimeError("mqtt_fault_directory_outside_runner_temp")
    control_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    control_dir.chmod(0o700)
    for name in CONTROL_FILES:
        path = control_dir / name
        try:
            if path.is_file() or path.is_symlink():
                path.unlink()
        except OSError as exc:
            raise RuntimeError("mqtt_fault_control_reset_failed") from exc


def _mqtt_environment(runner_temp: Path) -> dict[str, str]:
    required = (
        "MQTT_HOST", "MQTT_PORT", "MQTT_TLS_CA", "MQTT_DATA_DIR", "MQTT_USERNAME",
        "MQTT_PASSWORD", "ERPSON_MQTT_TEST_CONTAINER",
        "ERPSON_MQTT_GATEWAY_USERNAME", "ERPSON_MQTT_GATEWAY_PASSWORD",
        "ERPSON_MQTT_CONSUMER_USERNAME", "ERPSON_MQTT_CONSUMER_PASSWORD",
        "ERPSON_MQTT_OTHER_USERNAME", "ERPSON_MQTT_OTHER_PASSWORD",
        "ERPSON_MQTT_ACK_SECRET", "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED",
        "ERPSON_MQTT_TEST_FAULT_CONTROL_DIR",
    )
    values = {key: os.getenv(key, "") for key in required}
    if any(not value for value in values.values()):
        raise RuntimeError("mqtt_runner_configuration_missing")
    if values["MQTT_HOST"] not in {"localhost", "127.0.0.1"}:
        raise RuntimeError("mqtt_runner_requires_runner_local_broker")
    try:
        port = int(values["MQTT_PORT"])
    except ValueError as exc:
        raise RuntimeError("mqtt_runner_port_invalid") from exc
    if not 1 <= port <= 65535:
        raise RuntimeError("mqtt_runner_port_invalid")
    root = runner_temp.resolve()
    ca_path = Path(values["MQTT_TLS_CA"]).resolve()
    if not ca_path.is_file() or not ca_path.is_relative_to(root):
        raise RuntimeError("mqtt_runner_tls_ca_missing_or_outside_runner_temp")
    if len(values["ERPSON_MQTT_ACK_SECRET"]) < 32:
        raise RuntimeError("mqtt_runner_ack_key_invalid")
    if values["ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED"].lower() != "true":
        raise RuntimeError("mqtt_runner_fault_injection_gate_missing")
    if values["ERPSON_MQTT_TEST_CONTAINER"] != PHASE252_BROKER_CONTAINER:
        raise RuntimeError("mqtt_runner_container_name_invalid")
    if (values["MQTT_USERNAME"] != values["ERPSON_MQTT_GATEWAY_USERNAME"]
            or values["MQTT_PASSWORD"] != values["ERPSON_MQTT_GATEWAY_PASSWORD"]):
        raise RuntimeError("mqtt_runner_gateway_identity_mismatch")
    data_dir = Path(values["MQTT_DATA_DIR"]).resolve()
    if not data_dir.is_relative_to(root):
        raise RuntimeError("mqtt_runner_broker_data_outside_runner_temp")
    control_dir = Path(values["ERPSON_MQTT_TEST_FAULT_CONTROL_DIR"]).resolve()
    if control_dir == root or not control_dir.is_relative_to(root):
        raise RuntimeError("mqtt_runner_fault_directory_outside_runner_temp")
    return values


def _gateway_config(work: Path, sqlite_path: Path, manifest_path: Path, *,
                    transport: str, endpoint: str, base_url: str,
                    mqtt: dict[str, str], gateway_token: str) -> Path:
    if transport not in {"mqtt", "http"}:
        raise ValueError("unsupported_gateway_transport")
    machines = [{"machine_id": machine_id, "name": machine_id,
        "tags": [{"name": tag, "node_id": f"ns=2;s={machine_id}.{tag}"}
                  for tag in MACHINE_TAGS]} for machine_id in MACHINES]
    config: dict[str, Any] = {
        "tenant_id": TENANT_ID,
        "factory_id": FACTORY_ID,
        "gateway_id": GATEWAY_ID,
        "source": "simulation",
        "endpoint": endpoint,
        "transport": transport,
        "poll_interval_seconds": SAMPLE_INTERVAL_SECONDS,
        "timeout_seconds": 5,
        "batch_size": 50,
        "max_concurrency": 3,
        "live_sender_workers": 2,
        "live_flush_interval_seconds": 0.2,
        "flush_interval_seconds": 0.25,
        "heartbeat_interval_seconds": 600,
        "metrics_interval_seconds": GATEWAY_METRICS_INTERVAL_SECONDS,
        "sqlite_path": str(sqlite_path),
        "e2e_audit_enabled": True,
        "synthetic_mqtt_stage_diagnostics": transport == "mqtt",
        "e2e_live_manifest_path": str(manifest_path),
        "machines": machines,
        "shutdown_drain_timeout_seconds": 30,
        "shutdown_collector_timeout_seconds": 12,
        "shutdown_status_path": str(work / f"gateway-{transport}-shutdown.json"),
        "opcua_disconnect_timeout_seconds": 4,
        "database": {"enabled": False},
    }
    if transport == "mqtt":
        config.update({
            "mqtt_host": mqtt["MQTT_HOST"],
            "mqtt_port": int(mqtt["MQTT_PORT"]),
            "mqtt_username": mqtt["ERPSON_MQTT_GATEWAY_USERNAME"],
            "mqtt_password": mqtt["ERPSON_MQTT_GATEWAY_PASSWORD"],
            "mqtt_tls_ca_file": mqtt["MQTT_TLS_CA"],
            "mqtt_max_inflight": MQTT_MAX_INFLIGHT,
            "mqtt_max_queued": MQTT_MAX_QUEUED,
            "mqtt_puback_timeout_seconds": 2,
            "mqtt_application_ack_timeout_seconds": MQTT_APPLICATION_ACK_TIMEOUT_SECONDS,
            "mqtt_lease_seconds": 12,
            "ack_secret": mqtt["ERPSON_MQTT_ACK_SECRET"],
        })
    else:
        config["backend_url"] = base_url
        config["http_timeout_seconds"] = 10
        config["http_connect_timeout_seconds"] = 5
        config["http_read_timeout_seconds"] = 10
        config["http_write_timeout_seconds"] = 10
        config["http_pool_timeout_seconds"] = 5
        config["http_max_connections"] = 5
        config["http_max_keepalive_connections"] = 5
        config["gateway_token_configured"] = bool(gateway_token)
    path = work / f"gateway-{transport}-config.json"
    write_private_json(path, config)
    return path


def _gateway_database_isolation_proven(config_path: Path, env: dict[str, str]) -> bool:
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if (not isinstance(config, dict) or config.get("transport") not in {"mqtt", "http"}
            or any(key.lower() in _GATEWAY_DATABASE_CONFIG_KEYS for key in config)):
        return False
    database = config.get("database")
    # The Phase 2.5.2 generated config explicitly declares the only supported storage
    # boundary: local SQLite. No database connection block or URL is accepted.
    return (isinstance(database, dict) and set(database) == {"enabled"}
        and database.get("enabled") is False
        and all(not str(env.get(key) or "").strip() for key in _GATEWAY_DATABASE_ENV_KEYS))


class _ProcessSampler:
    def __init__(self, pid: int, interval_seconds: float = 1.0):
        self.pid = pid
        self.interval_seconds = interval_seconds
        self.stop_event = threading.Event()
        self.samples: list[dict[str, float]] = []
        self.thread = threading.Thread(target=self._run, name="phase252-process-sampler", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def _run(self) -> None:
        previous = None
        while not self.stop_event.is_set():
            now = time.monotonic()
            sample = proc_sample(self.pid)
            if sample is not None:
                rss = sample.get("rss_bytes")
                cpu_seconds = sample.get("cpu_seconds")
                item: dict[str, float] = {"sampled_monotonic": now}
                if isinstance(rss, (int, float)):
                    item["rss_bytes"] = float(rss)
                if (previous is not None and isinstance(cpu_seconds, (int, float))
                        and isinstance(previous[1], (int, float)) and now > previous[0]):
                    item["cpu_percent"] = max(0.0, (float(cpu_seconds) - previous[1])
                        / (now - previous[0]) * 100.0)
                if item:
                    self.samples.append(item)
                if isinstance(cpu_seconds, (int, float)):
                    previous = (now, float(cpu_seconds))
            self.stop_event.wait(self.interval_seconds)

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(timeout=3)


def _start_sampler(process: subprocess.Popen | None) -> _ProcessSampler | None:
    if process is None or process.poll() is not None:
        return None
    sampler = _ProcessSampler(process.pid)
    sampler.start()
    return sampler


def _stop_sampler(sampler: _ProcessSampler | None) -> None:
    if sampler is not None:
        sampler.stop()


def _sampler_metric(samples: list[dict[str, float]], key: str,
                    start: float | None = None, end: float | None = None) -> dict[str, Any]:
    values = [item[key] for item in samples if key in item
        and (start is None or item.get("sampled_monotonic", -1) >= start)
        and (end is None or item.get("sampled_monotonic", float("inf")) <= end)]
    return percentiles(values)


def _api_environment(mqtt: dict[str, str], control_dir: Path, runner_temp: Path,
                     work: Path, api_port: int, evidence_token: str,
                     app_identity_token: str) -> dict[str, str]:
    env = dict(os.environ)
    env.update({
        "APP_ENV": "cloud_test",
        "RUNNER_TEMP": str(runner_temp),
        "ERPSON_API_HOST": "127.0.0.1",
        "ERPSON_API_PORT": str(api_port),
        "ERPSON_CLOUD_STARTUP_PREFLIGHT": "1",
        "ERPSON_DB_PROCESS_LABEL": "cloud_api",
        "ERPSON_DB_POOL_SIZE": "3",
        "ERPSON_DB_MAX_OVERFLOW": "0",
        "MQTT_INGESTION_ENABLED": "true",
        "MQTT_INGESTION_WORKERS": "2",
        "ERPSON_MQTT_SYNTHETIC_ACK_TRACE_ENABLED": "1",
        "MQTT_HOST": mqtt["MQTT_HOST"],
        "MQTT_PORT": mqtt["MQTT_PORT"],
        "MQTT_USERNAME": mqtt["ERPSON_MQTT_CONSUMER_USERNAME"],
        "MQTT_PASSWORD": mqtt["ERPSON_MQTT_CONSUMER_PASSWORD"],
        "MQTT_TLS_CA": mqtt["MQTT_TLS_CA"],
        "MQTT_TLS_CERT": "",
        "MQTT_TLS_KEY": "",
        "ERPSON_MQTT_ACK_SECRET": mqtt["ERPSON_MQTT_ACK_SECRET"],
        "MQTT_ACK_SECRET": mqtt["ERPSON_MQTT_ACK_SECRET"],
        "AUTHORIZED_GATEWAYS": json.dumps({IDENTITY_KEY: app_identity_token}, separators=(",", ":")),
        "MQTT_ACK_SECRETS": json.dumps({IDENTITY_KEY: mqtt["ERPSON_MQTT_ACK_SECRET"]}, separators=(",", ":")),
        "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED": "true",
        "ERPSON_MQTT_TEST_FAULT_CONTROL_DIR": str(control_dir),
        "ERPSON_MQTT_TEST_EVIDENCE_TOKEN": evidence_token,
        "ERPSON_CLOUD_DIAGNOSTICS_FILE": os.getenv("ERPSON_CLOUD_DIAGNOSTICS_FILE",
            str(work / "api-database-diagnostics.jsonl")),
        "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": os.getenv("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", ""),
        "ERPSON_DB_API_APPLICATION_NAME": os.getenv("ERPSON_DB_API_APPLICATION_NAME", ""),
        "ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME": os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME", ""),
        "ERPSON_DB_API_PROCESS_COUNT": "1",
        "ERPSON_DB_RESERVED_CONNECTIONS": "1",
        "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "0",
        "PYTHONUNBUFFERED": "1",
    })
    for key in (
        "GATEWAY_TOKEN", "ERPSON_CLOUD_TEST_GATEWAY_TOKEN",
        "ERPSON_FIXTURE_DATABASE_URL", "ERPSON_CLOUD_CLEANUP_DATABASE_URL",
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL_RAW",
        "ERPSON_SUPABASE_CA_B64", "ERPSON_PG_TEST_URL", "ERPSON_CI_ROLE_TEST_URL",
        "ERPSON_PHASE252_TEST_DATABASE_URL", "ERPSON_MQTT_GATEWAY_USERNAME",
        "ERPSON_MQTT_GATEWAY_PASSWORD", "ERPSON_MQTT_OTHER_USERNAME",
        "ERPSON_MQTT_OTHER_PASSWORD", "ERPSON_MQTT_TEST_CONTAINER",
        "MQTT_DATA_DIR",
    ):
        env.pop(key, None)
    return env


def _preflight_budget() -> dict[str, Any]:
    raw_path = os.getenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", "").strip()
    if not raw_path:
        raise RuntimeError("cloud_connection_budget_report_missing")
    try:
        result = json.loads(Path(raw_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError("cloud_connection_budget_report_missing") from exc
    # The shared preflight writer stores this allowlisted budget as a flat object; also
    # accept the one-level summary wrapper used by older test evidence fixtures.
    budget = (result.get("connection_budget") if isinstance(result, dict)
        and isinstance(result.get("connection_budget"), dict) else result)
    if not isinstance(budget, dict):
        raise RuntimeError("cloud_connection_budget_report_invalid")
    expected = {
        "runtime_role_connection_limit": 4,
        "configured_pool_size": 3,
        "configured_max_overflow": 0,
        "api_process_count": 1,
        "reserved_connection_budget": 1,
        "other_runtime_pool_budget": 0,
        "planned_connection_budget": 4,
        "within_role_limit": True,
    }
    integer_fields = {key for key, value in expected.items() if type(value) is int}
    if (any(type(budget.get(key)) is not int for key in integer_fields)
            or any(budget.get(key) != value for key, value in expected.items())
            or type(budget.get("within_role_limit")) is not bool):
        raise RuntimeError("cloud_connection_budget_profile_mismatch")
    return budget


def _pool_report(api_state: dict[str, Any], preflight: dict[str, Any],
                 session_measurement: dict[str, int],
                 gateway_direct_database_clients: int) -> dict[str, Any]:
    peak_checked_out = api_state.get("peak_checked_out_connections")
    pool_size = api_state.get("pool_size")
    overflow = api_state.get("max_overflow")
    process_id = api_state.get("api_process_id")
    measured_peak = session_measurement.get("peak_runtime_sessions")
    sample_count = session_measurement.get("runtime_session_sample_count")
    monitor_errors = session_measurement.get("runtime_session_monitor_error_count")
    if (type(peak_checked_out) is not int or peak_checked_out < 0
            or type(pool_size) is not int or type(overflow) is not int
            or type(process_id) is not int or api_state.get("shared_api_mqtt_engine") is not True
            or api_state.get("enabled") is not True or type(api_state.get("worker_count")) is not int
            or api_state.get("worker_count") != 2 or type(api_state.get("workers_alive")) is not int
            or api_state.get("workers_alive") != 2 or api_state.get("network_loop_alive") is not True
            or api_state.get("connected") is not True):
        raise RuntimeError("api_mqtt_consumer_lifecycle_unverified")
    if (pool_size != preflight["configured_pool_size"]
            or overflow != preflight["configured_max_overflow"]):
        raise RuntimeError("api_pool_configuration_changed_after_preflight")
    if (type(measured_peak) is not int or measured_peak < 1 or measured_peak > 3
            or type(sample_count) is not int or sample_count < 2
            or type(monitor_errors) is not int or monitor_errors != 0
            or peak_checked_out > 3):
        raise RuntimeError("postgres_runtime_session_peak_unverified_or_over_budget")
    if type(gateway_direct_database_clients) is not int or gateway_direct_database_clients != 0:
        raise RuntimeError("gateway_direct_database_client_detected")
    return {
        "role_limit": int(preflight["runtime_role_connection_limit"]),
        "api_pool_size": pool_size,
        "max_overflow": overflow,
        "reserved_connections": int(preflight["reserved_connection_budget"]),
        "planned_total_with_reserve": int(preflight["planned_connection_budget"]),
        "peak_runtime_sessions": measured_peak,
        "runtime_session_sample_count": sample_count,
        "runtime_session_monitor_error_count": monitor_errors,
        "peak_checked_out_connections": peak_checked_out,
        "api_process_count": int(preflight["api_process_count"]),
        "shared_api_mqtt_engine": api_state.get("shared_api_mqtt_engine") is True,
        "gateway_direct_database_clients": gateway_direct_database_clients,
    }


class _ApiClient:
    def __init__(self, base_url: str, evidence_token: str, *,
                 evidence_batch_size: int = EVIDENCE_BATCH_SIZE):
        import httpx
        if (type(evidence_batch_size) is not int
                or not 1 <= evidence_batch_size <= EVIDENCE_MAX_BATCH_SIZE):
            raise ValueError("api_evidence_batch_size_outside_fixed_bound")
        self.httpx = httpx
        self.base_url = base_url.rstrip("/")
        self.client = httpx.Client(timeout=10, limits=httpx.Limits(
            max_connections=4, max_keepalive_connections=4))
        self.evidence_batch_size = evidence_batch_size
        self.headers = {"X-ERPSON-MQTT-Test-Token": evidence_token}
        self.process_id: int | None = None
        self._session_lock = threading.Lock()
        self._peak_runtime_role_sessions = 0
        self._runtime_session_sample_count = 0
        self._runtime_session_monitor_errors = 0
        self._health_samples: list[dict[str, Any]] = []
        self._readiness_evidence: dict[str, Any] = {
            "health_http_status": None, "mqtt_health_http_status": None,
            "mqtt_enabled": None, "mqtt_connected": None,
            "worker_count": None, "workers_alive": None,
            "network_loop_alive": None, "shared_api_mqtt_engine": None,
            "runtime_sessions_available": None, "runtime_role_session_count": None,
            "connect_reason_code": None, "subscribe_reason_codes": [],
            "last_exception_class": None,
        }
        self._session_monitor_stop: threading.Event | None = None
        self._session_monitor_thread: threading.Thread | None = None

    def close(self) -> None:
        self.stop_session_monitor()
        self.client.close()

    def _record_runtime_session_sample(self, value: Any) -> None:
        if type(value) is not int or value < 1:
            raise RuntimeError("api_runtime_role_session_measurement_unavailable")
        with self._session_lock:
            self._peak_runtime_role_sessions = max(self._peak_runtime_role_sessions, value)
            self._runtime_session_sample_count += 1

    def session_measurement(self) -> dict[str, int]:
        with self._session_lock:
            return {
                "peak_runtime_sessions": self._peak_runtime_role_sessions,
                "runtime_session_sample_count": self._runtime_session_sample_count,
                "runtime_session_monitor_error_count": self._runtime_session_monitor_errors,
            }

    def readiness_evidence(self) -> dict[str, Any]:
        with self._session_lock:
            return {**self._readiness_evidence,
                "subscribe_reason_codes": list(self._readiness_evidence.get("subscribe_reason_codes", []))}

    def start_session_monitor(self, interval_seconds: float = 0.5) -> None:
        if self._session_monitor_thread is not None:
            raise RuntimeError("api_runtime_session_monitor_already_started")
        stop_event = threading.Event()
        self._session_monitor_stop = stop_event

        def monitor() -> None:
            while not stop_event.is_set():
                try:
                    self.get_health()
                except Exception:
                    with self._session_lock:
                        self._runtime_session_monitor_errors += 1
                stop_event.wait(interval_seconds)

        self._session_monitor_thread = threading.Thread(
            target=monitor, name="phase252-postgres-session-monitor", daemon=True)
        self._session_monitor_thread.start()

    def stop_session_monitor(self) -> None:
        if self._session_monitor_stop is None:
            return
        self._session_monitor_stop.set()
        thread = self._session_monitor_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=15)
            if thread.is_alive():
                with self._session_lock:
                    self._runtime_session_monitor_errors += 1
        self._session_monitor_stop = None
        self._session_monitor_thread = None

    @staticmethod
    def _health_diagnostic_sample(value: dict[str, Any], sampled_monotonic: float) -> dict[str, Any]:
        def safe_count(candidate: Any) -> int | None:
            return candidate if type(candidate) is int and 0 <= candidate <= 1_000_000_000 else None

        metrics = value.get("metrics") if isinstance(value.get("metrics"), dict) else {}
        metric_keys = ("received", "accepted", "duplicates", "rejected", "queue_full",
            "ack_published", "ack_publish_error", "connect_rejected", "subscribe_rejected",
            "worker_count", "worker_active", "worker_batches_started", "worker_batches_completed",
            "persist_batch_count", "persist_message_count", "persist_failure_count")
        activity = value.get("worker_activity") if isinstance(value.get("worker_activity"), dict) else {}
        activity_result = {key: safe_count(activity.get(key)) for key in (
            "batches_started", "batches_completed", "active_workers")}
        for key in ("seconds_since_last_batch_started", "seconds_since_last_batch_completed"):
            candidate = activity.get(key)
            activity_result[key] = (round(float(candidate), 3)
                if isinstance(candidate, (int, float)) and not isinstance(candidate, bool)
                and math.isfinite(float(candidate)) and candidate >= 0 else None)
        timing = value.get("persistence_timing")
        timing_result: dict[str, Any] = {}
        if isinstance(timing, dict):
            for metric_name in ("batch_wall_ms", "db_transaction_ms", "transaction_execution_ms",
                                "commit_ms", "pool_acquisition_ms", "advisory_lock_wait_ms",
                                "snapshot_lock_wait_ms"):
                item = timing.get(metric_name) if isinstance(timing.get(metric_name), dict) else {}
                timing_result[metric_name] = {
                    "count": safe_count(item.get("count")),
                    **{key: (round(float(item[key]), 3) if isinstance(item.get(key), (int, float))
                        and not isinstance(item.get(key), bool) and math.isfinite(float(item[key]))
                        and item[key] >= 0 else None) for key in ("total", "p50", "p95", "max")},
                }
        sampled_unix = value.get("sampled_unix_seconds")
        sampled_unix = (round(float(sampled_unix), 3)
            if isinstance(sampled_unix, (int, float)) and not isinstance(sampled_unix, bool)
            and math.isfinite(float(sampled_unix)) and sampled_unix >= 0 else None)
        return {
            "sampled_monotonic": sampled_monotonic,
            "sampled_unix_seconds": sampled_unix,
            "enabled": value.get("enabled") if isinstance(value.get("enabled"), bool) else None,
            "connected": value.get("connected") if isinstance(value.get("connected"), bool) else None,
            "network_loop_alive": value.get("network_loop_alive")
                if isinstance(value.get("network_loop_alive"), bool) else None,
            "queue_size": safe_count(value.get("queue_size")),
            "unfinished_tasks": safe_count(value.get("unfinished_tasks")),
            "worker_count": safe_count(value.get("worker_count")),
            "workers_alive": safe_count(value.get("workers_alive")),
            "metrics": {key: safe_count(metrics.get(key)) for key in metric_keys},
            "worker_activity": activity_result,
            "persistence_timing": timing_result if timing_result else None,
            "persistence_timing_window_batches": safe_count(
                value.get("persistence_timing_window_batches")),
        }

    def latest_consumer_diagnostic(self, at_monotonic: float | None = None) -> dict[str, Any] | None:
        with self._session_lock:
            if not self._health_samples:
                return None
            value = dict(self._health_samples[-1])
            count = len(self._health_samples)
        now = time.monotonic() if at_monotonic is None else at_monotonic
        sampled = value.pop("sampled_monotonic", None)
        value["sample_age_seconds"] = (round(max(0.0, now - sampled), 3)
            if isinstance(sampled, (int, float)) else None)
        value["sample_count"] = count
        return value

    def _record_health_diagnostic(self, value: dict[str, Any]) -> None:
        sample = self._health_diagnostic_sample(value, time.monotonic())
        with self._session_lock:
            self._health_samples.append(sample)
            if len(self._health_samples) > 128:
                del self._health_samples[:len(self._health_samples) - 128]

    def get_health(self) -> dict[str, Any]:
        response = self.client.get(self.base_url + "/health/mqtt-ingestion", headers=self.headers)
        with self._session_lock:
            self._readiness_evidence["mqtt_health_http_status"] = response.status_code
        if response.status_code != 200:
            raise RuntimeError("api_mqtt_health_unavailable")
        value = response.json()
        if not isinstance(value, dict):
            raise RuntimeError("api_mqtt_health_invalid")
        summary = {
            "mqtt_enabled": value.get("enabled"),
            "mqtt_connected": value.get("connected"),
            "worker_count": value.get("worker_count"),
            "workers_alive": value.get("workers_alive"),
            "network_loop_alive": value.get("network_loop_alive"),
            "shared_api_mqtt_engine": value.get("shared_api_mqtt_engine"),
        }
        sessions = value.get("current_runtime_role_sessions")
        summary["runtime_sessions_available"] = type(sessions) is int and sessions >= 1
        summary["runtime_role_session_count"] = sessions if type(sessions) is int and sessions >= 0 else None
        connect_code = value.get("connect_reason_code")
        summary["connect_reason_code"] = connect_code if type(connect_code) is int else None
        subscribe_codes = value.get("subscribe_reason_codes")
        summary["subscribe_reason_codes"] = ([code for code in subscribe_codes[:8]
            if type(code) is int and 0 <= code <= 255] if isinstance(subscribe_codes, list) else [])
        with self._session_lock:
            for key, item in summary.items():
                if key in {"mqtt_enabled", "mqtt_connected", "network_loop_alive", "shared_api_mqtt_engine"}:
                    self._readiness_evidence[key] = item if isinstance(item, bool) else None
                elif key in {"worker_count", "workers_alive", "runtime_role_session_count"}:
                    self._readiness_evidence[key] = item if type(item) is int and item >= 0 else None
                elif key == "runtime_sessions_available":
                    self._readiness_evidence[key] = item
                elif key == "connect_reason_code":
                    self._readiness_evidence[key] = item if type(item) is int and 0 <= item <= 255 else None
                elif key == "subscribe_reason_codes":
                    self._readiness_evidence[key] = item
        pid = value.get("api_process_id")
        if type(pid) is not int:
            raise RuntimeError("api_process_identity_unavailable")
        with self._session_lock:
            if self.process_id is None:
                self.process_id = pid
            elif self.process_id != pid:
                raise RuntimeError("api_process_changed_during_run")
        self._record_runtime_session_sample(sessions)
        self._record_health_diagnostic(value)
        return value

    def synthetic_ack_stage_trace(self) -> dict[str, Any]:
        value = self.get_health()
        raw = value.get("synthetic_ack_stage_trace")
        if not isinstance(raw, dict):
            return {"available": False, "enabled": False, "message_limit": 128, "records": []}
        events_allowed = {"consumer_database_commit_returned", "consumer_duplicate_confirmed",
            "consumer_ack_publish_called", "consumer_ack_publish_returned",
            "consumer_ack_publish_exception"}
        records = []
        raw_records = raw.get("records")
        for item in raw_records[:128] if isinstance(raw_records, list) else []:
            if not isinstance(item, dict):
                continue
            fingerprint = item.get("message_id_sha256")
            if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
                continue
            safe_events = []
            raw_events = item.get("events")
            for event in raw_events[:12] if isinstance(raw_events, list) else []:
                if not isinstance(event, dict) or event.get("event") not in events_allowed:
                    continue
                monotonic_ns = event.get("monotonic_ns")
                sampled_unix = event.get("sampled_unix_seconds")
                safe = {"event": event["event"],
                    "monotonic_ns": monotonic_ns if type(monotonic_ns) is int and monotonic_ns >= 0 else None,
                    "sampled_unix_seconds": (_finite_nonnegative(sampled_unix)
                        if _finite_nonnegative(sampled_unix) is not None else None)}
                duration = _finite_nonnegative(event.get("duration_ms"))
                if duration is not None and duration < 3_600_000:
                    safe["duration_ms"] = duration
                return_code = event.get("paho_return_code")
                if type(return_code) is int and -255 <= return_code <= 255:
                    safe["paho_return_code"] = return_code
                exception_class = event.get("exception_class")
                if isinstance(exception_class, str) and re.fullmatch(
                        r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
                    safe["exception_class"] = exception_class
                safe_events.append(safe)
            records.append({"message_id_sha256": fingerprint, "events": safe_events})
        def safe_count(candidate: Any, maximum: int) -> int:
            return candidate if type(candidate) is int and 0 <= candidate <= maximum else 0
        return {"available": True,
            "enabled": raw.get("enabled") if isinstance(raw.get("enabled"), bool) else False,
            "message_limit": safe_count(raw.get("message_limit"), 128),
            "event_limit_per_message": safe_count(raw.get("event_limit_per_message"), 12),
            "captured_message_count": safe_count(raw.get("captured_message_count"), 128),
            "records": records}

    def reset_synthetic_ack_stage_trace(self) -> dict[str, Any]:
        """Start a fresh, authenticated consumer trace window for the sustained latency phase."""
        try:
            response = self.client.post(
                self.base_url + "/health/mqtt-ingestion/synthetic-ack-trace/reset",
                headers=self.headers)
        except Exception:
            raise RuntimeError("api_synthetic_ack_trace_reset_unavailable") from None
        if response.status_code != 200:
            raise RuntimeError("api_synthetic_ack_trace_reset_unavailable")
        try:
            value = response.json()
        except Exception:
            raise RuntimeError("api_synthetic_ack_trace_reset_invalid") from None
        if not isinstance(value, dict):
            raise RuntimeError("api_synthetic_ack_trace_reset_invalid")
        message_limit = value.get("message_limit")
        event_limit = value.get("event_limit_per_message")
        message_count = value.get("cleared_message_count")
        event_count = value.get("cleared_event_count")
        if (value.get("enabled") is not True
                or type(message_limit) is not int or message_limit != 128
                or type(event_limit) is not int or event_limit != 12
                or type(message_count) is not int or not 0 <= message_count <= message_limit
                or type(event_count) is not int or not 0 <= event_count <= message_limit * event_limit):
            raise RuntimeError("api_synthetic_ack_trace_reset_invalid")
        return {"attempted": True, "enabled": True,
            "message_limit": message_limit, "event_limit_per_message": event_limit,
            "cleared_message_count": message_count, "cleared_event_count": event_count}

    def wait_ready(self, timeout: float = 45.0,
                   process: subprocess.Popen | None = None) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        safe_exception_classes = {"ConnectError", "ConnectTimeout", "PoolTimeout", "ReadTimeout",
            "RemoteProtocolError", "RuntimeError", "TimeoutError", "ValueError"}
        while time.monotonic() < deadline:
            if process is not None and process.poll() is not None:
                raise RuntimeError("api_server_exited_before_readiness") from None
            try:
                ready = self.client.get(self.base_url + "/health", timeout=2)
                with self._session_lock:
                    self._readiness_evidence["health_http_status"] = ready.status_code
                    self._readiness_evidence["last_exception_class"] = None
                if ready.status_code == 200:
                    state = self.get_health()
                    if (state.get("enabled") is True and state.get("connected") is True
                            and state.get("worker_count") == 2 and state.get("workers_alive") == 2
                            and state.get("network_loop_alive") is True
                            and state.get("shared_api_mqtt_engine") is True):
                        return state
            except Exception as exc:  # only the exception class is retained; messages may contain private data
                name = type(exc).__name__
                safe_name = name if name in safe_exception_classes else "other"
                with self._session_lock:
                    self._readiness_evidence["last_exception_class"] = safe_name
            time.sleep(0.25)
        raise TimeoutError("api_mqtt_readiness_timeout") from None

    def query_evidence(self, message_ids: set[str], *, since_utc: str | None = None,
                       include_snapshots: bool = False,
                       include_recent_identity_rows: bool = False,
                       timing_origin_monotonic_ns: int | None = None,
                       evidence_batch_size: int | None = None) -> dict[str, Any]:
        if not message_ids:
            raise RuntimeError("api_evidence_requires_message_ids")
        batch_size = self.evidence_batch_size if evidence_batch_size is None else evidence_batch_size
        if type(batch_size) is not int or not 1 <= batch_size <= EVIDENCE_MAX_BATCH_SIZE:
            raise ValueError("api_evidence_batch_size_outside_fixed_bound")
        ids = sorted(message_ids)
        records: dict[str, dict[str, int]] = {}
        snapshots: dict[str, dict[str, Any]] = {}
        recent_telemetry: list[str] | None = None
        recent_receipts: list[str] | None = None
        request_timings: list[dict[str, Any]] = []
        database_query_totals = {"telemetry": 0.0, "receipts": 0.0, "total": 0.0}
        peak = 0
        for start in range(0, len(ids), batch_size):
            chunk = ids[start:start + batch_size]
            last = start + batch_size >= len(ids)
            body: dict[str, Any] = {
                "tenant_id": TENANT_ID,
                "factory_id": FACTORY_ID,
                "gateway_id": GATEWAY_ID,
                "message_ids": chunk,
                "include_snapshots": include_snapshots and last,
                "include_recent_identity_rows": include_recent_identity_rows and last,
            }
            if since_utc is not None and last:
                body["since_utc"] = since_utc
            request_started_ns = time.monotonic_ns()
            request_started_utc = datetime.now(timezone.utc)
            response = self.client.post(self.base_url + "/health/mqtt-ingestion/evidence",
                headers=self.headers, json=body)
            if response.status_code != 200:
                raise RuntimeError("api_mqtt_evidence_query_failed")
            value = response.json()
            request_finished_ns = time.monotonic_ns()
            request_finished_utc = datetime.now(timezone.utc)
            if not isinstance(value, dict):
                raise RuntimeError("api_mqtt_evidence_invalid")
            pid = value.get("api_process_id")
            if type(pid) is not int or (self.process_id is not None and pid != self.process_id):
                raise RuntimeError("api_evidence_process_mismatch")
            if value.get("shared_api_mqtt_engine") is not True:
                raise RuntimeError("api_mqtt_engine_not_shared")
            if (type(value.get("api_pool_size")) is not int or value.get("api_pool_size") != 3
                    or type(value.get("max_overflow")) is not int or value.get("max_overflow") != 0):
                raise RuntimeError("api_evidence_pool_mismatch")
            self._record_runtime_session_sample(value.get("current_runtime_role_sessions"))
            peak_value = value.get("peak_checked_out_connections")
            if type(peak_value) is not int or peak_value < 0:
                raise RuntimeError("api_pool_peak_unavailable")
            peak = max(peak, peak_value)
            raw_db_timing = value.get("database_evidence_query_ms")
            if not isinstance(raw_db_timing, dict):
                raise RuntimeError("api_evidence_query_timing_invalid")
            db_timing: dict[str, float] = {}
            for key in ("telemetry", "receipts", "total"):
                candidate = raw_db_timing.get(key)
                if (isinstance(candidate, bool) or not isinstance(candidate, (int, float))
                        or not math.isfinite(candidate) or candidate < 0):
                    raise RuntimeError("api_evidence_query_timing_invalid")
                db_timing[key] = round(float(candidate), 3)
                database_query_totals[key] += db_timing[key]
            request_timings.append({
                "request_index": len(request_timings) + 1,
                "message_count": len(chunk),
                "started_at_utc": request_started_utc.isoformat(),
                "finished_at_utc": request_finished_utc.isoformat(),
                "start_offset_ms": (round((request_started_ns - timing_origin_monotonic_ns) / 1_000_000, 3)
                    if type(timing_origin_monotonic_ns) is int else None),
                "end_offset_ms": (round((request_finished_ns - timing_origin_monotonic_ns) / 1_000_000, 3)
                    if type(timing_origin_monotonic_ns) is int else None),
                "http_elapsed_ms": round(max(0, request_finished_ns - request_started_ns) / 1_000_000, 3),
                "database_query_ms": db_timing,
            })
            chunk_records = value.get("records")
            expected_hashes = {_sha256(item) for item in chunk}
            if not isinstance(chunk_records, dict) or set(chunk_records) != expected_hashes:
                raise RuntimeError("api_evidence_id_set_incomplete")
            records.update(chunk_records)
            if last:
                if include_snapshots:
                    snapshots = value.get("snapshots", {})
                    if not isinstance(snapshots, dict):
                        raise RuntimeError("api_snapshot_evidence_invalid")
                if include_recent_identity_rows:
                    recent_telemetry = value.get("recent_telemetry_ids_sha256")
                    recent_receipts = value.get("recent_receipt_ids_sha256")
                    if (not isinstance(recent_telemetry, list) or not isinstance(recent_receipts, list)
                            or any(not isinstance(item, str) or not re.fullmatch(r"[0-9a-f]{64}", item)
                                   for item in recent_telemetry + recent_receipts)):
                        raise RuntimeError("api_recent_identity_evidence_invalid")
        expected_hashes = {_sha256(item) for item in ids}
        if set(records) != expected_hashes:
            raise RuntimeError("api_evidence_id_set_mismatch")
        request_total_ms = round(sum(item["http_elapsed_ms"] for item in request_timings), 3)
        return {"records": records, "snapshots": snapshots, "peak_checked_out_connections": peak,
                "recent_telemetry_ids_sha256": recent_telemetry,
                "recent_receipt_ids_sha256": recent_receipts,
                "evidence_query_timing": {
                    "batch_size": batch_size,
                    "request_count": len(request_timings),
                    "request_total_ms": request_total_ms,
                    "database_query_ms": {key: round(value, 3)
                        for key, value in database_query_totals.items()},
                    "requests": request_timings,
                }}


class _AckProbe:
    """Runner-local authorized client used only for duplicate/order/identity probes."""
    def __init__(self, mqtt: dict[str, str]):
        import paho.mqtt.client as mqtt_client
        from mqtt_protocol import topic_for
        self.mqtt_module = mqtt_client
        self.identity = IDENTITY
        self.ack_topic = topic_for(*IDENTITY, "ingestion-ack")
        self.condition = threading.Condition()
        self.connected = threading.Event()
        self.subscribed = threading.Event()
        self.connect_reason: int | None = None
        self.subscribe_codes: list[int] = []
        self.acks: list[dict[str, Any]] = []
        self.pubacks: dict[int, int] = {}
        self.publish_condition = threading.Condition()
        self.client = mqtt_client.Client(mqtt_client.CallbackAPIVersion.VERSION2,
            client_id="phase252-evidence-probe-" + uuid.uuid4().hex[:10], protocol=mqtt_client.MQTTv5)
        self.client.username_pw_set(mqtt["ERPSON_MQTT_GATEWAY_USERNAME"],
                                    mqtt["ERPSON_MQTT_GATEWAY_PASSWORD"])
        self.client.tls_set(ca_certs=mqtt["MQTT_TLS_CA"])
        self.client.tls_insecure_set(False)
        self.client.max_inflight_messages_set(8)
        self.client.max_queued_messages_set(16)
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message
        self.client.on_publish = self._on_publish
        self.client.connect(mqtt["MQTT_HOST"], int(mqtt["MQTT_PORT"]), keepalive=10, clean_start=True)
        self.client.loop_start()
        if not self.connected.wait(8) or self.connect_reason != 0:
            self.close()
            raise RuntimeError("mqtt_evidence_probe_connect_failed")
        result, _mid = self.client.subscribe(self.ack_topic, qos=1)
        if result != mqtt_client.MQTT_ERR_SUCCESS or not self.subscribed.wait(8):
            self.close()
            raise RuntimeError("mqtt_evidence_probe_subscribe_failed")
        if not self.subscribe_codes or any(code >= 0x80 for code in self.subscribe_codes):
            self.close()
            raise RuntimeError("mqtt_evidence_probe_subscribe_denied")

    def _on_connect(self, _client, _userdata, _flags, reason_code, _properties):
        self.connect_reason = int(getattr(reason_code, "value", reason_code))
        self.connected.set()

    def _on_subscribe(self, _client, _userdata, _mid, reason_codes, _properties):
        self.subscribe_codes = [int(getattr(value, "value", value)) for value in (reason_codes or ())]
        self.subscribed.set()

    def _on_message(self, _client, _userdata, message):
        try:
            item = json.loads(message.payload)
        except (TypeError, ValueError):
            return
        if isinstance(item, dict):
            with self.condition:
                self.acks.append(item)
                self.condition.notify_all()

    def _on_publish(self, _client, _userdata, mid, reason_code, _properties):
        value = int(getattr(reason_code, "value", reason_code))
        with self.publish_condition:
            self.pubacks[mid] = value
            self.publish_condition.notify_all()

    def publish(self, topic: str, value: dict[str, Any]) -> bool:
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
        info = self.client.publish(topic, encoded, qos=1, retain=False)
        if info.rc != self.mqtt_module.MQTT_ERR_SUCCESS:
            return False
        try:
            info.wait_for_publish(timeout=8)
        except (RuntimeError, ValueError):
            return False
        deadline = time.monotonic() + 3
        with self.publish_condition:
            while info.mid not in self.pubacks and time.monotonic() < deadline:
                self.publish_condition.wait(timeout=max(0.01, deadline - time.monotonic()))
            reason = self.pubacks.get(info.mid)
        return info.is_published() and reason is not None and reason < 0x80

    def wait_ack(self, message_id: str, batch_id: str, timeout: float = 15.0) -> dict[str, Any] | None:
        from mqtt_protocol import validate_application_ack
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.condition:
                candidate = next((item for item in self.acks
                    if item.get("message_id") == message_id and item.get("batch_id") == batch_id), None)
                if candidate is None:
                    self.condition.wait(timeout=min(0.25, deadline - time.monotonic()))
                    continue
            try:
                return validate_application_ack(candidate,
                    secret=os.environ["ERPSON_MQTT_ACK_SECRET"], identity=IDENTITY,
                    message_id=message_id, batch_id=batch_id)
            except (ValueError, TypeError, KeyError):
                return None
        return None

    def has_any_ack(self, message_id: str) -> bool:
        with self.condition:
            return any(item.get("message_id") == message_id for item in self.acks)

    def close(self) -> None:
        try:
            self.client.disconnect()
        except Exception:
            pass
        try:
            self.client.loop_stop()
        except Exception:
            pass


def _api_evidence_record(evidence: dict[str, Any], message_id: str) -> dict[str, int]:
    value = evidence["records"].get(_sha256(message_id))
    if (not isinstance(value, dict) or type(value.get("telemetry_rows")) is not int
            or type(value.get("receipt_rows")) is not int):
        raise RuntimeError("api_message_evidence_invalid")
    return value


def _api_records_to_sets(ids: set[str], evidence: dict[str, Any]) -> tuple[set[str], set[str], int, int]:
    telemetry: set[str] = set()
    receipts: set[str] = set()
    duplicate_telemetry = 0
    duplicate_receipts = 0
    for message_id in ids:
        row = _api_evidence_record(evidence, message_id)
        if row["telemetry_rows"]:
            telemetry.add(message_id)
        if row["receipt_rows"]:
            receipts.add(message_id)
        duplicate_telemetry += max(0, row["telemetry_rows"] - 1)
        duplicate_receipts += max(0, row["receipt_rows"] - 1)
    return telemetry, receipts, duplicate_telemetry, duplicate_receipts


def _set_reconciliation(source_ids: set[str], generated_ids: set[str], attempted_ids: set[str],
                        application_ack_ids: set[str], telemetry_ids: set[str], receipt_ids: set[str],
                        duplicate_telemetry: int, duplicate_receipts: int,
                        unresolved_ids: set[str]) -> dict[str, bool]:
    return {
        "source_equals_durable_enqueue": source_ids == generated_ids,
        "durable_enqueue_equals_attempted": generated_ids == attempted_ids,
        "attempted_equals_application_ack": attempted_ids == application_ack_ids,
        "application_ack_equals_persisted_telemetry": application_ack_ids == telemetry_ids,
        "persisted_telemetry_equals_receipts": telemetry_ids == receipt_ids,
        "no_missing_ids": not (source_ids - telemetry_ids),
        "no_unexpected_ids": not (telemetry_ids - source_ids),
        "no_unexpected_receipt_ids": not (receipt_ids - source_ids),
        "no_duplicate_telemetry_ids": duplicate_telemetry == 0,
        "no_duplicate_receipt_ids": duplicate_receipts == 0,
        "no_unresolved_ids": not (source_ids - unresolved_ids),
    }


def _ordered_mqtt_events(evidence: dict[str, Any]) -> list[str]:
    events = evidence.get("events")
    return [row.get("event") for row in events if isinstance(row, dict)] if isinstance(events, list) else []


def _count_event(events: list[str], name: str) -> int:
    return sum(1 for item in events if item == name)


def _ordered_events(events: list[str], names: tuple[str, ...]) -> bool:
    positions = []
    for name in names:
        try:
            positions.append(events.index(name))
        except ValueError:
            return False
    return positions == sorted(positions)


def _gateway_metric_snapshots(log_path: Path, offset: int = 0) -> list[dict[str, Any]]:
    try:
        size = log_path.stat().st_size
        start = min(max(0, int(offset)), size)
        if size - start > 2 * 1024 * 1024:
            start = size - 2 * 1024 * 1024
        with log_path.open("rb") as stream:
            stream.seek(start)
            lines = stream.read(2 * 1024 * 1024).decode("utf-8", errors="replace").splitlines()
    except OSError:
        return []
    result = []
    for line in lines:
        marker = "gateway_metrics "
        index = line.find(marker)
        if index < 0:
            continue
        try:
            item = json.loads(line[index + len(marker):])
        except ValueError:
            continue
        if isinstance(item, dict):
            result.append(item)
    return result


def _gateway_ready(log_path: Path, offset: int = 0) -> bool:
    samples = _gateway_metric_snapshots(log_path, offset)
    if not samples:
        return False
    delivery = samples[-1].get("mqtt_delivery")
    return isinstance(delivery, dict) and delivery.get("transport_ready") is True


def _gateway_lifecycle_healthy(log_path: Path, offset: int = 0, *, process=None) -> bool:
    """Require a live Gateway process plus fresh application-ACK progress evidence."""
    poll = getattr(process, "poll", None)
    if not callable(poll) or poll() is not None:
        return False
    progress = _gateway_sender_progress_snapshot(log_path, offset)
    if not isinstance(progress, dict):
        return False
    metrics = progress.get("mqtt_transport_metrics")
    application_acks = metrics.get("application_ack") if isinstance(metrics, dict) else None
    sender_age = _finite_nonnegative(progress.get("sample_age_seconds"))
    return (progress.get("healthy") is True
        and type(application_acks) is int and application_acks > 0
        and progress.get("network_loop_alive") is True
        and progress.get("transport_ready") is True
        and progress.get("sender_task_alive") is True
        and sender_age is not None
        and sender_age <= 2 * GATEWAY_METRICS_INTERVAL_SECONDS + SAMPLE_INTERVAL_SECONDS
        and process.poll() is None)


def _gateway_sender_health_summary(log_path: Path, offset: int = 0) -> dict[str, Any]:
    """Expose bounded sender health; application-ACK count is the delivery-progress measure."""
    progress = _gateway_sender_progress_snapshot(log_path, offset)
    if not isinstance(progress, dict):
        return {"metric_sample_count": 0, "healthy": None,
            "send_calls": None, "successful_send_calls": None,
            "application_ack_progress": None, "acknowledged_messages": None,
            "network_loop_alive": None, "sender_task_alive": None,
            "sampled_unix_seconds": None, "sample_age_seconds": None,
            "last_exception_class": None}
    transport = progress.get("mqtt_transport_metrics")
    transport = transport if isinstance(transport, dict) else {}
    return {
        "metric_sample_count": progress.get("metric_sample_count"),
        "healthy": progress.get("healthy"),
        "send_calls": progress.get("send_calls"),
        "successful_send_calls": progress.get("successful_send_calls"),
        "application_ack_progress": transport.get("application_ack"),
        "acknowledged_messages": progress.get("acknowledged_messages"),
        "network_loop_alive": progress.get("network_loop_alive"),
        "sender_task_alive": progress.get("sender_task_alive"),
        "sampled_unix_seconds": progress.get("sampled_unix_seconds"),
        "sample_age_seconds": progress.get("sample_age_seconds"),
        "last_exception_class": progress.get("last_exception_class"),
    }


def _gateway_sender_progress_snapshot(log_path: Path, offset: int = 0) -> dict[str, Any] | None:
    """Return the latest logged sender counters without exporting arbitrary metric payloads."""
    samples = _gateway_metric_snapshots(log_path, offset)
    for item in reversed(samples):
        scheduler = item.get("mqtt_scheduler")
        delivery = item.get("mqtt_delivery")
        if not isinstance(scheduler, dict) or not isinstance(delivery, dict):
            continue
        lifecycle = scheduler.get("sender_lifecycle")
        lifecycle = lifecycle if isinstance(lifecycle, dict) else {}
        tasks = scheduler.get("sender_tasks")
        task = next((value for value in tasks if isinstance(value, dict)
            and value.get("name") == "mqtt-sender"), None) if isinstance(tasks, list) else None
        def count(source: dict[str, Any], key: str) -> int | None:
            value = source.get(key)
            return value if type(value) is int and 0 <= value <= 1_000_000_000 else None
        def flag(source: dict[str, Any], key: str) -> bool | None:
            value = source.get(key)
            return value if isinstance(value, bool) else None
        def paho_code(source: dict[str, Any], key: str) -> int | None:
            value = source.get(key)
            return value if type(value) is int and -255 <= value <= 255 else None
        def number(source: dict[str, Any], key: str) -> float | None:
            value = source.get(key)
            return round(float(value), 3) if isinstance(value, (int, float)) and not isinstance(value, bool) \
                and math.isfinite(float(value)) and value >= 0 else None
        def latency(source: dict[str, Any], key: str) -> dict[str, Any] | None:
            value = source.get(key)
            if not isinstance(value, dict):
                return None
            return {"count": count(value, "count"), "p50": number(value, "p50"),
                "p95": number(value, "p95"), "max": number(value, "max")}
        exception_class = lifecycle.get("last_exception_class") or item.get("mqtt_sender_fatal_exception_class")
        if not isinstance(exception_class, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
            exception_class = None
        delivery_metrics = {
            key: count(delivery, key) for key in (
                "published", "broker_puback", "application_ack", "application_ack_duplicate",
                "application_ack_timeout", "application_ack_callback_received",
                "application_ack_callback_valid", "application_ack_callback_unmatched",
                "application_ack_callback_batch_mismatch", "application_ack_callback_invalid",
                "application_ack_callback_late", "application_ack_callback_duplicate",
                "publish_error", "inflight_max_observed", "send_calls", "busy_skips",
                "disconnected_skips", "empty_claims", "claimed_batches", "claimed_messages",
                "active_messages", "max_inflight_configured", "ack_subscription_error")}
        delivery_metrics["ack_subscription_request_rc"] = paho_code(
            delivery, "ack_subscription_request_rc")
        delivery_metrics.update({key: flag(delivery, key) for key in (
            "transport_ready", "network_loop_alive", "send_lock_busy", "ack_subscription_ready")})
        reason_codes = delivery.get("ack_subscription_reason_codes")
        delivery_metrics["ack_subscription_reason_codes"] = ([code for code in reason_codes[:8]
            if type(code) is int and 0 <= code <= 255] if isinstance(reason_codes, list) else [])
        delivery_metrics["transport_latency_ms"] = latency(delivery, "transport_latency_ms")
        delivery_metrics["application_ack_latency_ms"] = latency(delivery, "application_ack_latency_ms")
        sampled_unix = number(item, "sampled_unix_seconds")
        sampled_now = time.time()
        sample_age = (round(max(0.0, sampled_now - sampled_unix), 3)
            if sampled_unix is not None and sampled_unix <= sampled_now + 0.01 else None)
        return {
            "metric_sample_count": len(samples),
            "sampled_unix_seconds": sampled_unix,
            "sample_age_seconds": sample_age,
            "healthy": flag(lifecycle, "healthy"),
            "send_calls": count(scheduler, "send_calls"),
            "loop_iterations": count(scheduler, "loop_iterations"),
            "zero_ack_returns": count(scheduler, "zero_ack_returns"),
            "acknowledged_messages": count(scheduler, "acknowledged_messages"),
            "in_send_call": flag(scheduler, "in_send_call"),
            "last_send_duration_ms": number(scheduler, "last_send_duration_ms"),
            "successful_send_calls": count(lifecycle, "successful_send_calls"),
            "last_ack_count": count(lifecycle, "last_ack_count"),
            "consecutive_recoverable_failures": count(lifecycle, "consecutive_recoverable_failures"),
            "seconds_since_last_success": number(lifecycle, "seconds_since_last_success"),
            "network_loop_alive": flag(delivery, "network_loop_alive"),
            "transport_ready": flag(delivery, "transport_ready"),
            "sender_task_alive": (task.get("done") is False and task.get("cancelled") is False)
                if isinstance(task, dict) and isinstance(task.get("done"), bool)
                    and isinstance(task.get("cancelled"), bool) else None,
            "last_exception_class": exception_class,
            "mqtt_transport_metrics": delivery_metrics,
        }
    return None


def _collect_synthetic_ack_stage_trace(sqlite_path: Path,
        api_client: _ApiClient | None) -> dict[str, Any]:
    """Join bounded consumer publish and Gateway validation/SQLite stages by ID hash only."""
    captured_unix_seconds = round(time.time(), 3)
    gateway_raw = sqlite_mqtt_synthetic_stage_trace(sqlite_path, max_messages=128)
    consumer_raw = (api_client.synthetic_ack_stage_trace() if api_client is not None else
        {"available": False, "enabled": False, "message_limit": 128, "records": []})
    gateway_event_names = {
        "mqtt_ack_slot_registered", "mqtt_publish_started", "mqtt_publish_called",
        "mqtt_publish_returned", "mqtt_publish_exception", "mqtt_broker_puback",
        "mqtt_application_ack_wait_started", "mqtt_application_ack_received",
        "mqtt_application_ack_timeout", "mqtt_database_commit_confirmed",
        "sqlite_ack_commit_started", "sqlite_ack_commit_complete", "valid_ack_received",
        "acknowledged", "duplicate_ack", "retry",
    }
    context_keys = {
        "paho_publish_return_code", "paho_publish_duration_ms",
        "application_ack_validation_ms", "application_ack_condition_notify_ms",
        "application_ack_commit_delay_ms", "sqlite_ack_transaction_ms", "sqlite_lock_wait_ms",
        "application_ack_wait_ms", "retry_attempt_count", "retry_delay_ms", "lease_released",
        "ack_validation_ok", "ack_correlation_ok", "publish_exception_class",
    }
    def safe_context(value: Any) -> dict[str, Any]:
        if not isinstance(value, dict):
            return {}
        result = {}
        for key, item in value.items():
            if key not in context_keys:
                continue
            if key in {"ack_validation_ok", "ack_correlation_ok", "lease_released"}:
                if isinstance(item, bool):
                    result[key] = item
            elif key == "publish_exception_class":
                if isinstance(item, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", item):
                    result[key] = item
            elif key == "paho_publish_return_code":
                if type(item) is int and -255 <= item <= 255:
                    result[key] = item
            elif key == "retry_attempt_count":
                if type(item) is int and 0 <= item <= 1_000_000_000:
                    result[key] = item
            else:
                number = _finite_nonnegative(item)
                if number is not None and number < 3_600_000:
                    result[key] = number
        return result

    joined: dict[str, dict[str, Any]] = {}
    gateway_count = 0
    gateway_records = gateway_raw.get("records") if isinstance(gateway_raw, dict) else None
    for item in gateway_records[:128] if isinstance(gateway_records, list) else []:
        if not isinstance(item, dict):
            continue
        message_id = item.get("message_id")
        if not isinstance(message_id, str):
            continue
        try:
            if str(uuid.UUID(message_id)) != message_id:
                continue
        except (ValueError, TypeError, AttributeError):
            continue
        fingerprint = _sha256(message_id)
        record = joined.setdefault(fingerprint, {"message_id_sha256": fingerprint,
            "gateway_events": [], "consumer_events": []})
        gateway_count += 1
        raw_events = item.get("events")
        for event in raw_events[:32] if isinstance(raw_events, list) else []:
            if not isinstance(event, dict) or event.get("event") not in gateway_event_names:
                continue
            safe = {"event": event["event"],
                "monotonic_ns": (event.get("monotonic_ns") if type(event.get("monotonic_ns")) is int
                    and 0 <= event["monotonic_ns"] <= 9_223_372_036_854_775_807 else None),
                "recorded_at_unix_seconds": _finite_nonnegative(
                    event.get("recorded_at_unix_seconds"))}
            duration = _finite_nonnegative(event.get("duration_ms"))
            if duration is not None and duration < 3_600_000:
                safe["duration_ms"] = duration
            context = safe_context(event.get("context"))
            if context:
                safe["context"] = context
            record["gateway_events"].append(safe)
    consumer_count = 0
    consumer_records = consumer_raw.get("records") if isinstance(consumer_raw, dict) else None
    for item in consumer_records[:128] if isinstance(consumer_records, list) else []:
        if not isinstance(item, dict):
            continue
        fingerprint = item.get("message_id_sha256")
        if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            continue
        record = joined.setdefault(fingerprint, {"message_id_sha256": fingerprint,
            "gateway_events": [], "consumer_events": []})
        consumer_count += 1
        raw_events = item.get("events")
        for event in raw_events[:12] if isinstance(raw_events, list) else []:
            if not isinstance(event, dict):
                continue
            safe_events = {"consumer_database_commit_returned", "consumer_duplicate_confirmed",
                "consumer_ack_publish_called", "consumer_ack_publish_returned",
                "consumer_ack_publish_exception"}
            if event.get("event") not in safe_events:
                continue
            safe = {"event": event["event"],
                "monotonic_ns": (event.get("monotonic_ns") if type(event.get("monotonic_ns")) is int
                    and 0 <= event["monotonic_ns"] <= 9_223_372_036_854_775_807 else None),
                "sampled_unix_seconds": _finite_nonnegative(event.get("sampled_unix_seconds"))}
            duration = _finite_nonnegative(event.get("duration_ms"))
            if duration is not None and duration < 3_600_000:
                safe["duration_ms"] = duration
            return_code = event.get("paho_return_code")
            if type(return_code) is int and -255 <= return_code <= 255:
                safe["paho_return_code"] = return_code
            exception_class = event.get("exception_class")
            if isinstance(exception_class, str) and re.fullmatch(
                    r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
                safe["exception_class"] = exception_class
            record["consumer_events"].append(safe)
    records = sorted(joined.values(), key=lambda item: item["message_id_sha256"])[:256]
    matched = sum(bool(item["gateway_events"] and item["consumer_events"]) for item in records)
    return {"available": (gateway_raw.get("available") is True
            or consumer_raw.get("available") is True),
        "enabled": consumer_raw.get("enabled") is True,
        "capture_source": "Gateway SQLite audit plus protected API-process MQTT ingestion health",
        "consumer_publish_semantics": "Paho publish() return code only; not broker PUBACK or Gateway validation",
        "captured_unix_seconds": captured_unix_seconds,
        "message_limit_per_source": 128, "record_limit": 256,
        "gateway_trace_message_count": gateway_count,
        "consumer_trace_message_count": consumer_count,
        "matched_consumer_gateway_message_count": matched,
        "records": records}


def _gateway_paho_failure_summary(log_path: Path, offset: int = 0) -> dict[str, Any]:
    """Extract only bounded Paho codes/symbols and exception class names from Gateway logs."""
    import re
    from collections import Counter

    if not log_path.is_file():
        return {"failure_event_count": 0, "paho_return_codes": [],
            "exception_classes": [], "recoverable_event_count": 0}
    size = log_path.stat().st_size
    start = min(max(0, int(offset)), size)
    if size - start > 8 * 1024 * 1024:
        start = size - 8 * 1024 * 1024
    try:
        with log_path.open("rb") as stream:
            stream.seek(start)
            lines = stream.read(8 * 1024 * 1024).decode("utf-8", errors="replace").splitlines()
    except OSError:
        return {"failure_event_count": 0, "paho_return_codes": [],
            "exception_classes": [], "recoverable_event_count": 0}
    safe_paho_symbols = {"ACL_DENIED", "AGAIN", "AUTH", "CONN_LOST", "CONN_REFUSED",
        "ERRNO", "INVAL", "KEEPALIVE", "NOMEM", "NOT_FOUND", "NOT_SUPPORTED",
        "NO_CONN", "PAYLOAD_SIZE", "PROTOCOL", "QUEUE_SIZE", "SUCCESS", "TLS", "UNKNOWN"}
    codes: Counter[tuple[int, str | None]] = Counter()
    exception_classes: set[str] = set()
    recoverable = 0
    failures = 0
    for line in lines:
        marker = "gateway_mqtt_failure "
        index = line.find(marker)
        if index < 0:
            continue
        try:
            item = json.loads(line[index + len(marker):])
        except (ValueError, TypeError):
            continue
        if not isinstance(item, dict):
            continue
        failures += 1
        code = item.get("paho_return_code")
        symbol = item.get("paho_return_symbol")
        if type(code) is int and 0 <= code <= 255:
            safe_symbol = symbol if isinstance(symbol, str) and symbol in safe_paho_symbols else None
            codes[(code, safe_symbol)] += 1
        for key in ("exception_class", "source_exception_class", "primary_exception_class",
                    "recovery_exception_class"):
            value = item.get(key)
            if isinstance(value, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", value):
                exception_classes.add(value)
        if item.get("recoverable") is True:
            recoverable += 1
    return {"failure_event_count": failures,
        "paho_return_codes": [{"code": code, "symbol": symbol, "count": count}
            for (code, symbol), count in sorted(codes.items(),
                key=lambda item: (item[0][0], item[0][1] or ""))[:32]],
        "exception_classes": sorted(exception_classes)[:32],
        "recoverable_event_count": recoverable}


def _safe_queue_snapshot(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    count_keys = set(PHASE252_QUEUE_KEYS) | {"eligible_pending", "eligible_live", "eligible_history",
        "lease_owned", "active_leases", "expired_leases", "source_read_count", "application_ack_count",
        "live_source_count", "live_application_ack_count", "live_publish_attempt_count",
        "live_broker_puback_count", "live_inflight_count"}
    clean: dict[str, Any] = {key: (value.get(key) if type(value.get(key)) is int
        and 0 <= value[key] <= 1_000_000_000 else None) for key in count_keys}
    age = value.get("oldest_pending_age_seconds")
    clean["oldest_pending_age_seconds"] = (round(float(age), 3)
        if isinstance(age, (int, float)) and not isinstance(age, bool)
        and math.isfinite(float(age)) and age >= 0 else None)
    live_age = value.get("oldest_live_pending_age_seconds")
    clean["oldest_live_pending_age_seconds"] = (round(float(live_age), 3)
        if isinstance(live_age, (int, float)) and not isinstance(live_age, bool)
        and math.isfinite(float(live_age)) and live_age >= 0 else None)
    retry_categories = value.get("retry_categories")
    blocked_categories = value.get("blocked_categories")
    safe_categories = {"application_ack_timeout", "connectionerror", "connectionreseterror",
        "mqttpublishfailure", "mqttrecoveryfailure", "operationalerror", "oserror",
        "sqliteerror", "timeout", "timeouterror", "other"} | {
        f"mqtt_publish_{symbol.lower()}" for symbol in ("ACL_DENIED", "AGAIN", "AUTH", "CONN_LOST",
            "CONN_REFUSED", "ERRNO", "INVAL", "KEEPALIVE", "NOMEM", "NOT_FOUND",
            "NOT_SUPPORTED", "NO_CONN", "PAYLOAD_SIZE", "PROTOCOL", "QUEUE_SIZE", "SUCCESS", "TLS", "UNKNOWN")}
    for key, raw in (("retry_categories", retry_categories), ("blocked_categories", blocked_categories)):
        clean[key] = ({name: count for name, count in list(raw.items())[:16]
            if isinstance(name, str) and name in safe_categories
            and type(count) is int and 0 <= count <= 1_000_000_000}
            if isinstance(raw, dict) else None)
    return clean


def _safe_transport_snapshot(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    count_keys = ("published", "broker_puback", "application_ack", "application_ack_duplicate",
        "application_ack_timeout", "application_ack_callback_received",
        "application_ack_callback_valid", "application_ack_callback_unmatched",
        "application_ack_callback_batch_mismatch", "application_ack_callback_invalid",
        "application_ack_callback_late", "application_ack_callback_duplicate", "publish_error",
        "inflight_max_observed", "send_calls", "busy_skips", "disconnected_skips",
        "empty_claims", "claimed_batches", "claimed_messages", "active_messages",
        "max_inflight_configured", "ack_subscription_error")
    result: dict[str, Any] = {key: (value.get(key) if type(value.get(key)) is int
        and 0 <= value[key] <= 1_000_000_000 else None) for key in count_keys}
    subscribe_rc = value.get("ack_subscription_request_rc")
    result["ack_subscription_request_rc"] = (subscribe_rc
        if type(subscribe_rc) is int and -255 <= subscribe_rc <= 255 else None)
    for key in ("transport_ready", "network_loop_alive", "send_lock_busy", "ack_subscription_ready"):
        result[key] = value.get(key) if isinstance(value.get(key), bool) else None
    reason_codes = value.get("ack_subscription_reason_codes")
    result["ack_subscription_reason_codes"] = ([code for code in reason_codes[:8]
        if type(code) is int and 0 <= code <= 255] if isinstance(reason_codes, list) else [])
    for key in ("transport_latency_ms", "application_ack_latency_ms"):
        metric = value.get(key) if isinstance(value.get(key), dict) else {}
        result[key] = {name: (metric.get(name) if type(metric.get(name)) is int
            and 0 <= metric[name] <= 1_000_000_000 else None) if name == "count"
            else _finite_nonnegative(metric.get(name))
            for name in ("count", "p50", "p95", "max")}
    return result


def _finite_nonnegative(value: Any) -> float | None:
    return round(float(value), 3) if isinstance(value, (int, float)) and not isinstance(value, bool) \
        and math.isfinite(float(value)) and value >= 0 else None


def _read_gateway_shutdown_progress(path: Path) -> dict[str, Any] | None:
    try:
        if not path.is_file() or path.stat().st_size > 256 * 1024:
            return None
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(raw, dict):
        return None
    lifecycle = raw.get("mqtt_sender_lifecycle")
    lifecycle = lifecycle if isinstance(lifecycle, dict) else {}
    sender_after_source_stop = raw.get("sender_after_source_stop")
    sender_after_source_stop = sender_after_source_stop if isinstance(sender_after_source_stop, dict) else {}
    stopped_lifecycle = sender_after_source_stop.get("mqtt_sender_lifecycle")
    stopped_lifecycle = stopped_lifecycle if isinstance(stopped_lifecycle, dict) else {}
    def safe_lifecycle(value: dict[str, Any]) -> dict[str, Any]:
        result = {key: value.get(key) if isinstance(value.get(key), bool) else None
            for key in ("healthy",)}
        for key in ("successful_send_calls", "last_ack_count", "consecutive_recoverable_failures"):
            item = value.get(key)
            result[key] = item if type(item) is int and 0 <= item <= 1_000_000_000 else None
        result["seconds_since_last_success"] = _finite_nonnegative(value.get("seconds_since_last_success"))
        for key in ("last_exception_class", "fatal_exception_class"):
            item = value.get(key)
            result[key] = item if isinstance(item, str) and re.fullmatch(
                r"[A-Za-z][A-Za-z0-9_]{0,63}", item) else None
        return result
    shutdown_reason = raw.get("shutdown_reason")
    safe_reasons = {"normal_exit", "mqtt_sender_fatal", "signal_sigint", "signal_sigterm"}
    if isinstance(shutdown_reason, str) and re.fullmatch(r"signal_[a-z]{2,16}", shutdown_reason):
        safe_reasons.add(shutdown_reason)
    return {
        "shutdown_reason": shutdown_reason if isinstance(shutdown_reason, str)
            and shutdown_reason in safe_reasons else None,
        "queue_after_source_stop": _safe_queue_snapshot(raw.get("queue_after_source_stop")),
        "queue_after_drain": _safe_queue_snapshot(raw.get("queue_after_drain")),
        "sender_after_source_stop": {
            "mqtt_transport_metrics": _safe_transport_snapshot(
                sender_after_source_stop.get("mqtt_transport_metrics")),
            "mqtt_sender_lifecycle": safe_lifecycle(stopped_lifecycle),
            "mqtt_sender_healthy": (sender_after_source_stop.get("mqtt_sender_healthy")
                if isinstance(sender_after_source_stop.get("mqtt_sender_healthy"), bool) else None),
            "mqtt_sender_fatal_exception_class": (sender_after_source_stop.get("mqtt_sender_fatal_exception_class")
                if isinstance(sender_after_source_stop.get("mqtt_sender_fatal_exception_class"), str)
                    and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}",
                        sender_after_source_stop["mqtt_sender_fatal_exception_class"]) else None),
        },
        "queue_end": raw.get("queue_end") if type(raw.get("queue_end")) is int
            and 0 <= raw["queue_end"] <= 1_000_000_000 else None,
        "in_flight_end": raw.get("in_flight_end") if type(raw.get("in_flight_end")) is int
            and 0 <= raw["in_flight_end"] <= 1_000_000_000 else None,
        "error_queue_end": raw.get("error_queue_end") if type(raw.get("error_queue_end")) is int
            and 0 <= raw["error_queue_end"] <= 1_000_000_000 else None,
        "blocked_end": raw.get("blocked_end") if type(raw.get("blocked_end")) is int
            and 0 <= raw["blocked_end"] <= 1_000_000_000 else None,
        "mqtt_transport_metrics": _safe_transport_snapshot(raw.get("mqtt_transport_metrics")),
        "mqtt_sender_lifecycle": safe_lifecycle(lifecycle),
        "mqtt_sender_healthy": raw.get("mqtt_sender_healthy")
            if isinstance(raw.get("mqtt_sender_healthy"), bool) else None,
        "mqtt_sender_fatal_exception_class": (raw.get("mqtt_sender_fatal_exception_class")
            if isinstance(raw.get("mqtt_sender_fatal_exception_class"), str)
                and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", raw["mqtt_sender_fatal_exception_class"]) else None),
        "drain_timed_out": raw.get("drain_timed_out")
            if isinstance(raw.get("drain_timed_out"), bool) else None,
    }


def _wait_for(predicate, timeout: float, interval: float = 0.25) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def _capture_remote_latency_readiness_recovery(readiness_result: dict[str, Any], *,
        capture_readiness_window, recovered_from_remote_latency,
        recovery_timeout_seconds: float = 45.0,
        poll_interval_seconds: float = 0.25) -> dict[str, Any]:
    """After turning off the latency trigger, retain the bounded recovery wait and fresh gate."""
    if readiness_result.get("readiness_passed") is True:
        return {"attempted": False, "wait_succeeded": None, "wait_seconds": 0.0,
            "capture_start_monotonic_ns": None, "capture_stop_monotonic_ns": None,
            "result": None}
    recovery_started = time.monotonic()
    wait_succeeded = _wait_for(recovered_from_remote_latency,
        recovery_timeout_seconds, poll_interval_seconds)
    wait_seconds = round(max(0.0, time.monotonic() - recovery_started), 3)
    capture_start_ns = time.monotonic_ns()
    recovery_result = capture_readiness_window()
    capture_stop_ns = time.monotonic_ns()
    return {"attempted": True,
        "wait_succeeded": wait_succeeded is True,
        "wait_seconds": wait_seconds,
        "capture_start_monotonic_ns": capture_start_ns,
        "capture_stop_monotonic_ns": capture_stop_ns,
        "result": recovery_result}


def _remote_latency_readiness_recovery_failed(recovery: dict[str, Any]) -> bool:
    """A bounded retry cannot substitute for a failed recovery wait or readiness gate."""
    if recovery.get("attempted") is not True:
        return False
    result = recovery.get("result")
    return (recovery.get("wait_succeeded") is not True
        or not isinstance(result, dict) or result.get("readiness_passed") is not True)


def _remote_latency_queue_recovered(queue: dict[str, Any] | None) -> bool:
    """Require a sub-guard live age; accept a missing age only for a fully empty queue."""
    if not isinstance(queue, dict):
        return False
    live_pending = queue.get("live_pending")
    if type(live_pending) is not int or live_pending < 0:
        return False
    oldest_age = queue.get("oldest_live_pending_age_seconds")
    if oldest_age is None:
        return _queue_is_empty(queue)
    return (isinstance(oldest_age, (int, float)) and not isinstance(oldest_age, bool)
        and math.isfinite(float(oldest_age)) and 0 <= float(oldest_age)
        < INITIAL_MAX_LIVE_PENDING_AGE_SECONDS)


def _queue_is_empty(state: dict[str, Any] | None) -> bool:
    return (isinstance(state, dict)
        and all(type(state.get(key)) is int and state[key] == 0 for key in PHASE252_QUEUE_KEYS))


def _queue_drain_classification(samples: list[dict[str, Any]], drained: bool) -> dict[str, Any]:
    valid = [item for item in samples if isinstance(item.get("queue"), dict)]
    queues = [item["queue"] for item in valid]
    pending = [queue.get("pending") for queue in queues if type(queue.get("pending")) is int]

    def rate(first: dict[str, Any], last: dict[str, Any], key: str) -> float | None:
        first_queue, last_queue = first.get("queue"), last.get("queue")
        elapsed = float(last.get("elapsed_seconds") or 0) - float(first.get("elapsed_seconds") or 0)
        first_count = first_queue.get(key) if isinstance(first_queue, dict) else None
        last_count = last_queue.get(key) if isinstance(last_queue, dict) else None
        if (elapsed <= 0 or type(first_count) is not int or type(last_count) is not int
                or last_count < first_count):
            return None
        return round((last_count - first_count) / elapsed, 3)

    def sender_metrics(sample: dict[str, Any]) -> dict[str, Any]:
        sender = sample.get("sender")
        metrics = sender.get("mqtt_transport_metrics") if isinstance(sender, dict) else None
        return metrics if isinstance(metrics, dict) else {}

    def delta(first: dict[str, Any], last: dict[str, Any], key: str) -> int | None:
        before, after = sender_metrics(first).get(key), sender_metrics(last).get(key)
        return after - before if type(before) is int and type(after) is int and after >= before else None

    source_rate = rate(valid[0], valid[-1], "source_read_count") if len(valid) >= 2 else None
    ack_rate = rate(valid[0], valid[-1], "application_ack_count") if len(valid) >= 2 else None
    pending_delta = (pending[-1] - pending[0]) if len(pending) >= 2 else None
    peak_pending = max(pending) if pending else None
    publisher_progress = delta(valid[0], valid[-1], "published") if len(valid) >= 2 else None
    broker_progress = delta(valid[0], valid[-1], "broker_puback") if len(valid) >= 2 else None
    app_ack_progress = delta(valid[0], valid[-1], "application_ack") if len(valid) >= 2 else None
    small_queue_limit = (max(len(MACHINES), math.ceil(source_rate * SAMPLE_INTERVAL_SECONDS))
        if source_rate is not None else None)

    observed: set[str] = set()
    growing_backlog_windows = 0
    for first, last in zip(valid, valid[1:]):
        first_queue, last_queue = first["queue"], last["queue"]
        first_pending, last_pending = first_queue.get("pending"), last_queue.get("pending")
        sender = last.get("sender")
        source_window_rate = rate(first, last, "source_read_count")
        ack_window_rate = rate(first, last, "application_ack_count")
        sender_dead = isinstance(sender, dict) and (
            sender.get("healthy") is False or sender.get("network_loop_alive") is False
            or sender.get("sender_task_alive") is False)
        if type(last_pending) is int and last_pending > 0 and sender_dead:
            observed.add("sender_no_progress")
        if (type(first_pending) is int and type(last_pending) is int
                and last_pending > first_pending and source_window_rate is not None
                and ack_window_rate is not None and source_window_rate > ack_window_rate):
            growing_backlog_windows += 1
        broker_delta = delta(first, last, "broker_puback")
        app_delta = delta(first, last, "application_ack")
        if (type(last_pending) is int and last_pending > 0 and broker_delta is not None
                and broker_delta > 0 and app_delta == 0):
            observed.add("application_ack_delay_or_loss")
        if (type(last_pending) is int and last_pending > 0 and peak_pending is not None
                and small_queue_limit is not None and peak_pending <= small_queue_limit
                and source_window_rate is not None and ack_window_rate is not None
                and ack_window_rate > 0 and ack_window_rate >= source_window_rate
                and app_delta is not None and app_delta > 0
                and isinstance(sender, dict) and sender.get("healthy") is True
                and sender.get("network_loop_alive") is True):
            observed.add("bounded_live_traffic")
    if growing_backlog_windows >= 2:
        observed.add("growing_backlog")
    if any(_queue_is_empty(queue) for queue in queues) or drained:
        observed.add("queue_drained")

    last_sender = valid[-1].get("sender") if valid else None
    if drained:
        classification = "queue_drained"
    elif "sender_no_progress" in observed:
        classification = "sender_no_progress"
    elif "application_ack_delay_or_loss" in observed:
        classification = "application_ack_delay_or_loss"
    elif "growing_backlog" in observed:
        classification = "growing_backlog"
    elif "bounded_live_traffic" in observed:
        classification = "bounded_live_traffic"
    else:
        classification = "insufficient_evidence"
    ordered_classes = ("queue_drained", "bounded_live_traffic", "growing_backlog",
        "sender_no_progress", "application_ack_delay_or_loss")
    return {"classification": classification,
        "observed_classifications": [name for name in ordered_classes if name in observed],
        "pending_delta": pending_delta, "peak_pending": peak_pending,
        "small_queue_limit": small_queue_limit,
        "growing_backlog_windows": growing_backlog_windows,
        "source_rate_per_second": source_rate,
        "application_ack_rate_per_second": ack_rate,
        "published_delta": publisher_progress, "broker_puback_delta": broker_progress,
        "application_ack_delta": app_ack_progress,
        "sender_healthy": last_sender.get("healthy")
            if isinstance(last_sender, dict) and isinstance(last_sender.get("healthy"), bool) else None}



def _initial_readiness_bounds() -> dict[str, Any]:
    """Derive queue and freshness bounds from the acceptance workload/configuration.

    Three source reads arrive as one two-second furnace poll batch. Four source batches
    cover the configured five-second application-ACK timeout plus one full poll boundary;
    that yields a 12-message live-pending allowance, capped by configured Gateway and
    consumer capacities. The five-second oldest-live-age limit is an independent
    operational acceptance guard, retained as configured; it is neither inferred from
    latency percentiles nor a claim that every message is globally guaranteed to ACK
    within five seconds. Three five-second progress windows provide 15 seconds of evidence,
    leaving five seconds inside the unchanged
    20-second readiness deadline. These values are configuration-derived, never fitted to
    a run's observed queue peak.
    """
    source_batch = len(MACHINES)
    poll_interval = SAMPLE_INTERVAL_SECONDS
    ack_timeout = MQTT_APPLICATION_ACK_TIMEOUT_SECONDS
    polls_in_timeout_plus_boundary = math.ceil((ack_timeout + poll_interval) / poll_interval)
    timeout_source_bound = polls_in_timeout_plus_boundary * source_batch
    oldest_age_bound = INITIAL_MAX_LIVE_PENDING_AGE_SECONDS
    gateway_capacity = MQTT_MAX_INFLIGHT + MQTT_MAX_QUEUED
    consumer_capacity = MQTT_CONSUMER_QUEUE_SIZE + MQTT_CONSUMER_WORKERS * MQTT_CONSUMER_BATCH_SIZE
    capacity_bound = min(gateway_capacity, consumer_capacity)
    min_poll_batches_per_window = math.floor(INITIAL_PROGRESS_WINDOW_SECONDS / poll_interval)
    min_source_messages_per_window = min_poll_batches_per_window * source_batch
    return {
        "source_messages_per_poll_batch": source_batch,
        "source_poll_interval_seconds": poll_interval,
        "nominal_source_rate_per_second": round(source_batch / poll_interval, 3),
        "application_ack_timeout_seconds": ack_timeout,
        "poll_batches_in_ack_timeout_plus_boundary": polls_in_timeout_plus_boundary,
        "ack_timeout_plus_boundary_source_bound": timeout_source_bound,
        "gateway_max_inflight": MQTT_MAX_INFLIGHT,
        "gateway_max_queued": MQTT_MAX_QUEUED,
        "gateway_outstanding_capacity": gateway_capacity,
        "consumer_queue_capacity": MQTT_CONSUMER_QUEUE_SIZE,
        "consumer_workers": MQTT_CONSUMER_WORKERS,
        "consumer_batch_size": MQTT_CONSUMER_BATCH_SIZE,
        "consumer_processing_capacity": consumer_capacity,
        "capacity_bound": capacity_bound,
        "max_live_pending": min(timeout_source_bound, capacity_bound),
        "max_oldest_live_pending_age_seconds": oldest_age_bound,
        "boundary_batch_allowance": source_batch,
        "minimum_poll_batches_per_progress_window": min_poll_batches_per_window,
        "minimum_source_messages_per_progress_window": min_source_messages_per_window,
        "minimum_source_rate_per_progress_window": round(
            min_source_messages_per_window / INITIAL_PROGRESS_WINDOW_SECONDS, 3),
        "progress_window_seconds": INITIAL_PROGRESS_WINDOW_SECONDS,
        "required_successive_progress_windows": INITIAL_REQUIRED_PROGRESS_WINDOWS,
        "readiness_sample_interval_seconds": INITIAL_READINESS_SAMPLE_INTERVAL_SECONDS,
        "gateway_metrics_interval_seconds": GATEWAY_METRICS_INTERVAL_SECONDS,
        "gateway_metric_stale_after_seconds": (2 * GATEWAY_METRICS_INTERVAL_SECONDS + poll_interval),
        "consumer_health_interval_seconds": CONSUMER_HEALTH_SAMPLE_INTERVAL_SECONDS,
        "consumer_metric_stale_after_seconds": (5 * CONSUMER_HEALTH_SAMPLE_INTERVAL_SECONDS),
    }


def _strict_counter(source: Any, key: str) -> int | None:
    if not isinstance(source, dict):
        return None
    value = source.get(key)
    return value if type(value) is int and 0 <= value <= 1_000_000_000 else None


def _initial_readiness_window_samples(
    samples: list[dict[str, Any]], window_seconds: float
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Select contiguous, cumulative-counter endpoints without mixing async component snapshots."""
    if len(samples) < 2:
        return []
    ordered = sorted((item for item in samples if isinstance(item, dict)
        and _finite_nonnegative(item.get("elapsed_seconds")) is not None),
        key=lambda item: float(item["elapsed_seconds"]))
    if not ordered:
        return []
    windows: list[tuple[dict[str, Any], dict[str, Any]]] = []
    left = ordered[0]
    target = float(left["elapsed_seconds"]) + window_seconds
    for right in ordered[1:]:
        elapsed = float(right["elapsed_seconds"])
        if elapsed + 1e-9 < target:
            continue
        windows.append((left, right))
        left = right
        target = elapsed + window_seconds
    return windows


def _evaluate_initial_delivery_readiness(samples: list[dict[str, Any]], *,
        initial_witnesses_verified: bool, timeout_seconds: float = INITIAL_READINESS_TIMEOUT_SECONDS,
        bounds: dict[str, Any] | None = None) -> dict[str, Any]:
    """Evaluate nonempty-but-progressing live delivery separately from a final empty drain."""
    limits = bounds or _initial_readiness_bounds()
    reasons: list[str] = []
    valid_samples = [item for item in samples if isinstance(item, dict)]
    queue_samples = [item.get("queue") for item in valid_samples if isinstance(item.get("queue"), dict)]
    sender_samples = [item.get("sender") for item in valid_samples if isinstance(item.get("sender"), dict)]
    consumer_samples = [item.get("consumer") for item in valid_samples if isinstance(item.get("consumer"), dict)]
    if initial_witnesses_verified is not True:
        reasons.append("initial_witnesses_unverified")
    if len(valid_samples) != len(samples) or not valid_samples:
        reasons.append("readiness_samples_missing")

    sample_elapsed = [_finite_nonnegative(item.get("elapsed_seconds")) for item in valid_samples]
    sample_timing_complete = len(sample_elapsed) == len(samples) and all(
        elapsed is not None for elapsed in sample_elapsed)
    if sample_timing_complete:
        elapsed_values = [elapsed for elapsed in sample_elapsed if elapsed is not None]
        sample_gaps = [right - left for left, right in zip(elapsed_values, elapsed_values[1:])]
        sample_interval = _finite_nonnegative(limits.get("readiness_sample_interval_seconds"))
        sample_interval = sample_interval if sample_interval is not None else 0.5
        sample_gap_limit = max(1.1, sample_interval * 2.2)
        sample_span = elapsed_values[-1] - elapsed_values[0] if len(elapsed_values) > 1 else 0.0
        required_span = (float(limits["progress_window_seconds"])
            * int(limits["required_successive_progress_windows"]))
        if (not elapsed_values or elapsed_values[0] > sample_interval
                or any(gap <= 0 or gap > sample_gap_limit for gap in sample_gaps)
                or sample_span < required_span
                or sample_span > max(0.0, float(timeout_seconds)) + 0.001):
            reasons.append("readiness_sampling_gap_or_timing_invalid")
    else:
        reasons.append("readiness_sampling_gap_or_timing_invalid")

    peak_pending: int | None = None
    peak_live_pending: int | None = None
    peak_oldest_live_age: float | None = None
    queue_checks_complete = bool(valid_samples)
    sender_checks_complete = bool(valid_samples)
    consumer_checks_complete = bool(valid_samples)
    for item in valid_samples:
        queue = item.get("queue")
        sender = item.get("sender")
        consumer = item.get("consumer")
        gateway_process_alive = item.get("gateway_process_alive")
        if gateway_process_alive is not True:
            if not isinstance(gateway_process_alive, bool):
                sender_checks_complete = False
            reasons.append("gateway_sender_unhealthy_or_stale")
        if not isinstance(queue, dict):
            queue_checks_complete = False
            continue
        required_counts = ("pending", "live_pending", "history_pending", "failed", "error_queue",
            "blocked_pending", "expired_leases", "retry_deferred", "live_source_count",
            "live_application_ack_count", "live_publish_attempt_count", "live_broker_puback_count",
            "live_inflight_count")
        if any(_strict_counter(queue, key) is None for key in required_counts):
            queue_checks_complete = False
            continue
        pending = _strict_counter(queue, "pending")
        live_pending = _strict_counter(queue, "live_pending")
        peak_pending = pending if peak_pending is None else max(peak_pending, pending)
        peak_live_pending = live_pending if peak_live_pending is None else max(peak_live_pending, live_pending)
        age = _finite_nonnegative(queue.get("oldest_live_pending_age_seconds"))
        if live_pending > 0 and age is None:
            queue_checks_complete = False
        elif age is not None:
            peak_oldest_live_age = age if peak_oldest_live_age is None else max(peak_oldest_live_age, age)
        if (_strict_counter(queue, "history_pending") != 0
                or _strict_counter(queue, "failed") != 0
                or _strict_counter(queue, "error_queue") != 0
                or _strict_counter(queue, "blocked_pending") != 0
                or _strict_counter(queue, "expired_leases") != 0
                or _strict_counter(queue, "retry_deferred") != 0):
            reasons.append("queue_has_failed_or_deferred_records")
        if pending > limits["max_live_pending"] or live_pending > limits["max_live_pending"]:
            reasons.append("live_queue_depth_exceeds_derived_bound")
        if age is not None and age > limits["max_oldest_live_pending_age_seconds"]:
            reasons.append("oldest_live_pending_exceeds_age_bound")
        if (pending != live_pending + _strict_counter(queue, "history_pending")
                + _strict_counter(queue, "blocked_pending")
                or _strict_counter(queue, "failed") != _strict_counter(queue, "error_queue")):
            reasons.append("sqlite_live_flow_balance_unverified")
        audit_inflight = _strict_counter(queue, "live_inflight_count")
        source_count = _strict_counter(queue, "live_source_count")
        application_ack_count = _strict_counter(queue, "live_application_ack_count")
        publish_count = _strict_counter(queue, "live_publish_attempt_count")
        broker_puback_count = _strict_counter(queue, "live_broker_puback_count")
        if (abs(audit_inflight - live_pending) > limits["boundary_batch_allowance"]
                or application_ack_count > source_count
                or audit_inflight != source_count - application_ack_count
                or broker_puback_count > publish_count):
            reasons.append("sqlite_live_flow_balance_unverified")

        if not isinstance(sender, dict):
            sender_checks_complete = False
        else:
            sender_age = _finite_nonnegative(sender.get("sample_age_seconds"))
            if (sender_age is None
                    or sender_age > limits["gateway_metric_stale_after_seconds"]
                    or sender.get("healthy") is not True
                    or sender.get("network_loop_alive") is not True
                    or sender.get("transport_ready") is not True
                    or sender.get("sender_task_alive") is not True
                    or type(sender.get("consecutive_recoverable_failures")) is not int
                    or sender.get("consecutive_recoverable_failures") != 0):
                sender_checks_complete = sender_checks_complete and sender_age is not None
                if sender_age is None or sender_age > limits["gateway_metric_stale_after_seconds"]:
                    sender_checks_complete = False
                reasons.append("gateway_sender_unhealthy_or_stale")

        if not isinstance(consumer, dict):
            consumer_checks_complete = False
        else:
            consumer_age = _finite_nonnegative(consumer.get("sample_age_seconds"))
            metrics = consumer.get("metrics") if isinstance(consumer.get("metrics"), dict) else {}
            activity = consumer.get("worker_activity") if isinstance(consumer.get("worker_activity"), dict) else {}
            required_consumer_counts = ("worker_active", "received", "accepted", "rejected",
                "queue_full", "ack_published", "ack_publish_error", "persist_failure_count")
            required_activity = ("active_workers", "batches_started", "batches_completed")
            if (consumer_age is None or consumer_age > limits["consumer_metric_stale_after_seconds"]
                    or consumer.get("enabled") is not True or consumer.get("connected") is not True
                    or consumer.get("network_loop_alive") is not True
                    or consumer.get("worker_count") != MQTT_CONSUMER_WORKERS
                    or consumer.get("workers_alive") != MQTT_CONSUMER_WORKERS
                    or any(_strict_counter(metrics, key) is None for key in required_consumer_counts)
                    or any(_strict_counter(activity, key) is None for key in required_activity)):
                consumer_checks_complete = False
                reasons.append("consumer_diagnostic_missing_stale_or_unhealthy")
            elif any(_strict_counter(metrics, key) != 0 for key in (
                    "rejected", "queue_full", "ack_publish_error", "persist_failure_count")):
                reasons.append("consumer_reported_delivery_failure")

    queue_cumulative_keys = ("live_source_count", "live_application_ack_count",
        "live_publish_attempt_count", "live_broker_puback_count")
    consumer_metric_cumulative_keys = ("received", "accepted", "ack_published")
    consumer_activity_cumulative_keys = ("batches_started", "batches_completed")
    for before_sample, after_sample in zip(valid_samples, valid_samples[1:]):
        before_queue = before_sample.get("queue") if isinstance(before_sample.get("queue"), dict) else {}
        after_queue = after_sample.get("queue") if isinstance(after_sample.get("queue"), dict) else {}
        if any(_strict_counter(after_queue, key) < _strict_counter(before_queue, key)
                for key in queue_cumulative_keys
                if _strict_counter(before_queue, key) is not None
                    and _strict_counter(after_queue, key) is not None):
            reasons.append("sqlite_live_flow_counters_not_monotonic")
        before_consumer = before_sample.get("consumer") if isinstance(before_sample.get("consumer"), dict) else {}
        after_consumer = after_sample.get("consumer") if isinstance(after_sample.get("consumer"), dict) else {}
        before_metrics = before_consumer.get("metrics") if isinstance(before_consumer.get("metrics"), dict) else {}
        after_metrics = after_consumer.get("metrics") if isinstance(after_consumer.get("metrics"), dict) else {}
        before_activity = before_consumer.get("worker_activity") if isinstance(before_consumer.get("worker_activity"), dict) else {}
        after_activity = after_consumer.get("worker_activity") if isinstance(after_consumer.get("worker_activity"), dict) else {}
        metric_reset = any(_strict_counter(after_metrics, key) < _strict_counter(before_metrics, key)
            for key in consumer_metric_cumulative_keys
            if _strict_counter(before_metrics, key) is not None
                and _strict_counter(after_metrics, key) is not None)
        activity_reset = any(_strict_counter(after_activity, key) < _strict_counter(before_activity, key)
            for key in consumer_activity_cumulative_keys
            if _strict_counter(before_activity, key) is not None
                and _strict_counter(after_activity, key) is not None)
        if metric_reset or activity_reset:
            reasons.append("consumer_progress_counters_not_monotonic")

    if not queue_checks_complete:
        reasons.append("queue_diagnostics_missing")
    if not sender_checks_complete:
        reasons.append("sender_diagnostics_missing_or_stale")
    if not consumer_checks_complete:
        reasons.append("consumer_diagnostics_missing_or_stale")

    progress_windows = []
    progress_window_ok = []
    for left, right in _initial_readiness_window_samples(valid_samples,
            float(limits["progress_window_seconds"])):
        before, after = left.get("queue"), right.get("queue")
        if not isinstance(before, dict) or not isinstance(after, dict):
            progress_window_ok.append(False)
            progress_windows.append({"elapsed_seconds": _finite_nonnegative(right.get("elapsed_seconds")),
                "source_delta": None, "application_ack_delta": None,
                "publish_attempt_delta": None, "broker_puback_delta": None,
                "live_backlog_delta": None, "progress": False})
            continue
        deltas: dict[str, int | None] = {}
        for key in ("live_source_count", "live_application_ack_count", "live_publish_attempt_count",
                    "live_broker_puback_count", "live_inflight_count"):
            start_count = _strict_counter(before, key)
            end_count = _strict_counter(after, key)
            deltas[key] = (end_count - start_count
                if start_count is not None and end_count is not None
                    and (key == "live_inflight_count" or end_count >= start_count) else None)
        source_delta = deltas["live_source_count"]
        ack_delta = deltas["live_application_ack_count"]
        publish_delta = deltas["live_publish_attempt_count"]
        broker_delta = deltas["live_broker_puback_count"]
        backlog_delta = (deltas["live_inflight_count"]
            if type(deltas["live_inflight_count"]) is int else None)
        before_consumer = left.get("consumer") if isinstance(left.get("consumer"), dict) else {}
        after_consumer = right.get("consumer") if isinstance(right.get("consumer"), dict) else {}
        before_metrics = before_consumer.get("metrics") if isinstance(before_consumer.get("metrics"), dict) else {}
        after_metrics = after_consumer.get("metrics") if isinstance(after_consumer.get("metrics"), dict) else {}
        before_activity = before_consumer.get("worker_activity") if isinstance(before_consumer.get("worker_activity"), dict) else {}
        after_activity = after_consumer.get("worker_activity") if isinstance(after_consumer.get("worker_activity"), dict) else {}
        def consumer_delta(before: dict[str, Any], after: dict[str, Any], key: str) -> int | None:
            start_count = _strict_counter(before, key)
            end_count = _strict_counter(after, key)
            return (end_count - start_count if start_count is not None
                and end_count is not None and end_count >= start_count else None)
        consumer_received_delta = consumer_delta(before_metrics, after_metrics, "received")
        consumer_accepted_delta = consumer_delta(before_metrics, after_metrics, "accepted")
        consumer_ack_published_delta = consumer_delta(before_metrics, after_metrics, "ack_published")
        consumer_batches_completed_delta = consumer_delta(before_activity, after_activity, "batches_completed")
        elapsed = float(right.get("elapsed_seconds", 0)) - float(left.get("elapsed_seconds", 0))
        minimum_source = (limits["minimum_source_messages_per_progress_window"]
            if elapsed >= limits["progress_window_seconds"] else None)
        progress = (minimum_source is not None and source_delta is not None and source_delta >= minimum_source
            and ack_delta is not None and ack_delta > 0
            and publish_delta is not None and publish_delta > 0
            and broker_delta is not None and broker_delta > 0
            and consumer_received_delta is not None and consumer_received_delta > 0
            and consumer_accepted_delta is not None and consumer_accepted_delta > 0
            and consumer_ack_published_delta is not None and consumer_ack_published_delta > 0
            and consumer_batches_completed_delta is not None and consumer_batches_completed_delta > 0
            and elapsed >= limits["progress_window_seconds"])
        progress_window_ok.append(progress)
        progress_windows.append({
            "start_elapsed_seconds": _finite_nonnegative(left.get("elapsed_seconds")),
            "end_elapsed_seconds": _finite_nonnegative(right.get("elapsed_seconds")),
            "source_delta": source_delta,
            "minimum_source_delta": minimum_source,
            "application_ack_delta": ack_delta,
            "publish_attempt_delta": publish_delta,
            "broker_puback_delta": broker_delta,
            "consumer_received_delta": consumer_received_delta,
            "consumer_accepted_delta": consumer_accepted_delta,
            "consumer_ack_published_delta": consumer_ack_published_delta,
            "consumer_batches_completed_delta": consumer_batches_completed_delta,
            "live_backlog_delta": backlog_delta,
            "progress": progress,
        })
    required_successive_windows = limits["required_successive_progress_windows"]
    if len(progress_windows) < required_successive_windows:
        reasons.append("successive_progress_windows_unavailable")
    recent_progress_windows = progress_windows[-required_successive_windows:]
    if recent_progress_windows and not all(
            window.get("progress") is True for window in recent_progress_windows):
        for window in recent_progress_windows:
            if window.get("progress") is True:
                continue
            source_delta = window.get("source_delta")
            minimum_source = window.get("minimum_source_delta")
            if source_delta == 0:
                reasons.append("source_progress_stalled")
            elif (type(source_delta) is int and type(minimum_source) is int
                    and source_delta < minimum_source):
                reasons.append("source_cadence_below_minimum")
            elif window.get("publish_attempt_delta") == 0:
                reasons.append("sender_publish_progress_stalled")
            elif window.get("broker_puback_delta") == 0:
                reasons.append("broker_puback_progress_stalled")
            elif window.get("application_ack_delta") == 0:
                reasons.append("application_ack_progress_stalled")
            elif (window.get("consumer_received_delta") == 0
                    or window.get("consumer_accepted_delta") == 0
                    or window.get("consumer_ack_published_delta") == 0
                    or window.get("consumer_batches_completed_delta") == 0):
                reasons.append("consumer_progress_stalled")
            else:
                reasons.append("progress_window_incomplete")
    if progress_window_ok and len(progress_window_ok) >= limits["required_successive_progress_windows"]:
        if not all(progress_window_ok[-limits["required_successive_progress_windows"]:]):
            reasons.append("successive_application_ack_progress_not_proven")

    first_queue = queue_samples[0] if queue_samples else {}
    last_queue = queue_samples[-1] if queue_samples else {}
    source_first = _strict_counter(first_queue, "live_source_count")
    source_last = _strict_counter(last_queue, "live_source_count")
    ack_first = _strict_counter(first_queue, "live_application_ack_count")
    ack_last = _strict_counter(last_queue, "live_application_ack_count")
    pending_first = _strict_counter(first_queue, "live_inflight_count")
    pending_last = _strict_counter(last_queue, "live_inflight_count")
    elapsed = (float(valid_samples[-1].get("elapsed_seconds", 0))
        - float(valid_samples[0].get("elapsed_seconds", 0))) if len(valid_samples) >= 2 else 0.0
    source_delta = source_last - source_first if source_first is not None and source_last is not None and source_last >= source_first else None
    ack_delta = ack_last - ack_first if ack_first is not None and ack_last is not None and ack_last >= ack_first else None
    backlog_delta = pending_last - pending_first if pending_first is not None and pending_last is not None else None
    source_rate = round(source_delta / elapsed, 3) if source_delta is not None and elapsed > 0 else None
    ack_rate = round(ack_delta / elapsed, 3) if ack_delta is not None and elapsed > 0 else None
    if backlog_delta is None or (source_delta is not None and ack_delta is not None
            and backlog_delta != source_delta - ack_delta):
        reasons.append("sqlite_live_flow_balance_unverified")
    if backlog_delta is not None and backlog_delta > limits["boundary_batch_allowance"]:
        reasons.append("growing_live_backlog_exceeds_batch_boundary")

    unique_reasons = list(dict.fromkeys(reasons))
    passed = (not unique_reasons and initial_witnesses_verified is True
        and len(progress_window_ok) >= limits["required_successive_progress_windows"]
        and all(progress_window_ok[-limits["required_successive_progress_windows"]:]))
    if passed:
        classification = "bounded_live_progress"
    elif "queue_diagnostics_missing" in unique_reasons or "consumer_diagnostics_missing_or_stale" in unique_reasons or "sender_diagnostics_missing_or_stale" in unique_reasons:
        classification = "diagnostics_unavailable_or_stale"
    elif any("sender" in reason or "broker_puback" in reason for reason in unique_reasons):
        classification = "sender_stalled"
    elif any("application_ack" in reason for reason in unique_reasons):
        classification = "application_ack_stalled"
    elif any("growing" in reason or "bound" in reason or "latency_objective" in reason for reason in unique_reasons):
        classification = "live_backlog_out_of_bounds"
    elif "queue_has_failed_or_deferred_records" in unique_reasons:
        classification = "queue_has_failed_or_deferred_records"
    else:
        classification = "insufficient_evidence"
    return {
        "readiness_passed": passed,
        "timed_out": not passed and elapsed >= max(0.0, timeout_seconds),
        "classification": classification,
        "reason_codes": unique_reasons,
        "initial_witnesses_verified": initial_witnesses_verified is True,
        "timeout_seconds": round(max(0.0, timeout_seconds), 3),
        "waited_seconds": round(max(0.0, elapsed), 3),
        "sample_count": len(valid_samples),
        "progress_window_count": len(progress_windows),
        "successive_progress_windows_required": limits["required_successive_progress_windows"],
        "progress_windows": progress_windows,
        "source_delta": source_delta,
        "application_ack_delta": ack_delta,
        "net_backlog_growth": backlog_delta,
        "source_rate_per_second": source_rate,
        "application_ack_rate_per_second": ack_rate,
        "initial_live_inflight": pending_first,
        "final_live_inflight": pending_last,
        "peak_pending": peak_pending,
        "peak_live_pending": peak_live_pending,
        "max_live_pending_bound": limits["max_live_pending"],
        "peak_oldest_live_pending_age_seconds": peak_oldest_live_age,
        "max_oldest_live_pending_age_seconds": limits["max_oldest_live_pending_age_seconds"],
        "bounds": limits,
        "diagnostic_collection_complete": bool(queue_checks_complete and sender_checks_complete
            and consumer_checks_complete and len(valid_samples) == len(samples)),
        "sender_observation_count": len(sender_samples),
        "gateway_process_alive_sample_count": sum(1 for item in valid_samples
            if item.get("gateway_process_alive") is True),
        "sender_healthy_sample_count": sum(1 for item in valid_samples
            if item.get("gateway_process_alive") is True
            and isinstance(item.get("sender"), dict)
            and item["sender"].get("healthy") is True
            and item["sender"].get("network_loop_alive") is True
            and item["sender"].get("sender_task_alive") is True),
        "consumer_healthy_sample_count": sum(1 for item in consumer_samples
            if item.get("enabled") is True and item.get("connected") is True
                and item.get("workers_alive") == MQTT_CONSUMER_WORKERS),
        "queue_at_start": _safe_queue_snapshot(first_queue),
        "queue_at_readiness": _safe_queue_snapshot(last_queue),
    }


def _capture_initial_delivery_readiness(sqlite_path: Path, *, timeout: float,
        initial_source_count: int, initial_application_ack_count: int,
        initial_witnesses_verified: bool,
        gateway_log_path: Path, gateway_log_offset: int, gateway_process,
        api_client: _ApiClient | None, poll_interval: float = INITIAL_READINESS_SAMPLE_INTERVAL_SECONDS) -> dict[str, Any]:
    """Prove bounded, fresh initial delivery progress; do not require an instantaneous zero queue."""
    started = time.monotonic()
    deadline = started + max(0.0, timeout)
    samples: list[dict[str, Any]] = []
    diagnostic_error_classes: list[str] = []
    bounds = _initial_readiness_bounds()

    def safely_collect(callback):
        try:
            return callback()
        except Exception as exc:
            name = type(exc).__name__
            if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", name) and name not in diagnostic_error_classes:
                diagnostic_error_classes.append(name)
            return None

    def take_sample(sample_stage: str) -> dict[str, Any]:
        sample_started = time.monotonic()
        sampled_unix = time.time()
        process_poll = getattr(gateway_process, "poll", None)
        process_alive_before = bool(callable(process_poll) and process_poll() is None)
        queue = safely_collect(lambda: sqlite_mqtt_queue_state(sqlite_path, include_audit_counts=True,
            timeout_seconds=min(0.35, max(0.05, poll_interval))))
        queue_sampled_unix = time.time()
        sender = safely_collect(lambda: _gateway_sender_progress_snapshot(
            gateway_log_path, gateway_log_offset))
        sender_sampled_unix = time.time()
        process_alive_after = bool(callable(process_poll) and process_poll() is None)
        process_alive = process_alive_before and process_alive_after
        if isinstance(sender, dict):
            sender_stamp = _finite_nonnegative(sender.get("sampled_unix_seconds"))
            sender["sample_age_seconds"] = (round(max(0.0, sender_sampled_unix - sender_stamp), 3)
                if sender_stamp is not None and sender_stamp <= sender_sampled_unix + 0.01 else None)
        consumer_raw = (safely_collect(lambda: api_client.latest_consumer_diagnostic())
            if api_client is not None else None)
        consumer = None
        if isinstance(consumer_raw, dict):
            metrics = consumer_raw.get("metrics") if isinstance(consumer_raw.get("metrics"), dict) else {}
            activity = consumer_raw.get("worker_activity") if isinstance(consumer_raw.get("worker_activity"), dict) else {}
            consumer = {
                "sampled_unix_seconds": consumer_raw.get("sampled_unix_seconds"),
                "sample_age_seconds": consumer_raw.get("sample_age_seconds"),
                "sample_count": consumer_raw.get("sample_count"),
                "enabled": consumer_raw.get("enabled"),
                "connected": consumer_raw.get("connected"),
                "network_loop_alive": consumer_raw.get("network_loop_alive"),
                "queue_size": consumer_raw.get("queue_size"),
                "unfinished_tasks": consumer_raw.get("unfinished_tasks"),
                "worker_count": consumer_raw.get("worker_count"),
                "workers_alive": consumer_raw.get("workers_alive"),
                "pool_size": consumer_raw.get("pool_size"),
                "max_overflow": consumer_raw.get("max_overflow"),
                "pool_checked_out": consumer_raw.get("pool_checked_out"),
                "peak_checked_out_connections": consumer_raw.get("peak_checked_out_connections"),
                "peak_overflow": consumer_raw.get("peak_overflow"),
                "metrics": {key: metrics.get(key) for key in (
                    "worker_active", "received", "accepted", "rejected", "queue_full",
                    "ack_published", "ack_publish_error", "persist_failure_count")},
                "worker_activity": {key: activity.get(key) for key in (
                    "active_workers", "batches_started", "batches_completed",
                    "seconds_since_last_batch_started", "seconds_since_last_batch_completed")},
                "persistence_timing": consumer_raw.get("persistence_timing"),
                "persistence_timing_window_batches": consumer_raw.get("persistence_timing_window_batches"),
            }
        item: dict[str, Any] = {
            "sample_stage": sample_stage,
            "elapsed_seconds": round(max(0.0, sample_started - started), 3),
            "sampled_unix_seconds": round(sampled_unix, 3),
            "sampled_monotonic_ns": time.monotonic_ns(),
            "sample_completed_unix_seconds": round(time.time(), 3),
            "queue_sampled_unix_seconds": round(queue_sampled_unix, 3),
            "sender_sampled_unix_seconds": round(sender_sampled_unix, 3),
            "observation_duration_ms": None,
            "gateway_process_alive": process_alive,
            "queue": queue,
            "sender": sender,
            "consumer": consumer,
        }
        item["observation_duration_ms"] = round(max(0.0, (time.monotonic() - sample_started) * 1000), 3)
        samples.append(item)
        if len(samples) > 48:
            del samples[:len(samples) - 48]
        return item

    final_evaluation: dict[str, Any] | None = None
    while True:
        item = take_sample("readiness_sample")
        final_evaluation = _evaluate_initial_delivery_readiness(samples,
            initial_witnesses_verified=initial_witnesses_verified,
            timeout_seconds=timeout, bounds=bounds)
        if final_evaluation.get("readiness_passed") is True:
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            final_evaluation["timed_out"] = True
            break
        time.sleep(min(max(0.01, poll_interval), remaining))

    if samples:
        samples[-1]["sample_stage"] = ("readiness_complete"
            if final_evaluation and final_evaluation.get("readiness_passed") is True else "timeout")
    paho_summary = safely_collect(lambda: _gateway_paho_failure_summary(
        gateway_log_path, gateway_log_offset)) if gateway_log_path.is_file() else None
    ack_stage_trace = safely_collect(lambda: _collect_synthetic_ack_stage_trace(
        sqlite_path, api_client)) if api_client is not None else {
            "available": False, "enabled": False, "capture_source": None,
            "captured_unix_seconds": None, "message_limit_per_source": 128, "record_limit": 256,
            "gateway_trace_message_count": 0, "consumer_trace_message_count": 0,
            "matched_consumer_gateway_message_count": 0, "records": []}
    clean_samples = []
    for sample in samples:
        value = dict(sample)
        queue = value.get("queue")
        sender = value.get("sender")
        consumer = value.get("consumer")
        value["queue"] = _safe_queue_snapshot(queue)
        value["sender"] = sender if isinstance(sender, dict) else None
        value["consumer"] = consumer if isinstance(consumer, dict) else None
        clean_samples.append(value)
    final_sample = samples[-1] if samples else None
    readiness = final_evaluation or _evaluate_initial_delivery_readiness(
        [], initial_witnesses_verified=initial_witnesses_verified,
        timeout_seconds=timeout, bounds=bounds)
    return {
        **readiness,
        "sampling_interval_seconds": round(max(0.01, poll_interval), 3),
        "initial_source_count": max(0, int(initial_source_count)),
        "initial_application_ack_count": max(0, int(initial_application_ack_count)),
        "samples": clean_samples,
        "queue_samples_unavailable": sum(1 for item in samples if not isinstance(item.get("queue"), dict)),
        "failure_time_queue_measurements": (_safe_queue_snapshot(final_sample.get("queue"))
            if final_sample and isinstance(final_sample.get("queue"), dict) else None),
        "failure_time_sender_progress": (final_sample.get("sender")
            if final_sample and isinstance(final_sample.get("sender"), dict) else None),
        "failure_time_consumer_state": (final_sample.get("consumer")
            if final_sample and isinstance(final_sample.get("consumer"), dict) else None),
        "synthetic_ack_stage_trace": ack_stage_trace if isinstance(ack_stage_trace, dict) else None,
        "failure_time_paho_summary": paho_summary if readiness.get("readiness_passed") is not True else None,
        "paho_failure_summary": paho_summary,
        "diagnostic_collection_error_class": diagnostic_error_classes[0]
            if diagnostic_error_classes else None,
        "diagnostic_collection_complete": (readiness.get("diagnostic_collection_complete") is True
            and not diagnostic_error_classes),
        "delay_probe": None,
    }


def _wait_id_cohort_reconciled(sqlite_path: Path, api_client: _ApiClient,
        message_ids: set[str], *, timeout: float, require_source_read: bool,
        poll_interval: float = 5.0, transport: str = "mqtt",
        evidence_batch_size: int | None = None) -> dict[str, Any]:
    """Reconcile a closed cohort, querying acknowledged IDs as bounded batches accumulate.

    A point-in-time global zero queue is not a completion watermark while OPC UA polling
    remains active: it can become zero between polls and says nothing about which cohort
    reached the database. Each API query is gated by application-ACK evidence; the final gate
    still independently requires every ID to be generated, attempted, application-ACKed,
    durably acknowledged, present once in each database table, and absent from outbox/errors.
    Querying completed IDs during the drain overlaps verification with delivery, but both
    stages remain inside the same hard end-to-end deadline. Unrelated live work is reported,
    never accepted as cohort proof.
    """
    if not message_ids:
        raise RuntimeError("mqtt_phase_reconciliation_cohort_empty")
    if evidence_batch_size is None:
        evidence_batch_size = getattr(api_client, "evidence_batch_size", EVIDENCE_BATCH_SIZE)
    if (type(evidence_batch_size) is not int
            or not 1 <= evidence_batch_size <= EVIDENCE_MAX_BATCH_SIZE):
        raise ValueError("api_evidence_batch_size_outside_fixed_bound")
    started = time.monotonic()
    started_ns = time.monotonic_ns()
    started_utc = datetime.now(timezone.utc)
    deadline = started + max(0.0, timeout)
    cohort = set(message_ids)
    fingerprint = _sha256("\n".join(sorted(cohort)))
    result: dict[str, Any] = {}
    application_ack_observed_ns: int | None = None
    application_ack_observed_utc: str | None = None
    durable_commit_ids: set[str] = set()
    last_durable_commit_ns: int | None = None
    last_durable_commit_epoch: float | None = None
    last_application_ack_event_ns: int | None = None
    durable_commit_event_signatures: set[tuple[str, int]] = set()
    durable_commit_event_count = 0
    evidence_attempt_count = 0
    evidence_batch_size_used: int | None = None
    telemetry_row_counts: dict[str, int] = {}
    receipt_row_counts: dict[str, int] = {}
    evidence_request_count = 0
    evidence_request_total_ms = 0.0
    evidence_database_query_totals = {"telemetry": 0.0, "receipts": 0.0, "total": 0.0}
    evidence_request_rows: list[dict[str, Any]] = []
    evidence_request_rows_truncated = False
    while True:
        snapshot = sqlite_mqtt_snapshot(sqlite_path)
        snapshot_observed_ns = time.monotonic_ns()
        snapshot_observed_utc = datetime.now(timezone.utc)
        if snapshot.get("available") is not True:
            raise RuntimeError("mqtt_phase_reconciliation_sqlite_unavailable")
        generated_ids = snapshot.get("generated_ids") if isinstance(snapshot.get("generated_ids"), set) else set()
        source_ids = snapshot.get("source_read_ids") if isinstance(snapshot.get("source_read_ids"), set) else set()
        attempted_ids = snapshot.get("attempted_ids") if isinstance(snapshot.get("attempted_ids"), set) else set()
        app_ack_ids = snapshot.get("application_ack_ids") if isinstance(snapshot.get("application_ack_ids"), set) else set()
        event_rows = snapshot.get("event_rows") if isinstance(snapshot.get("event_rows"), list) else []
        if transport == "http":
            # HTTP control traffic has its own request/response audit events; MQTT publish and
            # application-ACK events are intentionally absent from this independent transport.
            attempted_ids = {row[1] for row in event_rows
                if isinstance(row, (tuple, list)) and len(row) >= 2
                and row[0] == "http_request_started" and isinstance(row[1], str)}
            app_ack_ids = {row[1] for row in event_rows
                if isinstance(row, (tuple, list)) and len(row) >= 2
                and row[0] == "http_response_received" and isinstance(row[1], str)}
        for row in event_rows:
            if not isinstance(row, (tuple, list)) or len(row) < 4 or row[1] not in cohort:
                continue
            if row[0] == "sqlite_ack_commit_complete":
                durable_commit_ids.add(row[1])
                if type(row[3]) is int:
                    durable_commit_event_signatures.add((row[1], row[3]))
                    durable_commit_event_count = len(durable_commit_event_signatures)
                    if last_durable_commit_ns is None or row[3] > last_durable_commit_ns:
                        last_durable_commit_ns = row[3]
                        last_durable_commit_epoch = (float(row[2]) if isinstance(row[2], (int, float))
                            and not isinstance(row[2], bool) and math.isfinite(row[2]) else None)
            elif row[0] == "mqtt_application_ack_received" and type(row[3]) is int:
                last_application_ack_event_ns = (row[3] if last_application_ack_event_ns is None
                    else max(last_application_ack_event_ns, row[3]))
        if application_ack_observed_ns is None and cohort <= app_ack_ids:
            application_ack_observed_ns = snapshot_observed_ns
            application_ack_observed_utc = snapshot_observed_utc.isoformat()
        acknowledged_ids = snapshot.get("acknowledged_ids") if isinstance(snapshot.get("acknowledged_ids"), set) else set()
        outbound_ids = snapshot.get("outbound_ids") if isinstance(snapshot.get("outbound_ids"), set) else set()
        error_ids = snapshot.get("error_ids") if isinstance(snapshot.get("error_ids"), set) else set()
        queryable_ack_ids = cohort & app_ack_ids
        query_candidates = {
            message_id for message_id in queryable_ack_ids
            if (message_id not in telemetry_row_counts or message_id not in receipt_row_counts
                or telemetry_row_counts[message_id] == 0 or receipt_row_counts[message_id] == 0)
        }
        query_evidence_now = (bool(query_candidates)
            and (len(query_candidates) >= evidence_batch_size or cohort <= app_ack_ids))
        if query_evidence_now:
            api_evidence = api_client.query_evidence(query_candidates,
                timing_origin_monotonic_ns=started_ns,
                evidence_batch_size=evidence_batch_size)
            evidence_attempt_count += 1
            for message_id in query_candidates:
                row = _api_evidence_record(api_evidence, message_id)
                telemetry_row_counts[message_id] = row["telemetry_rows"]
                receipt_row_counts[message_id] = row["receipt_rows"]
            query_timing = api_evidence.get("evidence_query_timing")
            if isinstance(query_timing, dict):
                raw_batch_size = query_timing.get("batch_size")
                if type(raw_batch_size) is int and 1 <= raw_batch_size <= EVIDENCE_MAX_BATCH_SIZE:
                    evidence_batch_size_used = raw_batch_size
                raw_request_count = query_timing.get("request_count")
                request_count_before = evidence_request_count
                if type(raw_request_count) is int and raw_request_count >= 0:
                    evidence_request_count += raw_request_count
                raw_request_total = query_timing.get("request_total_ms")
                if (isinstance(raw_request_total, (int, float))
                        and not isinstance(raw_request_total, bool)
                        and math.isfinite(raw_request_total) and raw_request_total >= 0):
                    evidence_request_total_ms += float(raw_request_total)
                raw_db_totals = query_timing.get("database_query_ms")
                if isinstance(raw_db_totals, dict):
                    for key in evidence_database_query_totals:
                        candidate = raw_db_totals.get(key)
                        if (isinstance(candidate, (int, float)) and not isinstance(candidate, bool)
                                and math.isfinite(candidate) and candidate >= 0):
                            evidence_database_query_totals[key] += float(candidate)
                raw_requests = query_timing.get("requests")
                if isinstance(raw_requests, list):
                    for request_offset, request in enumerate(raw_requests):
                        if len(evidence_request_rows) >= 256:
                            evidence_request_rows_truncated = True
                            break
                        if isinstance(request, dict):
                            evidence_request_rows.append({
                                **request,
                                "attempt_index": evidence_attempt_count,
                                "request_index": request_count_before + request_offset + 1,
                            })
                    if type(raw_request_count) is int and raw_request_count > len(raw_requests):
                        evidence_request_rows_truncated = True
                elif type(raw_request_count) is int and raw_request_count > 0:
                    evidence_request_rows_truncated = True
                if query_timing.get("request_rows_truncated") is True:
                    evidence_request_rows_truncated = True
        telemetry_ids = {
            message_id for message_id, row_count in telemetry_row_counts.items()
            if row_count > 0
        }
        receipt_ids = {
            message_id for message_id, row_count in receipt_row_counts.items()
            if row_count > 0
        }
        duplicate_telemetry = sum(max(0, row_count - 1)
            for row_count in telemetry_row_counts.values())
        duplicate_receipts = sum(max(0, row_count - 1)
            for row_count in receipt_row_counts.values())
        queue = snapshot.get("queue") if isinstance(snapshot.get("queue"), dict) else {}
        queue_pending = queue.get("pending")
        result = {
            "transport": transport,
            "cohort_id_set_sha256": fingerprint,
            "cohort_count": len(cohort),
            "require_source_read": require_source_read,
            "generated_count": len(cohort & generated_ids),
            "source_read_count": len(cohort & source_ids),
            "attempted_count": len(cohort & attempted_ids),
            "gateway_application_ack_count": len(cohort & app_ack_ids),
            "gateway_acknowledged_count": len(cohort & acknowledged_ids),
            "persisted_telemetry_count": len(telemetry_ids),
            "receipt_count": len(receipt_ids),
            "duplicate_telemetry_rows": duplicate_telemetry,
            "duplicate_receipt_rows": duplicate_receipts,
            "cohort_pending_count": len(cohort & outbound_ids),
            "cohort_error_count": len(cohort & error_ids),
            "queue_pending_count": queue_pending if type(queue_pending) is int and queue_pending >= 0 else None,
            "deadline_seconds": round(max(0.0, timeout), 3),
            "passed": False,
        }
        source_complete = not require_source_read or cohort <= source_ids
        reconciled = (cohort <= generated_ids and source_complete and cohort <= attempted_ids
            and cohort <= app_ack_ids and cohort <= acknowledged_ids
            and telemetry_ids == cohort and receipt_ids == cohort
            and duplicate_telemetry == 0 and duplicate_receipts == 0
            and not (cohort & outbound_ids) and not (cohort & error_ids))
        observed_at = time.monotonic()
        finished_ns = time.monotonic_ns()
        finished_utc = datetime.now(timezone.utc)
        elapsed_seconds = round(max(0.0, observed_at - started), 3)
        evidence_summary = {
            "batch_size": evidence_batch_size_used,
            "attempt_count": evidence_attempt_count,
            "request_count": evidence_request_count,
            "request_rows_truncated": evidence_request_rows_truncated,
            "requests": evidence_request_rows,
            "request_total_ms": round(evidence_request_total_ms, 3),
            "database_query_ms": {key: round(value, 3)
                for key, value in evidence_database_query_totals.items()},
        }
        def offset_ms(value: int | None) -> float | None:
            if type(value) is not int:
                return None
            return round((value - started_ns) / 1_000_000, 3)
        def epoch_utc(value: float | None) -> str | None:
            if value is None or not math.isfinite(value):
                return None
            try:
                return datetime.fromtimestamp(value, timezone.utc).isoformat()
            except (OverflowError, OSError, ValueError):
                return None
        timing = {
            "reconciliation_started_at_utc": started_utc.isoformat(),
            "reconciliation_finished_at_utc": finished_utc.isoformat(),
            "reconciliation_finished_offset_ms": offset_ms(finished_ns),
            "reconciliation_elapsed_ms": round(elapsed_seconds * 1000, 3),
            "application_ack_ids_observed_at_utc": application_ack_observed_utc,
            "application_ack_ids_observed_offset_ms": offset_ms(application_ack_observed_ns),
            "last_application_ack_event_at_utc": epoch_utc(
                max((float(row[2]) for row in event_rows
                    if isinstance(row, (tuple, list)) and len(row) >= 4
                    and row[0] == "mqtt_application_ack_received" and row[1] in cohort
                    and isinstance(row[2], (int, float)) and not isinstance(row[2], bool)
                    and math.isfinite(row[2])), default=None)),
            "last_application_ack_event_offset_ms": offset_ms(last_application_ack_event_ns),
            "durable_ack_commit_event_count": durable_commit_event_count,
            "last_durable_ack_commit_at_utc": epoch_utc(last_durable_commit_epoch),
            "last_durable_ack_commit_offset_ms": offset_ms(last_durable_commit_ns),
            "all_durable_ack_commit_events_observed_at_utc": (
                snapshot_observed_utc.isoformat() if cohort <= durable_commit_ids else None),
            "all_durable_ack_commit_events_observed_offset_ms": (
                offset_ms(snapshot_observed_ns) if cohort <= durable_commit_ids else None),
            "evidence_queries": evidence_summary,
        }
        result["elapsed_seconds"] = elapsed_seconds
        result["timing"] = timing
        if reconciled and observed_at <= deadline:
            result["passed"] = True
            return result
        remaining = deadline - observed_at
        if remaining <= 0:
            return result
        time.sleep(min(max(0.01, poll_interval), remaining))


def _wait_queue_empty(sqlite_path: Path, timeout: float) -> bool:
    """Require every strict queue category to reach zero at a source-stopped checkpoint."""
    return _wait_for(lambda: _queue_is_empty(sqlite_mqtt_queue_state(sqlite_path)),
        timeout, interval=0.5)


def _write_fault_plan(control_dir: Path, plan: dict[str, Any]) -> None:
    write_private_json(control_dir / "fault-plan.json", plan)


def _evidence_file(path: Path) -> dict[str, Any] | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return raw if isinstance(raw, dict) else None


def _wait_for_forged_ack_probe_evidence(control_dir: Path, expected_fingerprint: str, *,
                                        timeout: float = FORGED_ACK_PROBE_EVIDENCE_TIMEOUT_SECONDS,
                                        interval: float = 0.05) -> dict[str, Any]:
    """Wait for the API worker's publish result, which is written after hold-entered evidence.

    The hold marker intentionally precedes MQTT publication. Observing that marker therefore
    does not imply that PUBACK evidence is already on disk; poll for the terminal result rather
    than turning ordinary worker scheduling into an intermittent acceptance failure.
    """
    if (not isinstance(expected_fingerprint, str)
            or re.fullmatch(r"[0-9a-f]{64}", expected_fingerprint) is None
            or not math.isfinite(timeout) or timeout < 0
            or not math.isfinite(interval) or interval <= 0):
        return {"status": "invalid", "broker_puback_observed": None,
            "failure_reason": None, "publisher_exception_class": None,
            "waited_seconds": 0.0}
    started = time.monotonic()
    deadline = started + timeout
    success_path = control_dir / "forged-ack-published.json"
    failure_path = control_dir / "forged-ack-publish-failed.json"
    while True:
        failure = _evidence_file(failure_path)
        if failure is not None:
            reason = failure.get("failure_reason")
            exception_class = failure.get("publisher_exception_class")
            valid_failure = (failure.get("message_id_sha256") == expected_fingerprint
                and isinstance(reason, str)
                and reason in {"publisher_returned_false", "publisher_exception"}
                and (reason != "publisher_exception" or isinstance(exception_class, str)
                    and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class)))
            return {"status": "failed" if valid_failure else "invalid",
                "broker_puback_observed": False if valid_failure else None,
                "failure_reason": reason if valid_failure else None,
                "publisher_exception_class": exception_class if valid_failure
                    and reason == "publisher_exception" else None,
                "waited_seconds": round(max(0.0, time.monotonic() - started), 3)}
        published = _evidence_file(success_path)
        if published is not None:
            valid_success = (published.get("message_id_sha256") == expected_fingerprint
                and published.get("broker_puback_observed") is True)
            return {"status": "passed" if valid_success else "invalid",
                "broker_puback_observed": True if valid_success else None,
                "failure_reason": None, "publisher_exception_class": None,
                "waited_seconds": round(max(0.0, time.monotonic() - started), 3)}
        now = time.monotonic()
        if now >= deadline:
            return {"status": "timeout", "broker_puback_observed": None,
                "failure_reason": None, "publisher_exception_class": None,
                "waited_seconds": round(max(0.0, now - started), 3)}
        time.sleep(min(interval, max(0.0, deadline - now)))


def _wait_for_precommit_puback_evidence(sqlite_path: Path, message_id: str, *,
        timeout: float = PRECOMMIT_PUBACK_EVIDENCE_TIMEOUT_SECONDS,
        interval: float = 0.05) -> tuple[dict[str, Any], dict[str, Any]]:
    """Poll the held message's SQLite audit row until its broker-PUBACK trace is durable.

    The ingestion hold marker proves only that the consumer received the telemetry; it can be
    written before the Gateway's Paho publish-info callback and audit transaction are visible.
    Do not make the pre-commit acceptance depend on the timing of one read-only SQLite snapshot.
    """
    if (not isinstance(timeout, (int, float)) or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout < 0
            or not isinstance(interval, (int, float)) or isinstance(interval, bool)
            or not math.isfinite(interval) or interval <= 0):
        evidence = {"available": False, "outbound": False, "events": []}
        return evidence, {"status": "invalid", "evidence_available": False,
            "order_verified": False, "outbox_pending": False,
            "waited_seconds": 0.0, "sample_count": 0,
            "publish_started_count": 0, "broker_puback_count": 0,
            "application_ack_event_count": 0, "valid_ack_event_count": 0,
            "sqlite_ack_commit_event_count": 0}

    started = time.monotonic()
    deadline = started + float(timeout)
    evidence: dict[str, Any] = {"available": False, "outbound": False, "events": []}
    events: list[str] = []
    sample_count = 0
    status = "timeout"
    while True:
        evidence = sqlite_mqtt_message_evidence(sqlite_path, message_id)
        sample_count += 1
        events = _ordered_mqtt_events(evidence)
        ordered = _ordered_events(events, ("mqtt_publish_started", "mqtt_broker_puback"))
        if evidence.get("available") is not True:
            status = "unavailable"
            break
        if ordered:
            status = "passed"
            break
        if (not evidence.get("outbound") or any(_count_event(events, name) > 0 for name in (
                "mqtt_application_ack_received", "valid_ack_received",
                "sqlite_ack_commit_started", "sqlite_ack_commit_complete"))):
            status = "interrupted"
            break
        now = time.monotonic()
        if now >= deadline:
            status = "timeout"
            break
        time.sleep(min(float(interval), max(0.0, deadline - now)))

    waited = round(max(0.0, time.monotonic() - started), 3)
    diagnostic = {
        "status": status,
        "evidence_available": evidence.get("available") is True,
        "order_verified": _ordered_events(events, ("mqtt_publish_started", "mqtt_broker_puback")),
        "outbox_pending": evidence.get("outbound") is True,
        "waited_seconds": waited,
        "sample_count": min(sample_count, 1_000_000),
        "publish_started_count": min(_count_event(events, "mqtt_publish_started"), 1_000_000),
        "broker_puback_count": min(_count_event(events, "mqtt_broker_puback"), 1_000_000),
        "application_ack_event_count": min(
            _count_event(events, "mqtt_application_ack_received"), 1_000_000),
        "valid_ack_event_count": min(_count_event(events, "valid_ack_received"), 1_000_000),
        "sqlite_ack_commit_event_count": min(
            _count_event(events, "sqlite_ack_commit_complete"), 1_000_000),
    }
    return evidence, diagnostic


def _initial_drain_delay_probe(control_dir: Path, drain_evidence: dict[str, Any], *,
                               enabled: bool, requested_delay_ms: int,
                               requested_delay_count: int = 1) -> dict[str, Any]:
    """Summarize the runner-local persistence delay without exporting its message fingerprint."""
    result: dict[str, Any] = {
        "enabled": enabled,
        "requested_delay_ms": requested_delay_ms if enabled else None,
        "requested_delay_count": requested_delay_count if enabled else None,
        "entered_count": None,
        "applied_count": None,
        "total_observed_delay_ms": None,
        "fault_entered": None,
        "fault_applied": None,
        "fingerprint_match": None,
        "fault_delay_matches": None,
        "observed_delay_ms": None,
        "sample_count_during_delay": None,
        "queue_peak_pending_during_delay": None,
        "oldest_pending_age_peak_seconds_during_delay": None,
        "active_worker_sample_count": None,
        "source_generation_rate_per_second": None,
        "application_ack_rate_per_second": None,
        "application_ack_delta": None,
        "passed": None,
    }
    if not enabled:
        return result
    entered = _evidence_file(control_dir / "persist-delay-entered.json")
    applied = _evidence_file(control_dir / "persist-delay-applied.json")
    result["fault_entered"] = isinstance(entered, dict)
    result["fault_applied"] = isinstance(applied, dict)
    def evidence_fingerprints(value):
        raw = value.get("message_id_sha256s") if isinstance(value, dict) else None
        if raw is None and isinstance(value, dict):
            raw = [value.get("message_id_sha256")]
        if (not isinstance(raw, list) or not raw
                or any(not isinstance(item, str) or re.fullmatch(r"[0-9a-f]{64}", item) is None
                    for item in raw)
                or len(set(raw)) != len(raw)):
            return None
        return raw

    entered_fingerprints = evidence_fingerprints(entered)
    applied_fingerprints = evidence_fingerprints(applied)
    result["fingerprint_match"] = bool(
        entered_fingerprints is not None and applied_fingerprints is not None
        and set(entered_fingerprints) == set(applied_fingerprints)
        and len(entered_fingerprints) == requested_delay_count)
    entered_count = entered.get("entered_count", 1) if isinstance(entered, dict) else None
    applied_count = applied.get("applied_count", 1) if isinstance(applied, dict) else None
    result["entered_count"] = (entered_count if type(entered_count) is int
        and 0 <= entered_count <= 8 else None)
    result["applied_count"] = (applied_count if type(applied_count) is int
        and 0 <= applied_count <= 8 else None)
    total_observed = applied.get("total_observed_delay_ms") if isinstance(applied, dict) else None
    if (isinstance(total_observed, (int, float)) and not isinstance(total_observed, bool)
            and math.isfinite(float(total_observed)) and total_observed >= 0):
        result["total_observed_delay_ms"] = round(float(total_observed), 3)
    result["fault_delay_matches"] = bool(
        isinstance(entered, dict) and isinstance(applied, dict)
        and entered.get("requested_delay_ms") == requested_delay_ms
        and applied.get("requested_delay_ms") == requested_delay_ms
        and entered.get("requested_delay_count", 1) == requested_delay_count
        and applied.get("requested_delay_count", 1) == requested_delay_count
        and result["entered_count"] == requested_delay_count
        and result["applied_count"] == requested_delay_count)
    observed = applied.get("observed_delay_ms") if isinstance(applied, dict) else None
    if (isinstance(observed, (int, float)) and not isinstance(observed, bool)
            and math.isfinite(float(observed)) and observed >= 0):
        result["observed_delay_ms"] = round(float(observed), 3)
        if requested_delay_count == 1 and result["total_observed_delay_ms"] is None:
            result["total_observed_delay_ms"] = round(float(observed), 3)
    entered_at = entered.get("entered_unix_seconds") if isinstance(entered, dict) else None
    applied_at = applied.get("applied_unix_seconds") if isinstance(applied, dict) else None
    if (isinstance(entered_at, (int, float)) and not isinstance(entered_at, bool)
            and isinstance(applied_at, (int, float)) and not isinstance(applied_at, bool)
            and math.isfinite(float(entered_at)) and math.isfinite(float(applied_at))
            and applied_at >= entered_at):
        raw_samples = drain_evidence.get("samples")
        samples = [item for item in raw_samples if isinstance(item, dict)
            and isinstance(item.get("sampled_unix_seconds"), (int, float))
            and not isinstance(item.get("sampled_unix_seconds"), bool)
            and entered_at <= item["sampled_unix_seconds"] <= applied_at]
        result["sample_count_during_delay"] = len(samples) if samples else None
        queue_samples = [item["queue"] for item in samples if isinstance(item.get("queue"), dict)]
        pending = [item.get("pending") for item in queue_samples if type(item.get("pending")) is int]
        ages = [item.get("oldest_pending_age_seconds") for item in queue_samples
            if isinstance(item.get("oldest_pending_age_seconds"), (int, float))
                and not isinstance(item.get("oldest_pending_age_seconds"), bool)
                and math.isfinite(float(item["oldest_pending_age_seconds"]))
                and item["oldest_pending_age_seconds"] >= 0]
        result["queue_peak_pending_during_delay"] = max(pending) if pending else None
        result["oldest_pending_age_peak_seconds_during_delay"] = round(max(ages), 3) if ages else None
        active_workers = []
        for item in samples:
            consumer = item.get("consumer")
            metrics = consumer.get("metrics") if isinstance(consumer, dict) else None
            worker_active = metrics.get("worker_active") if isinstance(metrics, dict) else None
            if type(worker_active) is int:
                active_workers.append(worker_active > 0)
        result["active_worker_sample_count"] = sum(active_workers) if active_workers else None
        if len(queue_samples) >= 2:
            first, last = queue_samples[0], queue_samples[-1]
            first_stamp = samples[0].get("sampled_unix_seconds")
            last_stamp = samples[-1].get("sampled_unix_seconds")
            elapsed = float(last_stamp) - float(first_stamp) if last_stamp >= first_stamp else 0.0
            for count_key, rate_key in (("source_read_count", "source_generation_rate_per_second"),
                                        ("application_ack_count", "application_ack_rate_per_second")):
                before, after = first.get(count_key), last.get(count_key)
                if elapsed > 0 and type(before) is int and type(after) is int and after >= before:
                    result[rate_key] = round((after - before) / elapsed, 3)
            before_ack, after_ack = first.get("application_ack_count"), last.get("application_ack_count")
            if type(before_ack) is int and type(after_ack) is int and after_ack >= before_ack:
                result["application_ack_delta"] = after_ack - before_ack
    result["passed"] = bool(
        result["fault_entered"] is True and result["fault_applied"] is True
        and result["fingerprint_match"] is True
        and result["fault_delay_matches"] is True
        and result["observed_delay_ms"] is not None
        and result["observed_delay_ms"] >= requested_delay_ms
        and result["total_observed_delay_ms"] is not None
        and result["total_observed_delay_ms"] >= requested_delay_ms * requested_delay_count
        and requested_delay_count >= 1
        and requested_delay_ms > SAMPLE_INTERVAL_SECONDS * 1000
        and type(result["sample_count_during_delay"]) is int
        and result["sample_count_during_delay"] >= 3
        and type(result["queue_peak_pending_during_delay"]) is int
        and result["queue_peak_pending_during_delay"] > 0
        and result["oldest_pending_age_peak_seconds_during_delay"] is not None
        and result["oldest_pending_age_peak_seconds_during_delay"] >= SAMPLE_INTERVAL_SECONDS
        and type(result["active_worker_sample_count"]) is int
        and result["active_worker_sample_count"] >= 1
    )
    return result


def _capture_initial_drain_delay_samples(sqlite_path: Path, control_dir: Path,
        api_client: _ApiClient, *, timeout_seconds: float,
        poll_interval: float = INITIAL_READINESS_SAMPLE_INTERVAL_SECONDS) -> list[dict[str, Any]]:
    """Sample only the deliberate persistence-delay interval, separate from readiness gating."""
    started = time.monotonic()
    deadline = started + max(0.0, timeout_seconds)
    samples: list[dict[str, Any]] = []
    while True:
        sampled_unix = time.time()
        try:
            queue = sqlite_mqtt_queue_state(sqlite_path, include_audit_counts=True,
                timeout_seconds=min(0.35, max(0.05, poll_interval)))
        except Exception:
            queue = None
        try:
            raw_consumer = api_client.latest_consumer_diagnostic()
        except Exception:
            raw_consumer = None
        metrics = raw_consumer.get("metrics") if isinstance(raw_consumer, dict) else None
        samples.append({
            "elapsed_seconds": round(max(0.0, time.monotonic() - started), 3),
            "sampled_unix_seconds": round(sampled_unix, 3),
            "source_read_count": (queue.get("source_read_count")
                if isinstance(queue, dict) else None),
            "application_ack_count": (queue.get("application_ack_count")
                if isinstance(queue, dict) else None),
            "queue": _safe_queue_snapshot(queue),
            "consumer": {"metrics": {"worker_active": metrics.get("worker_active")}}
                if isinstance(metrics, dict) else None,
        })
        entered = _evidence_file(control_dir / "persist-delay-entered.json")
        applied = _evidence_file(control_dir / "persist-delay-applied.json")
        applied_at = _finite_nonnegative(
            applied.get("applied_unix_seconds") if isinstance(applied, dict) else None)
        if (isinstance(entered, dict) and applied_at is not None
                and sampled_unix >= applied_at + max(0.01, poll_interval)):
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(max(0.01, poll_interval), remaining))
    return samples


def _initial_drain_delay_test_enabled() -> bool:
    """Enable the real persistence-delay probe only in the disposable PostgreSQL profile."""
    return (os.getenv("ERPSON_DISPOSABLE_PG_E2E") == "1"
        and os.getenv("PHASE252_INITIAL_DRAIN_DELAY_TEST") == "1")


def _source_rows_in_window(rows: list[dict[str, Any]], start: datetime, end: datetime) -> set[str]:
    result = set()
    for row in rows:
        stamp = _parse_time(row.get("source_read_at"))
        if stamp is not None and start <= stamp < end:
            result.add(row["message_id"])
    return result


def _expected_snapshot_rows(*, history: list[dict[str, Any]], live_rows: list[dict[str, Any]],
                            manual_rows: list[dict[str, Any]], http_rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    latest: dict[str, tuple[datetime, str, str]] = {}
    candidates = []
    candidates.extend({"machine_id": item["machine_id"], "message_id": item["message_id"],
        "timestamp": item["timestamp"], "values_sha256": _hash_values(item["values"])} for item in history)
    for row in live_rows + http_rows:
        candidates.append({"machine_id": row["machine_id"], "message_id": row["message_id"],
            "timestamp": row["source_timestamp"], "values_sha256": row["values_sha256"]})
    candidates.extend(manual_rows)
    for item in candidates:
        stamp = _parse_time(item.get("timestamp"))
        machine = item.get("machine_id")
        message_id = item.get("message_id")
        values_hash = item.get("values_sha256")
        if (stamp is None or machine not in MACHINES or not isinstance(message_id, str)
                or not isinstance(values_hash, str)):
            continue
        previous = latest.get(machine)
        candidate = (stamp, message_id, values_hash)
        if previous is None or candidate[:2] > previous[:2]:
            latest[machine] = candidate
    return {machine: {"message_id_sha256": _sha256(message_id),
                      "timestamp": stamp.isoformat(), "values_sha256": values_hash}
            for machine, (stamp, message_id, values_hash) in latest.items()}


def _snapshots_match(snapshots: dict[str, Any], expected: dict[str, dict[str, Any]]) -> bool:
    if set(snapshots) != set(MACHINES) or set(expected) != set(MACHINES):
        return False
    for machine in MACHINES:
        actual = snapshots.get(machine)
        wanted = expected.get(machine)
        if not isinstance(actual, dict) or actual.get("message_id_sha256") != wanted.get("message_id_sha256"):
            return False
        if actual.get("values_sha256") != wanted.get("values_sha256"):
            return False
        actual_stamp = _parse_time(actual.get("timestamp"))
        expected_stamp = _parse_time(wanted.get("timestamp"))
        if actual_stamp is None or expected_stamp is None or actual_stamp != expected_stamp:
            return False
    return True


def _event_times(snapshot: dict[str, Any]) -> dict[str, dict[str, float]]:
    result: dict[str, dict[str, float]] = {}
    for event, message_id, recorded_at, _monotonic_ns, _duration_ms, _remote_utc in snapshot.get("event_rows", []):
        result.setdefault(message_id, {})
        result[message_id].setdefault(event, float(recorded_at))
    return result


def _latency_values(snapshot: dict[str, Any], message_ids: set[str], *,
                    start_event: str, end_event: str) -> list[float]:
    by_id = _event_times(snapshot)
    result = []
    for message_id in message_ids:
        events = by_id.get(message_id, {})
        start = events.get(start_event)
        end = events.get(end_event)
        if isinstance(start, (int, float)) and isinstance(end, (int, float)) and end >= start:
            result.append((end - start) * 1000)
    return result


def _mqtt_source_ack_latencies(snapshot: dict[str, Any], history_ids: set[str],
                                live_ids: set[str]) -> list[float]:
    by_id = _event_times(snapshot)
    result = []
    for message_id in history_ids | live_ids:
        events = by_id.get(message_id, {})
        start = events.get("source_read") if message_id in live_ids else events.get("generated")
        end = events.get("mqtt_application_ack_received")
        if isinstance(start, (int, float)) and isinstance(end, (int, float)) and end >= start:
            result.append((end - start) * 1000)
    return result


def _cadence_seconds(rows: list[dict[str, Any]]) -> list[float]:
    grouped: dict[str, list[datetime]] = {}
    for row in rows:
        stamp = _parse_time(row.get("source_read_at"))
        if stamp is not None:
            grouped.setdefault(str(row.get("machine_id")), []).append(stamp)
    return [max(0.0, (right - left).total_seconds())
        for values in grouped.values()
        for left, right in zip(sorted(values), sorted(values)[1:])]


def _periodic_rates(snapshot: dict[str, Any], event_name: str,
                    start: float, end: float) -> list[float]:
    if end <= start:
        return []
    bins: dict[int, int] = {}
    for event, _message_id, recorded_at, *_ in snapshot.get("event_rows", []):
        if event == event_name and start <= recorded_at < end:
            key = int(recorded_at - start)
            bins[key] = bins.get(key, 0) + 1
    count = max(1, int(end - start))
    return [bins.get(index, 0) for index in range(count)]


def _metrics_from_snapshot(snapshot: dict[str, Any], history_ids: set[str], live_ids: set[str],
                           live_rows: list[dict[str, Any]], sampler_samples: list[dict[str, float]],
                           gateway_log_path: Path, window_started: float, window_finished: float,
                           window_started_utc: datetime, window_finished_utc: datetime,
                           *, compare_ids: set[str] | None = None) -> dict[str, Any]:
    all_ids = history_ids | live_ids
    latencies = _mqtt_source_ack_latencies(snapshot, history_ids, live_ids)
    puback = [float(row[4]) for row in snapshot.get("event_rows", [])
        if row[0] == "mqtt_broker_puback" and isinstance(row[4], (int, float)) and row[4] >= 0]
    cpu = [item["cpu_percent"] for item in sampler_samples if "cpu_percent" in item]
    rss = [item["rss_bytes"] for item in sampler_samples if "rss_bytes" in item]
    retries = int(snapshot.get("retry_event_count", 0))
    inflight_max = 0
    for item in _gateway_metric_snapshots(gateway_log_path):
        delivery = item.get("mqtt_delivery") or {}
        value = delivery.get("inflight_max_observed")
        if type(value) is int and value >= 0:
            inflight_max = max(inflight_max, value)
    elapsed = max(0.001, window_finished - window_started)
    start_epoch = window_started_utc.timestamp()
    end_epoch = window_finished_utc.timestamp()
    ack_count = sum(1 for event, message_id, recorded_at, *_ in snapshot.get("event_rows", [])
        if event == "mqtt_application_ack_received" and message_id in all_ids
        and start_epoch <= recorded_at < end_epoch)
    compare_ids = compare_ids or set()
    return {
        "source_to_application_ack_ms": percentiles(latencies),
        "mqtt_transport_latency_ms": percentiles(puback),
        "gateway_cpu_percent": percentiles(cpu),
        "gateway_rss_bytes": percentiles(rss),
        "publish_frequency_per_second": percentiles(_periodic_rates(snapshot,
            "mqtt_publish_started", start_epoch, end_epoch)),
        "retry_count": percentiles([float(retries)]),
        "max_inflight": percentiles([float(inflight_max)]),
        "source_cadence_seconds": percentiles(_cadence_seconds(live_rows)),
        "throughput_messages_per_second": percentiles([ack_count / elapsed]),
        "_compare_latency_ms": percentiles(_latency_values(snapshot, compare_ids,
            start_event="source_read", end_event="mqtt_application_ack_received")),
        "_compare_puback_latency_ms": percentiles([float(row[4]) for row in snapshot.get("event_rows", [])
            if row[0] == "mqtt_broker_puback" and row[1] in compare_ids
            and isinstance(row[4], (int, float)) and row[4] >= 0]),
        "_compare_count": len(compare_ids),
    }


def _http_request_count(log_path: Path) -> int:
    try:
        lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return 0
    return sum(1 for line in lines if "gateway_batch " in line and " sent=" in line)


def _source_payload_probe(probe: _AckProbe, payload: dict[str, Any], *, duplicate: bool,
                          timeout: float = 20) -> dict[str, Any]:
    from mqtt_protocol import telemetry_envelope, topic_for
    batch_id = str(uuid.uuid4())
    envelope = telemetry_envelope(payload, batch_id)
    published = probe.publish(topic_for(*IDENTITY, "telemetry"), envelope)
    ack = probe.wait_ack(str(payload["message_id"]), batch_id, timeout=timeout) if published else None
    return {"published": published, "ack": ack,
            "duplicate_matches": bool(ack and ack.get("duplicate") is duplicate),
            "batch_id": batch_id}


def _payload_identity_probe(probe: _AckProbe, api: _ApiClient, work: Path) -> bool:
    from mqtt_protocol import telemetry_envelope, topic_for
    message_id = str(uuid.uuid4())
    batch_id = str(uuid.uuid4())
    stamp = datetime.now(timezone.utc).isoformat()
    payload = {
        "schema_version": 1, "message_id": message_id,
        "tenant_id": "other-tenant", "factory_id": "other-factory", "gateway_id": "other-gateway",
        "machine_id": MACHINES[0], "timestamp": stamp, "gateway_received_at": stamp,
        "source": "simulation", "quality": "GOOD", "values": {"temperature_actual": 555.0},
    }
    evidence_path = work / "identity-probe-evidence.json"
    result = api.query_evidence({message_id})
    before = _api_evidence_record(result, message_id)
    published = probe.publish(topic_for(*IDENTITY, "telemetry"), telemetry_envelope(payload, batch_id))
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and not probe.has_any_ack(message_id):
        time.sleep(0.05)
    after = api.query_evidence({message_id})
    record = _api_evidence_record(after, message_id)
    write_private_json(evidence_path, {"message_id_sha256": _sha256(message_id),
        "broker_puback_observed": published, "application_ack_observed": probe.has_any_ack(message_id),
        "telemetry_rows_before": before["telemetry_rows"], "receipt_rows_before": before["receipt_rows"],
        "telemetry_rows_after": record["telemetry_rows"], "receipt_rows_after": record["receipt_rows"]})
    return (published and not probe.has_any_ack(message_id)
        and before["telemetry_rows"] == before["receipt_rows"] == 0
        and record["telemetry_rows"] == record["receipt_rows"] == 0)


def _start_api(api_env: dict[str, str], api_port: int, log_path: Path,
               runner_temp: Path) -> subprocess.Popen:
    log_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    log_path.touch(mode=0o600, exist_ok=True)
    os.chmod(log_path, 0o600)
    stream = log_path.open("ab")
    process = subprocess.Popen([sys.executable, str(ROOT / "backend/scripts/cloud_api_preflight.py")],
        cwd=ROOT, env=api_env, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
        close_fds=True, start_new_session=True)
    stream.close()
    pid_file = runner_temp / "phase252-api.pid"
    pid_file.write_text(str(process.pid), encoding="ascii")
    pid_file.chmod(0o600)
    return process


def _startup_log_diagnostic(log_path: Path) -> dict[str, Any] | None:
    """Extract only bounded exception classes and fixed preflight codes from a private service log."""
    try:
        if not log_path.is_file() or log_path.stat().st_size > 1024 * 1024:
            return None
        lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-500:]
    except OSError:
        return None
    result: dict[str, Any] = {"category": None, "stage": None,
        "exception_class": None, "traceback_seen": False,
        "error_line_seen": False, "line_count": len(lines), "traceback_frames": []}
    for line in lines:
        bounded_line = line[:8192]
        stripped = bounded_line.strip()
        if "Traceback (most recent call last):" in stripped:
            result["traceback_seen"] = True
        if re.search(r"Fatal Python error: Segmentation fault", stripped, re.IGNORECASE):
            result["traceback_seen"] = True
            result["exception_class"] = "SegmentationFault"
        frame = re.search(r"""\bFile\s+['\"]([^'\"]+)['\"],\s+line\s+(\d+),?\s+in\s+([A-Za-z_][A-Za-z0-9_]*)""", stripped)
        if frame and len(result["traceback_frames"]) < 8:
            result["traceback_frames"].append({
                "function": frame.group(3), "line": int(frame.group(2))})
        if "ERROR" in stripped[:32].upper():
            result["error_line_seen"] = True
        try:
            value = json.loads(stripped)
        except (TypeError, ValueError):
            value = None
        if isinstance(value, dict):
            category, stage = value.get("category"), value.get("stage")
            if (isinstance(category, str) and category in PHASE252_MQTT_API_STARTUP_CATEGORIES
                    and isinstance(stage, str) and stage in PHASE252_MQTT_API_STARTUP_STAGES):
                result["category"], result["stage"] = category, stage
        if (not stripped or stripped.startswith(("File ", "Traceback ", "During handling of",
                "The above exception was the direct cause"))):
            continue
        candidate = stripped.split(":", 1)[0].rsplit(".", 1)[-1]
        if (":" in stripped and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", candidate)
                and candidate != "ERROR"
                and (candidate.endswith(("Error", "Exception"))
                    or candidate in {"SystemExit", "KeyboardInterrupt", "SystemError", "UndefinedTable", "UndefinedColumn"})):
            result["exception_class"] = candidate
    return result


def _api_lifespan_shutdown_completed(path: Path) -> bool:
    """The API writes this final allowlisted event only after its lifespan teardown completes."""
    try:
        if not path.is_file() or path.stat().st_size > 16 * 1024 * 1024:
            return False
        with path.open("r", encoding="utf-8") as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                except (TypeError, ValueError):
                    continue
                if isinstance(row, dict) and row.get("event") == "database_pool_summary":
                    return True
    except OSError:
        return False
    return False


def _api_shutdown_was_graceful(exit_code: int | None, lifespan_completed: bool) -> bool:
    # Uvicorn 0.34 gracefully tears down its lifespan, then re-raises a captured SIGTERM;
    # subprocess consequently reports -SIGTERM even though the shutdown completed normally.
    return exit_code == 0 or (exit_code == -int(signal.SIGTERM) and lifespan_completed is True)


def _stop_api(process: subprocess.Popen | None, pid_file: Path) -> int | None:
    if process is None:
        return None
    if process.poll() is None:
        process.terminate()
        try:
            return int(process.wait(timeout=35))
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except OSError:
                process.kill()
            try:
                return int(process.wait(timeout=10))
            except subprocess.TimeoutExpired:
                return None
    return int(process.returncode)


def _stop_simulator(loop: asyncio.AbstractEventLoop | None,
                    loop_thread: threading.Thread | None,
                    simulator: Any, stop_event: asyncio.Event | None,
                    poll_task: asyncio.Task | None) -> bool:
    if loop is None or loop_thread is None or simulator is None or not loop.is_running():
        return False

    async def stop() -> None:
        if stop_event is not None:
            stop_event.set()
        if poll_task is not None:
            try:
                await asyncio.wait_for(poll_task, timeout=3)
            except asyncio.CancelledError:
                pass
            except asyncio.TimeoutError:
                poll_task.cancel()
                await asyncio.gather(poll_task, return_exceptions=True)
        await simulator.stop()

    try:
        future = asyncio.run_coroutine_threadsafe(stop(), loop)
        future.result(timeout=8)
        loop.call_soon_threadsafe(loop.stop)
        loop_thread.join(timeout=5)
        if loop_thread.is_alive():
            return False
        loop.close()
        return True
    except Exception:
        try:
            loop.call_soon_threadsafe(loop.stop)
        except Exception:
            pass
        loop_thread.join(timeout=2)
        return False


def _read_diagnostic_failures(path: Path) -> int:
    if not path.is_file():
        raise RuntimeError("api_diagnostics_missing")
    count = 0
    if path.stat().st_size > 16 * 1024 * 1024:
        raise RuntimeError("api_diagnostics_size_limit_exceeded")
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if isinstance(row, dict) and row.get("event") == "database_connection_failure":
                event_count = row.get("failure_count", 1)
                if type(event_count) is not int or not 1 <= event_count <= 100_000:
                    raise RuntimeError("api_diagnostic_failure_count_invalid")
                count += event_count
    return count


def _read_diagnostic_sqlstates(path: Path) -> dict[str, Any]:
    """Return bounded allowlisted PostgreSQL SQLSTATE/category aggregates only."""
    from collections import Counter

    if not path.is_file() or path.stat().st_size > 16 * 1024 * 1024:
        raise RuntimeError("api_diagnostics_unavailable")
    states: Counter[str] = Counter()
    categories: Counter[str] = Counter()
    failures = 0
    safe_categories = {"connection_failure", "pool_timeout", "database_authentication_failure",
        "database_operational_error", "unexpected_application_error", "postgres_connection_limit",
        "deadlock", "serialization_failure", "lock_timeout", "integrity_violation", "statement_timeout"}
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if not isinstance(row, dict) or row.get("event") != "database_connection_failure":
                continue
            event_count = row.get("failure_count", 1)
            if type(event_count) is not int or not 1 <= event_count <= 100_000:
                raise RuntimeError("api_diagnostic_failure_count_invalid")
            failures += event_count
            state = row.get("sqlstate")
            if isinstance(state, str) and re.fullmatch(r"[0-9A-Z]{5}", state):
                states[state] += event_count
            category = row.get("error_category")
            if isinstance(category, str) and category in safe_categories:
                categories[category] += event_count
    return {"failure_event_count": failures,
        "sqlstate_counts": dict(sorted(states.items())[:32]),
        "error_category_counts": dict(sorted(categories.items())[:32])}


def _blocked_scenarios(status: str) -> dict[str, dict[str, Any]]:
    return {key: {"status": status, "duration_seconds": 0.0} for key in PHASE252_SCENARIOS}


class _DisposablePostgresFixtureCleanup:
    """Compensate only this-run IDs inside the loopback PostgreSQL test schema."""
    def __init__(self, config: dict[str, Any], token: str, profile: str):
        from sqlalchemy import create_engine, select, text
        from sqlalchemy.engine import make_url
        from sqlalchemy.orm import sessionmaker
        from backend.app.models import (Factory, Gateway, GatewayHealth, Machine,
            MachineLatestValue, Telemetry, TelemetryIngestionReceipt, Tenant)
        from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, TENANT_A
        from backend.scripts.disposable_pg_preflight import disposable_pg_environment_is_valid

        if profile != "phase231_ci" or not disposable_pg_environment_is_valid():
            raise RuntimeError("disposable_cleanup_profile_invalid")
        role = os.getenv("ERPSON_PHASE252_TEST_ROLE", "")
        schema = os.getenv("ERPSON_PHASE252_TEST_SCHEMA", "")
        try:
            runtime_url = make_url(os.getenv("DATABASE_URL", ""))
            admin_url = make_url(os.getenv("ERPSON_PG_TEST_URL", ""))
        except Exception:
            raise RuntimeError("disposable_cleanup_database_invalid") from None
        if (admin_url.drivername.split("+", 1)[0] != "postgresql"
                or admin_url.host not in {"localhost", "127.0.0.1", "::1"}
                or admin_url.database not in {"erp_phase231", "erp_phase252_focused"}
                or admin_url.username != "postgres" or not admin_url.password
                or admin_url.host != runtime_url.host or admin_url.port != runtime_url.port
                or admin_url.database != runtime_url.database):
            raise RuntimeError("disposable_cleanup_database_scope_invalid") from None
        if ((config.get("tenant_id"), config.get("factory_id"), config.get("gateway_id"))
                != (TENANT_A, FACTORY, GATEWAY)):
            raise RuntimeError("disposable_cleanup_fixture_invalid")
        machine_ids = {str(item.get("machine_id")) for item in config.get("machines", [])
            if isinstance(item, dict) and item.get("machine_id")}
        if machine_ids != set(MACHINES):
            raise RuntimeError("disposable_cleanup_fixture_invalid")

        self.tenant_id, self.factory_id, self.gateway_id = TENANT_A, FACTORY, GATEWAY
        self.machine_ids = sorted(machine_ids)
        self.Telemetry, self.Receipt, self.Snapshot, self.Health = (
            Telemetry, TelemetryIngestionReceipt, MachineLatestValue, GatewayHealth)
        self.message_ids: set[str] = set()
        self.health_ids: set[str] = set()
        self.health_ids_before: set[str] = set()
        self.backup: dict[str, dict[str, Any] | None] = {}
        self.cleaned = False
        self.engine = create_engine(admin_url, connect_args={"connect_timeout": 5,
            "options": f"-csearch_path={schema}"}, pool_size=1, max_overflow=0,
            pool_timeout=5, pool_pre_ping=True, pool_reset_on_return="rollback")
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False)
        try:
            with self.engine.connect() as conn:
                row = conn.execute(text("""
                    SELECT r.rolconnlimit,r.rolsuper,r.rolbypassrls,r.rolcreatedb,
                           r.rolcreaterole,r.rolreplication,r.rolinherit,
                           (SELECT count(*) FROM pg_stat_activity a WHERE a.usename=:role)
                    FROM pg_roles r WHERE r.rolname=:role
                """), {"role": role}).one_or_none()
                if (row is None or row[0] != 4 or any(row[1:7]) or row[7] != 0):
                    raise RuntimeError("disposable_cleanup_runtime_role_invalid")
            with self.Session() as db:
                tenant = db.get(Tenant, TENANT_A)
                factory = db.get(Factory, FACTORY)
                gateway = db.get(Gateway, GATEWAY)
                if (not tenant or not tenant.is_active or not factory or not factory.is_active
                        or factory.tenant_id != TENANT_A or not gateway
                        or gateway.tenant_id != TENANT_A or gateway.factory_id != FACTORY
                        or gateway.revoked_at is not None or not gateway.credential_hash
                        or gateway.credential_hash != hashlib.sha256(token.encode()).hexdigest()):
                    raise RuntimeError("disposable_cleanup_fixture_identity_invalid")
                machines = db.scalars(select(Machine).where(Machine.id.in_(self.machine_ids),
                    Machine.tenant_id == TENANT_A, Machine.factory_id == FACTORY,
                    Machine.gateway_id == GATEWAY, Machine.is_active.is_(True))).all()
                if {item.id for item in machines} != machine_ids:
                    raise RuntimeError("disposable_cleanup_machine_scope_invalid")
                for machine_id in self.machine_ids:
                    current = db.get(MachineLatestValue, (TENANT_A, machine_id))
                    self.backup[machine_id] = (None if current is None else {
                        field: getattr(current, field) for field in (
                            "factory_id", "gateway_id", "timestamp", "message_id",
                            "quality", "source", "values_json")})
                self.health_ids_before = {str(value) for value in db.scalars(
                    select(self.Health.id).where(self.Health.tenant_id == TENANT_A,
                        self.Health.gateway_id == GATEWAY)).all()}
                latest = db.scalar(select(text("max(observed_at)")).select_from(text("gateway_health"))
                    .where(text("tenant_id=:tenant AND gateway_id=:gateway"))
                    .params(tenant=TENANT_A, gateway=GATEWAY))
                if latest is not None:
                    stamp = latest.replace(tzinfo=timezone.utc) if latest.tzinfo is None else latest
                    if (datetime.now(timezone.utc) - stamp).total_seconds() < 120:
                        raise RuntimeError("disposable_cleanup_recent_heartbeat")
        except Exception:
            self.engine.dispose()
            raise

    def record(self, rows) -> None:
        for row in rows:
            raw = row.get("message_id") if isinstance(row, dict) else None
            if not _is_canonical_uuid(raw):
                raise RuntimeError("disposable_cleanup_message_id_invalid")
            self.message_ids.add(str(raw))

    def record_health_ids(self, ids) -> None:
        for value in ids:
            if not _is_canonical_uuid(str(value)):
                raise RuntimeError("disposable_cleanup_health_id_invalid")
            self.health_ids.add(str(value))

    def close(self) -> None:
        self.engine.dispose()

    def cleanup(self) -> bool:
        from sqlalchemy import delete, select, text
        if self.cleaned:
            return True
        self.cleaned = True
        # Heartbeat rows are append-only and do not carry a client-supplied test ID.
        # Snapshot their fixed-fixture ID set before workload and delete only the delta
        # after the API process has stopped; the disposable schema has one writer/run.
        try:
            with self.Session() as db:
                current_health_ids = {str(value) for value in db.scalars(
                    select(self.Health.id).where(self.Health.tenant_id == self.tenant_id,
                        self.Health.gateway_id == self.gateway_id)).all()}
        except Exception as exc:
            try:
                self.engine.dispose()
            except Exception:
                pass
            message = _safe_exception_message(exc)
            if isinstance(exc, RuntimeError) and message is not None \
                    and message.startswith("disposable_cleanup_"):
                raise
            raise RuntimeError(
                f"disposable_cleanup_health_snapshot_failed_{type(exc).__name__}") from None
        new_health_ids = current_health_ids - self.health_ids_before
        if any(not _is_canonical_uuid(value) for value in new_health_ids):
            raise RuntimeError("disposable_cleanup_health_id_invalid")
        self.health_ids.update(new_health_ids)
        ids = sorted(self.message_ids)
        health_ids = sorted(self.health_ids)
        identity = {"tenant_id": self.tenant_id, "factory_id": self.factory_id,
            "gateway_id": self.gateway_id}
        try:
            if ids or health_ids:
                with self.Session.begin() as db:
                    if ids:
                        db.execute(delete(self.Receipt).where(
                            self.Receipt.message_id.in_(ids), self.Receipt.tenant_id == self.tenant_id,
                            self.Receipt.factory_id == self.factory_id,
                            self.Receipt.gateway_id == self.gateway_id))
                        db.execute(delete(self.Telemetry).where(
                            self.Telemetry.message_id.in_(ids), self.Telemetry.tenant_id == self.tenant_id,
                            self.Telemetry.factory_id == self.factory_id,
                            self.Telemetry.gateway_id == self.gateway_id))
                    if health_ids:
                        db.execute(delete(self.Health).where(self.Health.id.in_(health_ids),
                            self.Health.tenant_id == self.tenant_id,
                            self.Health.gateway_id == self.gateway_id))
                    if ids:
                        for machine_id, previous in self.backup.items():
                            current = db.get(self.Snapshot, (self.tenant_id, machine_id))
                            if current is not None and str(current.message_id) not in self.message_ids:
                                continue
                            if previous is None:
                                if current is not None:
                                    db.delete(current)
                            elif current is None:
                                db.add(self.Snapshot(tenant_id=self.tenant_id,
                                    machine_id=machine_id, **previous))
                            else:
                                for field, value in previous.items():
                                    setattr(current, field, value)
            with self.Session() as db:
                left = (db.scalar(select(text("count(*)")).select_from(self.Telemetry).where(
                    self.Telemetry.message_id.in_(ids), self.Telemetry.tenant_id == self.tenant_id,
                    self.Telemetry.factory_id == self.factory_id,
                    self.Telemetry.gateway_id == self.gateway_id)) if ids else 0)
                receipts = (db.scalar(select(text("count(*)")).select_from(self.Receipt).where(
                    self.Receipt.message_id.in_(ids), self.Receipt.tenant_id == self.tenant_id,
                    self.Receipt.factory_id == self.factory_id,
                    self.Receipt.gateway_id == self.gateway_id)) if ids else 0)
                health_left = (db.scalar(select(text("count(*)")).select_from(self.Health).where(
                    self.Health.id.in_(health_ids), self.Health.tenant_id == self.tenant_id,
                    self.Health.gateway_id == self.gateway_id)) if health_ids else 0)
                snapshot_left = (db.scalar(select(text("count(*)")).select_from(self.Snapshot).where(
                    self.Snapshot.tenant_id == self.tenant_id,
                    self.Snapshot.machine_id.in_(self.machine_ids),
                    self.Snapshot.message_id.in_(ids))) if ids else 0)
            if left or receipts or health_left or snapshot_left:
                raise RuntimeError("disposable_cleanup_verification_failed")
            self.engine.dispose()
            return True
        except Exception as exc:
            try:
                self.engine.dispose()
            except Exception:
                pass
            message = _safe_exception_message(exc)
            if isinstance(exc, RuntimeError) and message is not None \
                    and message.startswith("disposable_cleanup_"):
                raise
            raise RuntimeError(f"disposable_cleanup_failed_{type(exc).__name__}") from None


def _disposable_pg_mode_enabled() -> bool:
    if os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1":
        return False
    try:
        from backend.scripts.disposable_pg_preflight import disposable_pg_environment_is_valid
        return disposable_pg_environment_is_valid()
    except Exception:
        return False


def _new_report(args) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "profile": "phase252_gateway_mqtt",
        "run_id": uuid.uuid4().hex[:16],
        "github_run_id": os.getenv("GITHUB_RUN_ID"),
        "github_run_attempt": os.getenv("GITHUB_RUN_ATTEMPT"),
        "tested_commit": args.tested_commit,
        "workload_started": False,
        "status": "running",
        "passed": False,
        "machine_count": 3,
        "configured_sample_interval_seconds": SAMPLE_INTERVAL_SECONDS,
        "steady_workload_duration_seconds": None,
        "broker_outage_seconds": None,
        "historical_seed_count": HISTORY_COUNT,
        "seeded_historical_count": 0,
        "history_seed_timing": None,
        "sampled_and_historical_disjoint": False,
        "historical_manifest_unique": False,
        "sender_lifecycle_healthy": False,
        "scenario_results": _blocked_scenarios("blocked"),
        "final_queue_measurements": {key: None for key in PHASE252_QUEUE_KEYS},
        "initial_witness_evidence": None,
        "initial_delivery_readiness": None,
        "forged_ack_probe_diagnostic": None,
        "phase_cohort_reconciliation": {
            "historical_backlog": None, "mqtt_comparison": None,
            "broker_recovery": None, "http_comparison": None,
        },
        "initial_queue_drain_evidence": None,
        "failure_time_queue_measurements": None,
        "failure_time_sender_health": None,
        "failure_time_consumer_state": None,
        "failure_time_paho_summary": None,
        "failure_time_retry_categories": None,
        "queue_after_source_stop": None,
        "queue_after_drain": None,
        "queue_after_graceful_shutdown": None,
        "sender_after_source_stop": None,
        "sender_after_graceful_shutdown": None,
        "gateway_shutdown_progress": None,
        "cleanup_attempted": False,
        "cleanup_succeeded": None,
        "scoped_cleanup_succeeded": False,
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }


def run(args, *, report: dict[str, Any] | None = None) -> dict[str, Any]:
    report = report if isinstance(report, dict) else _new_report(args)
    started = time.monotonic()
    runner_temp = Path(os.getenv("RUNNER_TEMP", "/tmp")).resolve()
    work = Path(args.workdir).resolve()
    if work == runner_temp or not work.is_relative_to(runner_temp):
        report.update({"status": "blocked", "passed": False,
            "failure_category": "workdir_outside_runner_temp",
            "failure_stage": "runner_initialization",
            "failed_conditions": ["workdir_outside_runner_temp"]})
        return report
    work.mkdir(parents=True, exist_ok=True, mode=0o700)
    work.chmod(0o700)
    control_dir: Path | None = None
    mqtt_values: dict[str, str] = {}
    api_process: subprocess.Popen | None = None
    api_client: _ApiClient | None = None
    gateway: MqttGatewayProcess | None = None
    http_gateway: MqttGatewayProcess | None = None
    current_sampler: _ProcessSampler | None = None
    sampler_mqtt: list[_ProcessSampler] = []
    sampler_http: _ProcessSampler | None = None
    http_sampler_samples: list[dict[str, float]] = []
    loop: asyncio.AbstractEventLoop | None = None
    loop_thread: threading.Thread | None = None
    simulator = None
    simulator_stop: asyncio.Event | None = None
    simulator_task: asyncio.Task | None = None
    store = None
    cleanup_guard = None
    cleanup_stage = "not_started"
    probe = None
    broker_stopped = False
    mqtt_stop_results: list[dict[str, Any]] = []
    http_stop_result: dict[str, Any] | None = None
    api_exit_code: int | None = None
    simulator_stopped = False
    cleanup_succeeded = False
    run_error: BaseException | None = None
    stage = "runner_initialization"
    report["_active_failure_stage"] = stage
    test_start_utc: datetime | None = None
    mqtt_sqlite = work / "gateway-mqtt.sqlite3"
    mqtt_manifest = work / "mqtt-live-source-manifest.jsonl"
    history_manifest = work / "mqtt-history-source-manifest.json"
    http_sqlite = work / "gateway-http.sqlite3"
    http_manifest = work / "http-live-source-manifest.jsonl"
    api_log = work / "api.log"
    diagnostics_path = Path(os.getenv("ERPSON_CLOUD_DIAGNOSTICS_FILE",
        str(work / "api-database-diagnostics.jsonl"))).resolve()
    api_pid_file = runner_temp / "phase252-api.pid"
    api_port = free_port()
    base_url = f"http://127.0.0.1:{api_port}"
    api_evidence_token = secrets.token_urlsafe(32)
    app_identity_token = "mqtt-runner-" + uuid.uuid4().hex
    initial_api_state: dict[str, Any] | None = None
    final_api_state: dict[str, Any] | None = None
    preflight_budget: dict[str, Any] | None = None
    run_ids: set[str] = set()
    known_probe_ids: set[str] = set()
    history_messages: list[dict[str, Any]] = []
    live_rows: list[dict[str, Any]] = []
    http_rows: list[dict[str, Any]] = []
    manual_snapshot_rows: list[dict[str, Any]] = []
    initial_live_ids: set[str] = set()
    mqtt_compare_ids: set[str] = set()
    http_compare_ids: set[str] = set()
    mqtt_compare_started = mqtt_compare_finished = 0.0
    mqtt_compare_start_utc = mqtt_compare_end_utc = None
    http_compare_started = http_compare_finished = 0.0
    http_compare_start_utc = http_compare_end_utc = None
    healthy_started = healthy_finished = 0.0
    healthy_start_utc = healthy_end_utc = None
    remote_latency_enabled = False
    remote_latency_control_dir: Path | None = None
    remote_latency_readiness_start_boundary: dict[str, Any] | None = None
    remote_latency_readiness_stop_boundary: dict[str, Any] | None = None
    remote_latency_readiness_api_timing_start: dict[str, Any] | None = None
    remote_latency_readiness_api_timing_end: dict[str, Any] | None = None
    remote_latency_readiness_capture_start_monotonic_ns: int | None = None
    remote_latency_readiness_capture_stop_monotonic_ns: int | None = None
    remote_latency_readiness_result: dict[str, Any] | None = None
    remote_latency_readiness_stage_trace: dict[str, Any] | None = None
    remote_latency_readiness_recovery_wait_seconds = 0.0
    remote_latency_readiness_recovery: dict[str, Any] = {
        "attempted": False, "wait_succeeded": None, "wait_seconds": 0.0,
        "capture_start_monotonic_ns": None, "capture_stop_monotonic_ns": None,
        "result": None,
    }
    remote_latency_readiness_health_samples: list[dict[str, Any]] = []
    remote_latency_readiness_queue_samples: list[dict[str, Any]] = []
    remote_latency_readiness_queue_sample_failures = 0
    remote_latency_start_boundary: dict[str, Any] | None = None
    remote_latency_stop_boundary: dict[str, Any] | None = None
    remote_latency_sustained_trace_reset: dict[str, Any] | None = None
    remote_latency_api_timing_start: dict[str, Any] | None = None
    remote_latency_api_timing_end: dict[str, Any] | None = None
    remote_latency_health_samples: list[dict[str, Any]] = []
    remote_latency_queue_samples: list[dict[str, Any]] = []
    remote_latency_queue_sample_failures = 0
    remote_latency_sustained_stage_trace: dict[str, Any] | None = None
    history_creation_started_utc: datetime | None = None
    history_creation_started_mono = 0.0
    history_enqueue_started: datetime | None = None
    history_enqueue_started_mono = history_enqueue_finished_mono = history_drain_finished_mono = 0.0
    outage_started_utc = outage_finished_utc = None
    outage_started_mono = outage_finished_mono = recovery_drain_finished_mono = 0.0
    outage_elapsed = recovery_elapsed = 0.0
    precommit_id = lost_ack_id = ""
    mqtt_snapshot: dict[str, Any] | None = None
    http_snapshot: dict[str, Any] | None = None
    mqtt_gateway_log = work / "gateway-mqtt.log"
    mqtt_shutdown_status_path = work / "gateway-mqtt-shutdown.json"
    http_gateway_log = work / "gateway-http.log"
    mqtt_gateway_build_fingerprint = ""
    http_gateway_build_fingerprint = ""
    gateway_direct_database_clients = 0
    mqtt_gateway_startup_offset = 0
    mqtt_restart_startup_offset = 0
    http_gateway_startup_offset = 0
    try:
        stage = "runner_imports"
        report["_active_failure_stage"] = stage
        from gateway.core import StoreAndForward
        from mqtt_protocol import topic_for

        stage = "environment_validation"
        report["_active_failure_stage"] = stage
        disposable_pg_mode = _disposable_pg_mode_enabled()
        protected_cloud_mode = os.getenv("ERPSON_CLOUD_GATEWAY_MQTT_E2E_ENABLED") == "1"
        if disposable_pg_mode == protected_cloud_mode:
            raise RuntimeError("phase252_execution_profile_invalid")
        remote_latency_mode = os.getenv(REMOTE_LATENCY_TEST_ENV, "0")
        if remote_latency_mode not in {"0", "1"}:
            raise RuntimeError("mqtt_remote_latency_profile_invalid")
        remote_latency_enabled = remote_latency_mode == "1"
        if remote_latency_enabled:
            if not disposable_pg_mode:
                raise RuntimeError("mqtt_remote_latency_requires_disposable_postgres")
            raw_control_dir = os.getenv(REMOTE_LATENCY_CONTROL_DIR_ENV, "").strip()
            remote_latency_control_dir = Path(raw_control_dir).resolve() if raw_control_dir else None
            if (remote_latency_control_dir is None
                    or remote_latency_control_dir == runner_temp
                    or not remote_latency_control_dir.is_relative_to(runner_temp)):
                raise RuntimeError("mqtt_remote_latency_control_dir_invalid")
            remote_latency_control_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            remote_latency_control_dir.chmod(0o700)
            if any((remote_latency_control_dir / name).exists()
                    for name in REMOTE_LATENCY_CONTROL_FILES.values()):
                raise RuntimeError("mqtt_remote_latency_control_files_preexist")
        mqtt_values = _mqtt_environment(runner_temp)
        control_dir = Path(mqtt_values["ERPSON_MQTT_TEST_FAULT_CONTROL_DIR"]).resolve()
        _reset_fault_control(control_dir, runner_temp)
        duration = int(os.getenv("PHASE252_STEADY_SECONDS", str(DEFAULT_DURATION_SECONDS)))
        outage_duration = int(os.getenv("PHASE252_BROKER_OUTAGE_SECONDS", str(DEFAULT_BROKER_OUTAGE_SECONDS)))
        if not 120 <= duration <= 600 or not 120 <= outage_duration <= 900:
            raise RuntimeError("mqtt_workload_duration_outside_fixed_bounds")
        gateway_token = os.getenv("GATEWAY_TOKEN", "")
        if (len(gateway_token) < 32 or "\n" in gateway_token or "\r" in gateway_token
                or gateway_token != os.getenv("ERPSON_CLOUD_TEST_GATEWAY_TOKEN", gateway_token)):
            raise RuntimeError("cloud_fixture_gateway_token_invalid")
        preflight_budget = _preflight_budget()
        # The guard verifies the exact existing CI fixture, limited cleanup role, RLS/grants,
        # recent-heartbeat exclusion, and snapshot backup before any telemetry is written.
        fixture_config = {"tenant_id": TENANT_ID, "factory_id": FACTORY_ID,
            "gateway_id": GATEWAY_ID,
            "machines": [{"machine_id": machine, "tags": []} for machine in MACHINES]}
        if disposable_pg_mode:
            cleanup_guard = _DisposablePostgresFixtureCleanup(
                fixture_config, gateway_token, "phase231_ci")
        else:
            from phase231_mac_benchmark import FixtureCleanup
            cleanup_guard = FixtureCleanup(fixture_config, gateway_token, "phase231_ci")
        test_start_utc = datetime.now(timezone.utc)

        stage = "opcua_simulator_startup"
        loop = asyncio.new_event_loop()
        def loop_main():
            asyncio.set_event_loop(loop)
            loop.run_forever()
        loop_thread = threading.Thread(target=loop_main, name="phase252-simulator-loop", daemon=True)
        loop_thread.start()
        future = asyncio.run_coroutine_threadsafe(start_simulator(MACHINES), loop)
        simulator, endpoint, simulator_stop, simulator_task = future.result(timeout=30)
        simulator_stop = simulator_stop
        simulator_task = simulator_task

        stage = "api_startup"
        api_env = _api_environment(mqtt_values, control_dir, runner_temp, work,
            api_port, api_evidence_token, app_identity_token)
        api_env.pop(REMOTE_LATENCY_TEST_ENV, None)
        api_env.pop(REMOTE_LATENCY_CONTROL_DIR_ENV, None)
        api_process = _start_api(api_env, api_port, api_log, runner_temp)
        api_client = _ApiClient(base_url, api_evidence_token)
        initial_api_state = api_client.wait_ready(process=api_process)
        api_client.start_session_monitor(interval_seconds=CONSUMER_HEALTH_SAMPLE_INTERVAL_SECONDS)
        preflight_passed = runner_temp / "cloud-preflight-passed"
        preflight_passed.touch(mode=0o600, exist_ok=True)
        preflight_passed.chmod(0o600)

        mqtt_gateway_build_fingerprint = hashlib.sha256((ROOT / "gateway/core.py").read_bytes()).hexdigest()
        gateway_config = _gateway_config(work, mqtt_sqlite, mqtt_manifest, transport="mqtt",
            endpoint=endpoint, base_url=base_url, mqtt=mqtt_values, gateway_token=gateway_token)
        gateway_env = dict(os.environ)
        # The Gateway process intentionally receives no database URL or Supabase credentials.
        for key in _GATEWAY_ENV_KEYS_TO_STRIP:
            gateway_env.pop(key, None)
        gateway_env.update({"APP_ENV": "cloud_test", "GATEWAY_TOKEN": gateway_token,
            "MQTT_USERNAME": mqtt_values["ERPSON_MQTT_GATEWAY_USERNAME"],
            "MQTT_PASSWORD": mqtt_values["ERPSON_MQTT_GATEWAY_PASSWORD"],
            "MQTT_TLS_CA": mqtt_values["MQTT_TLS_CA"],
            "MQTT_ACK_SECRET": mqtt_values["ERPSON_MQTT_ACK_SECRET"],
            "ERPSON_MQTT_ACK_SECRET": mqtt_values["ERPSON_MQTT_ACK_SECRET"],
            "RUNNER_TEMP": str(runner_temp)})
        if not _gateway_database_isolation_proven(gateway_config, gateway_env):
            raise RuntimeError("mqtt_gateway_database_client_isolation_unverified")
        gateway_direct_database_clients = 0
        if remote_latency_enabled:
            if remote_latency_control_dir is None:
                raise RuntimeError("mqtt_remote_latency_control_dir_invalid")
            remote_latency_readiness_api_timing_start = _remote_latency_api_timing_sample(
                api_client.latest_consumer_diagnostic())
            # Enable the disposable transaction delay before the production Gateway starts
            # polling. This covers the cold initial source/ACK flow and its 20-second readiness gate.
            remote_latency_readiness_start_boundary = _request_remote_latency_boundary(
                "readiness_start", remote_latency_control_dir)
        stage = "mqtt_gateway_startup"
        mqtt_gateway_startup_offset = mqtt_gateway_log.stat().st_size if mqtt_gateway_log.exists() else 0
        gateway = MqttGatewayProcess(config_path=gateway_config, log_path=mqtt_gateway_log,
            workdir=work, env=gateway_env)
        gateway.start()
        report["workload_started"] = True
        current_sampler = _start_sampler(gateway.process)
        if current_sampler:
            sampler_mqtt.append(current_sampler)
        store = StoreAndForward(str(mqtt_sqlite), audit_enabled=True)

        # The initial sample from each machine is delivered with no history backlog and is
        # retained as the distinct backlog-free latency population.
        initial_rows: list[dict[str, Any]] = []
        stage = "initial_source_read"
        def have_initial_sources() -> bool:
            _ids, rows = _read_manifest(mqtt_manifest)
            chosen = {}
            for row in rows:
                chosen.setdefault(row["machine_id"], row)
            if set(chosen) == set(MACHINES):
                initial_rows[:] = list(chosen.values())
                return True
            return False
        if not _wait_for(have_initial_sources, 45, 0.25):
            raise TimeoutError("mqtt_initial_source_read_timeout")
        initial_live_ids = {row["message_id"] for row in initial_rows}
        stage = "initial_application_ack"
        if not _wait_for(lambda: initial_live_ids <= sqlite_mqtt_snapshot(mqtt_sqlite)["acknowledged_ids"], 45, 0.5):
            raise TimeoutError("mqtt_backlog_free_initial_ack_timeout")
        initial_sqlite_snapshot = sqlite_mqtt_snapshot(mqtt_sqlite)
        sqlite_app_ack_ids = initial_sqlite_snapshot.get("application_ack_ids", set())
        sqlite_acknowledged_ids = initial_sqlite_snapshot.get("acknowledged_ids", set())
        outbound_ids = initial_sqlite_snapshot.get("outbound_ids", set())
        initial_api_evidence = api_client.query_evidence(initial_live_ids)
        persisted_initial_ids, receipt_initial_ids, duplicate_initial_telemetry, duplicate_initial_receipts =             _api_records_to_sets(initial_live_ids, initial_api_evidence)
        initial_witness_evidence = {
            "witness_count": len(initial_live_ids),
            "gateway_application_ack_count": len(initial_live_ids & sqlite_app_ack_ids),
            "sqlite_acknowledged_count": len(initial_live_ids & sqlite_acknowledged_ids),
            "persisted_telemetry_count": len(persisted_initial_ids),
            "persisted_receipt_count": len(receipt_initial_ids),
            "outbound_pending_count": len(initial_live_ids & outbound_ids),
            "duplicate_telemetry_rows": duplicate_initial_telemetry,
            "duplicate_receipt_rows": duplicate_initial_receipts,
            "all_gateway_application_acked": initial_live_ids <= sqlite_app_ack_ids,
            "all_sqlite_acknowledged": initial_live_ids <= sqlite_acknowledged_ids,
            "all_persisted": initial_live_ids <= persisted_initial_ids,
            "all_receipts_present": initial_live_ids <= receipt_initial_ids,
            "witness_id_set_sha256": _sha256("\n".join(sorted(initial_live_ids))),
        }
        report["initial_witness_evidence"] = initial_witness_evidence
        if not all(initial_witness_evidence[key] is True for key in (
                "all_gateway_application_acked", "all_sqlite_acknowledged",
                "all_persisted", "all_receipts_present")) or (
                duplicate_initial_telemetry != 0 or duplicate_initial_receipts != 0):
            raise RuntimeError("mqtt_initial_witness_persistence_incomplete")

        stage = "initial_delivery_readiness"
        # The preceding witness query independently proves every initial ID's signed
        # application ACK and persisted telemetry/receipt before this live-flow gate starts.
        initial_ack_count = len(initial_live_ids)
        initial_witnesses_verified = all(initial_witness_evidence.get(key) is True for key in (
            "all_gateway_application_acked", "all_sqlite_acknowledged",
            "all_persisted", "all_receipts_present"))
        delay_probe_enabled = _initial_drain_delay_test_enabled()

        def capture_readiness_window() -> dict[str, Any]:
            try:
                return _capture_initial_delivery_readiness(
                    mqtt_sqlite, timeout=INITIAL_READINESS_TIMEOUT_SECONDS,
                    initial_source_count=len(initial_live_ids),
                    initial_application_ack_count=initial_ack_count,
                    initial_witnesses_verified=initial_witnesses_verified,
                    gateway_log_path=mqtt_gateway_log, gateway_log_offset=mqtt_gateway_startup_offset,
                    gateway_process=gateway.process,
                    api_client=api_client, poll_interval=INITIAL_READINESS_SAMPLE_INTERVAL_SECONDS)
            except Exception as diagnostic_exc:
                # Diagnostics are acceptance evidence, not optional decoration. Never fall back
                # to an instantaneous-zero queue predicate when the evidence path is unavailable.
                return {
                    "readiness_passed": False, "timed_out": True,
                    "classification": "diagnostics_unavailable_or_stale",
                    "reason_codes": ["readiness_diagnostics_collection_failed"],
                    "initial_witnesses_verified": initial_witnesses_verified,
                    "timeout_seconds": INITIAL_READINESS_TIMEOUT_SECONDS,
                    "waited_seconds": None, "sample_count": 0, "samples": [],
                    "progress_window_count": 0, "progress_windows": [],
                    "source_delta": None, "application_ack_delta": None,
                    "net_backlog_growth": None, "source_rate_per_second": None,
                    "application_ack_rate_per_second": None,
                    "initial_live_inflight": None, "final_live_inflight": None,
                    "peak_pending": None, "peak_live_pending": None,
                    "max_live_pending_bound": _initial_readiness_bounds()["max_live_pending"],
                    "peak_oldest_live_pending_age_seconds": None,
                    "diagnostic_collection_complete": False,
                    "diagnostic_collection_error_class": type(diagnostic_exc).__name__,
                    "failure_time_queue_measurements": None,
                    "failure_time_sender_progress": None,
                    "failure_time_consumer_state": None,
                    "failure_time_paho_summary": None,
                    "paho_failure_summary": None,
                    "delay_probe": None,
                }

        if remote_latency_enabled:
            remote_latency_readiness_capture_start_monotonic_ns = time.monotonic_ns()
        readiness_candidate = capture_readiness_window()
        if remote_latency_enabled:
            remote_latency_readiness_capture_stop_monotonic_ns = time.monotonic_ns()
            remote_latency_readiness_result = readiness_candidate
            remote_latency_readiness_stage_trace = readiness_candidate.get("synthetic_ack_stage_trace")
            remote_latency_readiness_api_timing_end = _remote_latency_api_timing_sample(
                api_client.latest_consumer_diagnostic() if api_client is not None else None)
            readiness_queue_keys = set(PHASE252_QUEUE_KEYS) | {
                "eligible_pending", "eligible_live", "eligible_history", "lease_owned",
                "active_leases", "expired_leases", "oldest_pending_age_seconds",
                "oldest_live_pending_age_seconds", "live_source_count",
                "live_application_ack_count", "live_publish_attempt_count",
                "live_broker_puback_count", "live_inflight_count",
            }
            for sample in readiness_candidate.get("samples", []):
                if not isinstance(sample, dict):
                    continue
                sample_ns = sample.get("sampled_monotonic_ns")
                queue = sample.get("queue")
                if type(sample_ns) is int and sample_ns >= 0 and isinstance(queue, dict):
                    remote_latency_readiness_queue_samples.append({
                        "sampled_monotonic_ns": sample_ns,
                        **{key: queue.get(key) for key in readiness_queue_keys},
                    })
                consumer = sample.get("consumer")
                if isinstance(consumer, dict):
                    health = _remote_latency_api_health_sample(consumer)
                    health.update({
                        "observed_monotonic_ns": sample_ns if type(sample_ns) is int else None,
                        "api_process_alive": bool(api_process is not None and api_process.poll() is None),
                        "gateway_process_alive": sample.get("gateway_process_alive") is True,
                    })
                    remote_latency_readiness_health_samples.append(health)
            if remote_latency_control_dir is None:
                raise RuntimeError("mqtt_remote_latency_control_dir_invalid")
            remote_latency_readiness_stop_boundary = _request_remote_latency_boundary(
                "readiness_stop", remote_latency_control_dir)

        initial_delivery_readiness = readiness_candidate
        if remote_latency_enabled:
            report["remote_latency_readiness_recovery"] = remote_latency_readiness_recovery
        if (remote_latency_enabled
                and readiness_candidate.get("readiness_passed") is not True):
            # Preserve the first, under-latency gate as independent evidence. Turn off the
            # trigger at readiness_stop, wait a bounded interval for the 5-second live-age
            # guard to recover, then capture the original 20-second gate again. Both the wait
            # result and second capture are mandatory before acceptance can proceed.
            def recovered_from_remote_latency() -> bool:
                try:
                    queue = sqlite_mqtt_queue_state(
                        mqtt_sqlite, include_audit_counts=False, timeout_seconds=0.25)
                except Exception:
                    return False
                return _remote_latency_queue_recovered(queue)
            remote_latency_readiness_recovery = _capture_remote_latency_readiness_recovery(
                readiness_candidate, capture_readiness_window=capture_readiness_window,
                recovered_from_remote_latency=recovered_from_remote_latency)
            remote_latency_readiness_recovery_wait_seconds = remote_latency_readiness_recovery[
                "wait_seconds"]
            initial_delivery_readiness = remote_latency_readiness_recovery["result"]
            report["initial_delivery_readiness"] = initial_delivery_readiness
            report["remote_latency_readiness_recovery"] = remote_latency_readiness_recovery
            if _remote_latency_readiness_recovery_failed(remote_latency_readiness_recovery):
                stage = "initial_delivery_readiness"
                report["failure_time_queue_measurements"] = initial_delivery_readiness.get(
                    "failure_time_queue_measurements")
                report["failure_time_sender_health"] = initial_delivery_readiness.get(
                    "failure_time_sender_progress")
                report["failure_time_consumer_state"] = initial_delivery_readiness.get(
                    "failure_time_consumer_state")
                report["failure_time_paho_summary"] = initial_delivery_readiness.get(
                    "failure_time_paho_summary")
                failure_queue = report.get("failure_time_queue_measurements")
                report["failure_time_retry_categories"] = (failure_queue.get("retry_categories")
                    if isinstance(failure_queue, dict) else None)
                raise TimeoutError("mqtt_initial_delivery_readiness_timeout")

        delay_probe_evidence: dict[str, Any] = {"samples": []}
        if delay_probe_enabled:
            # Run the deliberate 4.5-second delay after the readiness window. This keeps
            # injected fault time out of the independent five-second live-age acceptance
            # guard while still sampling a real bounded queue during the fault itself.
            if initial_delivery_readiness.get("readiness_passed") is True:
                stage = "initial_drain_delay_probe"
            _write_fault_plan(control_dir, {
                "delay_before_persist_next": True,
                "delay_before_persist_ms": INITIAL_DRAIN_DELAY_TEST_MS,
                "delay_before_persist_count": INITIAL_DRAIN_DELAY_TEST_COUNT,
            })
            delay_probe_evidence["samples"] = _capture_initial_drain_delay_samples(
                mqtt_sqlite, control_dir, api_client,
                timeout_seconds=INITIAL_DRAIN_DELAY_TEST_MS / 1000
                    + SAMPLE_INTERVAL_SECONDS * 4 + 1,
                poll_interval=INITIAL_READINESS_SAMPLE_INTERVAL_SECONDS)
        initial_delivery_readiness["delay_probe"] = _initial_drain_delay_probe(
            control_dir, delay_probe_evidence, enabled=delay_probe_enabled,
            requested_delay_ms=INITIAL_DRAIN_DELAY_TEST_MS,
            requested_delay_count=INITIAL_DRAIN_DELAY_TEST_COUNT)
        report["initial_delivery_readiness"] = initial_delivery_readiness
        if remote_latency_enabled:
            report["remote_latency_readiness_recovery"] = remote_latency_readiness_recovery
        if initial_delivery_readiness.get("readiness_passed") is not True:
            stage = "initial_delivery_readiness"
            report["failure_time_queue_measurements"] = initial_delivery_readiness.get(
                "failure_time_queue_measurements")
            report["failure_time_sender_health"] = initial_delivery_readiness.get(
                "failure_time_sender_progress")
            report["failure_time_consumer_state"] = initial_delivery_readiness.get(
                "failure_time_consumer_state")
            report["failure_time_paho_summary"] = initial_delivery_readiness.get(
                "failure_time_paho_summary")
            failure_queue = report.get("failure_time_queue_measurements")
            report["failure_time_retry_categories"] = (failure_queue.get("retry_categories")
                if isinstance(failure_queue, dict) else None)
            raise TimeoutError("mqtt_initial_delivery_readiness_timeout")
        if (delay_probe_enabled
                and initial_delivery_readiness["delay_probe"].get("passed") is not True):
            stage = "initial_drain_delay_probe"
            raise RuntimeError("mqtt_initial_drain_delay_not_observed")

        stage = "historical_seed"
        history_creation_started_utc = datetime.now(timezone.utc)
        history_creation_started_mono = time.monotonic()
        history_messages = _history_rows()
        _write_history_manifest(history_manifest, history_messages)
        history_ids, history_manifest_rows = _read_history_manifest(history_manifest, history_messages)
        history_creation_finished_utc = datetime.now(timezone.utc)
        history_creation_finished_mono = time.monotonic()
        report["history_seed_timing"] = {
            "record_creation_started_at_utc": history_creation_started_utc.isoformat(),
            "record_creation_finished_at_utc": history_creation_finished_utc.isoformat(),
            "record_creation_elapsed_seconds": round(
                history_creation_finished_mono - history_creation_started_mono, 3),
            "record_count": len(history_ids),
            "sqlite_enqueue_started_at_utc": None,
            "sqlite_enqueue_finished_at_utc": None,
            "sqlite_enqueue_elapsed_seconds": None,
            "reconciliation_wait_started_at_utc": None,
            "reconciliation_wait_started_after_record_creation_start_seconds": None,
            "reconciliation_wait_started_after_record_creation_finish_seconds": None,
            "reconciliation_wait_started_after_sqlite_enqueue_start_seconds": None,
            "reconciliation_wait_started_after_sqlite_enqueue_finish_seconds": None,
            "last_durable_ack_commit_at_utc": None,
            "last_durable_ack_commit_after_record_creation_start_seconds": None,
            "last_durable_ack_commit_after_record_creation_finish_seconds": None,
            "last_durable_ack_commit_after_sqlite_enqueue_start_seconds": None,
            "last_durable_ack_commit_after_sqlite_enqueue_finish_seconds": None,
            "application_ack_ids_observed_at_utc": None,
            "independent_reconciliation_finished_at_utc": None,
        }
        if history_ids & initial_live_ids:
            raise RuntimeError("history_and_live_source_ids_overlap")
        report["historical_manifest_unique"] = len(history_ids) == HISTORY_COUNT
        precommit_id = history_messages[0]["message_id"]
        lost_ack_id = history_messages[1]["message_id"]
        _write_fault_plan(control_dir, {
            "hold_before_persist_sha256": _sha256(precommit_id),
            "publish_forged_ack_for_hold": True,
            "drop_application_ack_sha256": _sha256(lost_ack_id),
        })
        history_enqueue_started = datetime.now(timezone.utc)
        history_enqueue_started_mono = time.monotonic()
        enqueued: set[str] = set()
        for item in history_messages:
            enqueued.add(store.enqueue(item))
        store.close()
        store = None
        history_enqueue_finished_utc = datetime.now(timezone.utc)
        history_enqueue_finished_mono = time.monotonic()
        report["history_seed_timing"].update({
            "sqlite_enqueue_started_at_utc": history_enqueue_started.isoformat(),
            "sqlite_enqueue_finished_at_utc": history_enqueue_finished_utc.isoformat(),
            "sqlite_enqueue_elapsed_seconds": round(
                history_enqueue_finished_mono - history_enqueue_started_mono, 3),
        })
        if enqueued != history_ids or len(enqueued) != HISTORY_COUNT:
            raise RuntimeError("historical_durable_enqueue_set_mismatch")
        report["seeded_historical_count"] = len(enqueued)
        report["historical_seed_count"] = len(enqueued)

        # The pre-commit hold keeps all deliveries of one ID in the API worker until released.
        # Broker PUBACK must be visible while the DB remains empty and the Gateway outbox row lives.
        stage = "precommit_probe"
        hold_path = control_dir / "persist-hold-entered.json"
        if not _wait_for(lambda: hold_path.is_file(), 35, 0.1):
            raise TimeoutError("mqtt_precommit_hold_not_observed")
        hold_record = _evidence_file(hold_path)
        if not isinstance(hold_record, dict) or hold_record.get("message_id_sha256") != _sha256(precommit_id):
            raise RuntimeError("mqtt_precommit_hold_target_mismatch")
        forged_probe = _wait_for_forged_ack_probe_evidence(
            control_dir, _sha256(precommit_id))
        report["forged_ack_probe_diagnostic"] = forged_probe
        if forged_probe["status"] == "timeout":
            raise TimeoutError("mqtt_forged_ack_probe_publish_timeout")
        if forged_probe["status"] == "failed":
            raise RuntimeError("mqtt_forged_ack_probe_publish_failed")
        if forged_probe["status"] != "passed":
            raise RuntimeError("mqtt_forged_ack_probe_not_published")
        # The forged-ACK probe's PUBACK is separate transport evidence. Poll the telemetry
        # row independently so the pre-commit gate does not race Gateway-side PUBACK auditing.
        hold_sqlite, precommit_probe = _wait_for_precommit_puback_evidence(
            mqtt_sqlite, precommit_id)
        report["precommit_probe_diagnostic"] = precommit_probe
        hold_events = _ordered_mqtt_events(hold_sqlite)
        hold_db = api_client.query_evidence({precommit_id})
        hold_record_db = _api_evidence_record(hold_db, precommit_id)
        # Keep each sanitized assertion reason distinct: when a pre-commit invariant fails,
        # an operator can identify the broken edge without access to raw IDs or hosted logs.
        if not hold_sqlite.get("outbound"):
            raise RuntimeError("mqtt_precommit_outbox_pending_not_preserved")
        if not _ordered_events(hold_events, ("mqtt_publish_started", "mqtt_broker_puback")):
            raise RuntimeError("mqtt_precommit_publish_puback_order_unverified")
        if _count_event(hold_events, "mqtt_application_ack_received") != 0:
            raise RuntimeError("mqtt_precommit_application_ack_before_commit")
        if _count_event(hold_events, "valid_ack_received") != 0:
            raise RuntimeError("mqtt_precommit_valid_ack_before_commit")
        if _count_event(hold_events, "sqlite_ack_commit_complete") != 0:
            raise RuntimeError("mqtt_precommit_sqlite_ack_before_commit")
        if hold_record_db["telemetry_rows"] != 0:
            raise RuntimeError("mqtt_precommit_database_recorded_before_release")
        if hold_record_db["receipt_rows"] != 0:
            raise RuntimeError("mqtt_precommit_receipt_recorded_before_release")
        time.sleep(0.2)
        still_held = sqlite_mqtt_message_evidence(mqtt_sqlite, precommit_id)
        if not still_held.get("outbound"):
            raise RuntimeError("mqtt_forged_ack_removed_pending_outbox")
        report["puback_without_commit_kept_sqlite_pending"] = True
        report["forged_ack_rejected"] = True
        stage = "precommit_ack_release"
        (control_dir / "release-persist-hold").touch(mode=0o600)
        if not _wait_for(lambda: not sqlite_mqtt_message_evidence(
                mqtt_sqlite, precommit_id).get("outbound"), 75, 0.25):
            raise TimeoutError("mqtt_precommit_release_ack_timeout")
        precommit_done = sqlite_mqtt_message_evidence(mqtt_sqlite, precommit_id)
        precommit_events = _ordered_mqtt_events(precommit_done)
        precommit_db = api_client.query_evidence({precommit_id})
        precommit_record_db = _api_evidence_record(precommit_db, precommit_id)
        if (precommit_done.get("outbound")
                or not _ordered_events(precommit_events, ("mqtt_publish_started", "mqtt_broker_puback",
                    "mqtt_database_commit_confirmed", "mqtt_application_ack_received",
                    "valid_ack_received", "sqlite_ack_commit_complete"))
                or precommit_record_db["telemetry_rows"] != 1
                or precommit_record_db["receipt_rows"] != 1):
            raise RuntimeError("mqtt_valid_ack_database_commit_order_unverified")

        # One post-commit ACK omission is measured before the same stable ID is retried.
        stage = "lost_ack_retry"
        dropped_path = control_dir / "application-ack-dropped.json"
        if not _wait_for(lambda: dropped_path.is_file(), 75, 0.1):
            raise TimeoutError("mqtt_postcommit_ack_drop_not_observed")
        dropped = _evidence_file(dropped_path)
        if (not isinstance(dropped, dict) or dropped.get("message_id_sha256") != _sha256(lost_ack_id)
                or dropped.get("after_database_commit") is not True):
            raise RuntimeError("mqtt_postcommit_fault_target_mismatch")
        dropped_sqlite = sqlite_mqtt_message_evidence(mqtt_sqlite, lost_ack_id)
        dropped_events = _ordered_mqtt_events(dropped_sqlite)
        dropped_db = api_client.query_evidence({lost_ack_id})
        dropped_record_db = _api_evidence_record(dropped_db, lost_ack_id)
        if (not dropped_sqlite.get("outbound")
                or dropped_record_db["telemetry_rows"] != 1 or dropped_record_db["receipt_rows"] != 1
                or _count_event(dropped_events, "mqtt_application_ack_received") != 0
                or _count_event(dropped_events, "sqlite_ack_commit_complete") != 0):
            raise RuntimeError("mqtt_commit_without_application_ack_pending_not_proven")
        report["commit_without_application_ack_kept_sqlite_pending"] = True
        if not _wait_for(lambda: not sqlite_mqtt_message_evidence(
                mqtt_sqlite, lost_ack_id).get("outbound"), 75, 0.25):
            raise TimeoutError("mqtt_lost_ack_same_id_retry_timeout")
        lost_sqlite = sqlite_mqtt_message_evidence(mqtt_sqlite, lost_ack_id)
        lost_events = _ordered_mqtt_events(lost_sqlite)
        lost_db = api_client.query_evidence({lost_ack_id})
        lost_record_db = _api_evidence_record(lost_db, lost_ack_id)
        report["same_id_retry_after_withheld_ack"] = (
            _count_event(lost_events, "mqtt_publish_started") >= 2
            and _count_event(lost_events, "duplicate_ack") >= 1
            and lost_record_db["telemetry_rows"] == 1 and lost_record_db["receipt_rows"] == 1)
        names = lost_events
        names_before = names.index("mqtt_application_ack_received") if "mqtt_application_ack_received" in names else -1
        local_commit_at = names.index("sqlite_ack_commit_complete") if "sqlite_ack_commit_complete" in names else -1
        report["delete_only_after_valid_application_ack"] = (
            bool(report["same_id_retry_after_withheld_ack"])
            and names_before >= 0 and local_commit_at > names_before
            and _ordered_events(names, ("mqtt_publish_started", "mqtt_broker_puback",
                "mqtt_database_commit_confirmed", "mqtt_application_ack_received",
                "valid_ack_received", "sqlite_ack_commit_complete")))
        report["duplicate_delivery_idempotent"] = (
            lost_record_db["telemetry_rows"] == 1 and lost_record_db["receipt_rows"] == 1
            and _count_event(lost_events, "duplicate_ack") >= 1)

        # Required healthy MQTT window: source polling continues for at least 120 seconds.
        # The opt-in disposable-only profile enables a per-transaction PostgreSQL trigger for
        # the separately bounded readiness and sustained windows; no production or Supabase
        # setting is changed, and the regular acceptance profile remains unmodified.
        stage = "steady_workload_window"
        if remote_latency_enabled:
            if remote_latency_control_dir is None:
                raise RuntimeError("mqtt_remote_latency_control_dir_invalid")
            if api_client is None:
                raise RuntimeError("api_synthetic_ack_trace_reset_unavailable")
            remote_latency_sustained_trace_reset = api_client.reset_synthetic_ack_stage_trace()
            remote_latency_api_timing_start = _remote_latency_api_timing_sample(
                api_client.latest_consumer_diagnostic())
            remote_latency_start_boundary = _request_remote_latency_boundary(
                "start", remote_latency_control_dir)
        healthy_started = time.monotonic()
        healthy_start_utc = datetime.now(timezone.utc)
        deadline = healthy_started + duration
        next_queue_sample = healthy_started
        next_health_sample = healthy_started
        while time.monotonic() < deadline:
            if gateway.process is None or gateway.process.poll() is not None:
                raise RuntimeError("mqtt_gateway_exited_during_steady_window")
            now = time.monotonic()
            if remote_latency_enabled and now >= next_health_sample:
                health = _remote_latency_api_health_sample(
                    api_client.latest_consumer_diagnostic() if api_client is not None else None)
                health.update({
                    "observed_monotonic_ns": time.monotonic_ns(),
                    "api_process_alive": bool(api_process is not None and api_process.poll() is None),
                    "gateway_process_alive": bool(gateway.process is not None
                        and gateway.process.poll() is None),
                })
                remote_latency_health_samples.append(health)
                if len(remote_latency_health_samples) > 32:
                    del remote_latency_health_samples[:-32]
                next_health_sample += 5.0
                if next_health_sample <= now:
                    next_health_sample = now + 5.0
            if remote_latency_enabled and now >= next_queue_sample:
                queue_sample = sqlite_mqtt_queue_state(
                    mqtt_sqlite, include_audit_counts=False, timeout_seconds=0.25)
                if isinstance(queue_sample, dict):
                    queue_keys = set(PHASE252_QUEUE_KEYS) | {"eligible_pending", "eligible_live",
                        "eligible_history", "lease_owned", "active_leases", "expired_leases",
                        "oldest_pending_age_seconds", "oldest_live_pending_age_seconds"}
                    remote_latency_queue_samples.append({
                        "sampled_monotonic_ns": time.monotonic_ns(),
                        **{key: queue_sample.get(key) for key in queue_keys},
                    })
                else:
                    remote_latency_queue_sample_failures += 1
                next_queue_sample += 1.0
                if next_queue_sample <= now:
                    next_queue_sample = now + 1.0
            time.sleep(min(1.0, max(0.05, deadline - time.monotonic())))
        healthy_finished = time.monotonic()
        healthy_end_utc = datetime.now(timezone.utc)
        if remote_latency_enabled:
            end_health = api_client.latest_consumer_diagnostic() if api_client is not None else None
            remote_latency_api_timing_end = _remote_latency_api_timing_sample(end_health)
            health = _remote_latency_api_health_sample(end_health)
            health.update({
                "observed_monotonic_ns": time.monotonic_ns(),
                "api_process_alive": bool(api_process is not None and api_process.poll() is None),
                "gateway_process_alive": bool(gateway.process is not None
                    and gateway.process.poll() is None),
            })
            remote_latency_health_samples.append(health)
            if len(remote_latency_health_samples) > 32:
                del remote_latency_health_samples[:-32]
            if remote_latency_control_dir is None:
                raise RuntimeError("mqtt_remote_latency_control_dir_invalid")
            remote_latency_stop_boundary = _request_remote_latency_boundary(
                "stop", remote_latency_control_dir)
        report["steady_workload_duration_seconds"] = round(healthy_finished - healthy_started, 3)
        report["scenario_results"]["normal_120s"] = {
            "status": "passed" if report["steady_workload_duration_seconds"] >= 120 else "failed",
            "duration_seconds": report["steady_workload_duration_seconds"],
        }
        stage = "historical_backlog_drain"
        interim_ids, interim_rows = _read_manifest(mqtt_manifest)
        during_history = {row["message_id"] for row in interim_rows
            if (_parse_time(row.get("source_read_at")) is not None
                and history_enqueue_started <= _parse_time(row.get("source_read_at")) <= healthy_end_utc)}
        if not during_history:
            raise RuntimeError("mqtt_live_sampling_did_not_overlap_history")
        stage = "historical_backlog_drain"
        # Live polling remains active, so reconcile the closed offline-history ID cohort
        # rather than accepting a transient global zero between OPC UA poll batches.
        history_reconciliation_call_started_utc = datetime.now(timezone.utc)
        history_reconciliation_call_started_mono = time.monotonic()
        seed_timing = report.get("history_seed_timing")
        if isinstance(seed_timing, dict):
            seed_timing.update({
                "reconciliation_wait_started_at_utc": history_reconciliation_call_started_utc.isoformat(),
                "reconciliation_wait_started_after_record_creation_start_seconds": round(
                    history_reconciliation_call_started_mono - history_creation_started_mono, 3),
                "reconciliation_wait_started_after_record_creation_finish_seconds": round(
                    history_reconciliation_call_started_mono - history_creation_finished_mono, 3),
                "reconciliation_wait_started_after_sqlite_enqueue_start_seconds": round(
                    history_reconciliation_call_started_mono - history_enqueue_started_mono, 3),
                "reconciliation_wait_started_after_sqlite_enqueue_finish_seconds": round(
                    history_reconciliation_call_started_mono - history_enqueue_finished_mono, 3),
            })
        history_reconciliation = _wait_id_cohort_reconciled(
            mqtt_sqlite, api_client, history_ids,
            timeout=HISTORICAL_BACKLOG_DRAIN_TIMEOUT_SECONDS,
            require_source_read=False, evidence_batch_size=EVIDENCE_MAX_BATCH_SIZE)
        report["phase_cohort_reconciliation"]["historical_backlog"] = history_reconciliation
        history_timing = history_reconciliation.get("timing")
        history_timing = history_timing if isinstance(history_timing, dict) else {}
        seed_timing = report.get("history_seed_timing")
        if isinstance(seed_timing, dict):
            wait_after_creation_start = (
                history_reconciliation_call_started_mono - history_creation_started_mono)
            wait_after_creation_finish = (
                history_reconciliation_call_started_mono - history_creation_finished_mono)
            wait_after_enqueue_start = (
                history_reconciliation_call_started_mono - history_enqueue_started_mono)
            wait_after_enqueue_finish = (
                history_reconciliation_call_started_mono - history_enqueue_finished_mono)
            commit_offset_ms = history_timing.get("last_durable_ack_commit_offset_ms")
            commit_offset_seconds = (float(commit_offset_ms) / 1000
                if isinstance(commit_offset_ms, (int, float))
                and not isinstance(commit_offset_ms, bool) and math.isfinite(commit_offset_ms) else None)
            seed_timing.update({
                "reconciliation_wait_started_at_utc": history_timing.get("reconciliation_started_at_utc"),
                "reconciliation_wait_started_after_record_creation_start_seconds": round(
                    wait_after_creation_start, 3),
                "reconciliation_wait_started_after_record_creation_finish_seconds": round(
                    wait_after_creation_finish, 3),
                "reconciliation_wait_started_after_sqlite_enqueue_start_seconds": round(
                    wait_after_enqueue_start, 3),
                "reconciliation_wait_started_after_sqlite_enqueue_finish_seconds": round(
                    wait_after_enqueue_finish, 3),
                "last_durable_ack_commit_at_utc": history_timing.get("last_durable_ack_commit_at_utc"),
                "last_durable_ack_commit_after_record_creation_start_seconds": (
                    round(wait_after_creation_start + commit_offset_seconds, 3)
                    if commit_offset_seconds is not None else None),
                "last_durable_ack_commit_after_record_creation_finish_seconds": (
                    round(wait_after_creation_finish + commit_offset_seconds, 3)
                    if commit_offset_seconds is not None else None),
                "last_durable_ack_commit_after_sqlite_enqueue_start_seconds": (
                    round(wait_after_enqueue_start + commit_offset_seconds, 3)
                    if commit_offset_seconds is not None else None),
                "last_durable_ack_commit_after_sqlite_enqueue_finish_seconds": (
                    round(wait_after_enqueue_finish + commit_offset_seconds, 3)
                    if commit_offset_seconds is not None else None),
                "application_ack_ids_observed_at_utc": history_timing.get("application_ack_ids_observed_at_utc"),
                "independent_reconciliation_finished_at_utc": history_timing.get("reconciliation_finished_at_utc"),
            })
        if history_reconciliation.get("passed") is not True:
            raise TimeoutError("mqtt_history_backlog_drain_timeout")
        history_drain_finished_mono = time.monotonic()
        # The distinct steady-state comparison is measured only after historical backlog drains.
        stage = "mqtt_comparison_window"
        mqtt_compare_start_utc = datetime.now(timezone.utc)
        mqtt_compare_started = time.monotonic()
        mqtt_compare_deadline = mqtt_compare_started + duration
        while time.monotonic() < mqtt_compare_deadline:
            if gateway.process is None or gateway.process.poll() is not None:
                raise RuntimeError("mqtt_gateway_exited_during_comparison_window")
            time.sleep(min(1.0, max(0.05, mqtt_compare_deadline - time.monotonic())))
        mqtt_compare_finished = time.monotonic()
        mqtt_compare_end_utc = datetime.now(timezone.utc)
        mqtt_compare_ids = _source_rows_in_window(interim_rows, mqtt_compare_start_utc, mqtt_compare_end_utc)
        # Re-read at the end to include samples written after the previous manifest read.
        _all_live_ids, live_rows = _read_manifest(mqtt_manifest)
        mqtt_compare_ids = _source_rows_in_window(live_rows, mqtt_compare_start_utc, mqtt_compare_end_utc)
        # Reconcile every exact live source ID sampled in the MQTT comparison window.
        # The separate 180-second deadline remains unchanged; current-period live work may
        # still be queued until the later source-stopped strict-empty checkpoint.
        if not mqtt_compare_ids:
            raise RuntimeError("mqtt_equivalent_steady_window_source_missing")
        comparison_reconciliation = _wait_id_cohort_reconciled(
            mqtt_sqlite, api_client, mqtt_compare_ids,
            timeout=MQTT_COMPARISON_DRAIN_TIMEOUT_SECONDS,
            require_source_read=True)
        report["phase_cohort_reconciliation"]["mqtt_comparison"] = comparison_reconciliation
        if comparison_reconciliation.get("passed") is not True:
            raise RuntimeError("mqtt_equivalent_steady_window_unreconciled")

        # Broker outage is a planned transport failure; live OPC UA sampling continues locally.
        stage = "broker_interruption"
        container = mqtt_values["ERPSON_MQTT_TEST_CONTAINER"]
        outage_started_utc = datetime.now(timezone.utc)
        outage_started_mono = time.monotonic()
        broker_stopped = True
        subprocess.run(["docker", "stop", "--time", "10", container], check=True,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        manifest_count_before = len(_read_manifest(mqtt_manifest)[0])
        time.sleep(outage_duration)
        manifest_count_after = len(_read_manifest(mqtt_manifest)[0])
        report["outage_sampling_continued"] = manifest_count_after > manifest_count_before
        outage_live_ids_before_restart = {row["message_id"] for row in _read_manifest(mqtt_manifest)[1]
            if (_parse_time(row.get("source_read_at")) or outage_started_utc) >= outage_started_utc}
        pending_before_restart = sqlite_mqtt_pending_ids(mqtt_sqlite)
        if not pending_before_restart:
            if not _wait_for(lambda: bool(sqlite_mqtt_pending_ids(mqtt_sqlite)), 15, 0.25):
                raise RuntimeError("mqtt_outage_did_not_create_durable_backlog")
            pending_before_restart = sqlite_mqtt_pending_ids(mqtt_sqlite)
        _stop_sampler(current_sampler)
        current_sampler = None
        if gateway is None:
            raise RuntimeError("mqtt_gateway_process_missing_before_restart")
        gateway.kill(timeout=10)
        restart = MqttGatewayProcess(config_path=gateway_config, log_path=mqtt_gateway_log,
            workdir=work, env=gateway_env)
        gateway = restart
        gateway.start()
        mqtt_restart_startup_offset = restart.startup_offset
        current_sampler = _start_sampler(gateway.process)
        if current_sampler:
            sampler_mqtt.append(current_sampler)
        pending_after_restart = sqlite_mqtt_pending_ids(mqtt_sqlite)
        report["same_file_gateway_restart_recovered"] = (
            bool(pending_before_restart) and pending_before_restart <= pending_after_restart
            and sqlite_mqtt_snapshot(mqtt_sqlite)["integrity"] == "ok")
        if not report["same_file_gateway_restart_recovered"]:
            raise RuntimeError("mqtt_same_sqlite_restart_evidence_mismatch")
        subprocess.run(["docker", "start", container], check=True,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        stage = "broker_restart_recovery"
        broker_stopped = False
        outage_finished_utc = datetime.now(timezone.utc)
        outage_finished_mono = time.monotonic()
        outage_elapsed = outage_finished_mono - outage_started_mono
        if not _wait_for(lambda: _gateway_ready(mqtt_gateway_log, restart.startup_offset), 45, 0.25):
            raise TimeoutError("mqtt_broker_restart_reconnect_timeout")
        # Reconcile the exact pre-restart/outage live cohort inside the unchanged 240-second
        # recovery deadline. Source generation is still active, so a point-in-time global zero
        # is not a reliable boundary; final all-category emptiness remains required after stop.
        broker_recovery_ids = pending_before_restart | outage_live_ids_before_restart
        recovery_reconciliation = _wait_id_cohort_reconciled(
            mqtt_sqlite, api_client, broker_recovery_ids,
            timeout=BROKER_RECOVERY_BACKLOG_DRAIN_TIMEOUT_SECONDS,
            require_source_read=True)
        report["phase_cohort_reconciliation"]["broker_recovery"] = recovery_reconciliation
        if recovery_reconciliation.get("passed") is not True:
            raise TimeoutError("mqtt_outage_backlog_drain_timeout")
        recovery_drain_finished_mono = time.monotonic()
        recovery_elapsed = recovery_drain_finished_mono - outage_finished_mono
        report["broker_outage_seconds"] = round(outage_elapsed, 3)
        report["broker_restart_reconnected"] = True
        recovered_snapshot = sqlite_mqtt_snapshot(mqtt_sqlite)
        report["broker_session_loss_recovered"] = (
            recovered_snapshot.get("available") is True
            and broker_recovery_ids <= recovered_snapshot.get("application_ack_ids", set())
            and broker_recovery_ids <= recovered_snapshot.get("acknowledged_ids", set()))
        report["sender_operational_after_recoverable_failure"] = _wait_for(
            lambda: _gateway_lifecycle_healthy(mqtt_gateway_log, restart.startup_offset,
                process=restart.process), 20, 0.25)
        report["scenario_results"]["broker_120s_recovery"] = {
            "status": "passed" if (report["outage_sampling_continued"]
                and report["broker_restart_reconnected"] and report["broker_session_loss_recovered"])
                else "failed",
            "duration_seconds": report["broker_outage_seconds"],
        }
        report["scenario_results"]["historical_3500_live"] = {
            "status": "passed" if (len(history_ids) == HISTORY_COUNT and during_history
                and report["steady_workload_duration_seconds"] >= 120)
                else "failed",
            "duration_seconds": round(healthy_finished - history_enqueue_started_mono, 3),
        }
        stage = "gateway_shutdown"
        _stop_sampler(current_sampler)
        current_sampler = None
        mqtt_stop_result = gateway.stop(timeout=55)
        mqtt_stop_results.append(mqtt_stop_result)
        gateway = None
        shutdown_progress = _read_gateway_shutdown_progress(mqtt_shutdown_status_path)
        if shutdown_progress is not None:
            report["gateway_shutdown_progress"] = shutdown_progress
            report["queue_after_source_stop"] = shutdown_progress.get("queue_after_source_stop")
            report["queue_after_drain"] = shutdown_progress.get("queue_after_drain")
            report["sender_after_source_stop"] = shutdown_progress.get("sender_after_source_stop")
            report["sender_after_graceful_shutdown"] = {
                "mqtt_transport_metrics": shutdown_progress.get("mqtt_transport_metrics"),
                "mqtt_sender_lifecycle": shutdown_progress.get("mqtt_sender_lifecycle"),
                "mqtt_sender_healthy": shutdown_progress.get("mqtt_sender_healthy"),
            }
        queue_after_process_stop = sqlite_mqtt_queue_state(
            mqtt_sqlite, include_audit_counts=True)
        if queue_after_process_stop is not None:
            report["final_queue_measurements"] = queue_after_process_stop
            if mqtt_stop_result.get("graceful") is True:
                report["queue_after_graceful_shutdown"] = _safe_queue_snapshot(queue_after_process_stop)
        mqtt_snapshot = sqlite_mqtt_snapshot(mqtt_sqlite)
        if not mqtt_snapshot.get("available"):
            raise RuntimeError("mqtt_gateway_sqlite_evidence_missing")
        _all_live_ids, live_rows = _read_manifest(mqtt_manifest)
        mqtt_live_ids = {row["message_id"] for row in live_rows}
        mqtt_source_ids = history_ids | mqtt_live_ids
        if not mqtt_live_ids:
            raise RuntimeError("mqtt_source_manifest_empty")

        # Duplicate, out-of-order, and topic/payload identity probes are isolated from the
        # workload reconciliation set and all generated IDs are included in scoped cleanup.
        stage = "security_probes"
        probe = _AckProbe(mqtt_values)
        duplicate_result = _source_payload_probe(probe, history_messages[2], duplicate=True)
        if not duplicate_result["published"] or not duplicate_result["duplicate_matches"]:
            raise RuntimeError("mqtt_duplicate_replay_not_idempotent")
        duplicate_id = history_messages[2]["message_id"]
        known_probe_ids.add(duplicate_id)
        cleanup_guard.record([{"message_id": duplicate_id}])
        duplicate_db = api_client.query_evidence({duplicate_id})
        duplicate_record = _api_evidence_record(duplicate_db, duplicate_id)
        if duplicate_record["telemetry_rows"] != 1 or duplicate_record["receipt_rows"] != 1:
            raise RuntimeError("mqtt_duplicate_replay_persistence_count_invalid")

        base_evidence = api_client.query_evidence({history_messages[2]["message_id"]}, include_snapshots=True)
        base_snapshots = base_evidence.get("snapshots", {})
        baseline_snapshot = base_snapshots.get(MACHINES[2]) if isinstance(base_snapshots, dict) else None
        baseline_time = _parse_time(baseline_snapshot.get("timestamp")) if isinstance(baseline_snapshot, dict) else None
        now_utc = datetime.now(timezone.utc)
        newer_stamp = max(now_utc, baseline_time or now_utc) + timedelta(seconds=30)
        older_stamp = newer_stamp - timedelta(seconds=2)
        newer_payload = {"schema_version": 1, "message_id": str(uuid.uuid4()),
            "tenant_id": TENANT_ID, "factory_id": FACTORY_ID, "gateway_id": GATEWAY_ID,
            "machine_id": MACHINES[2], "timestamp": newer_stamp.isoformat(),
            "gateway_received_at": now_utc.isoformat(), "source": "simulation", "quality": "GOOD",
            "values": {"temperature_actual": 812.5, "probe_order": "newer"}}
        older_payload = {**newer_payload, "message_id": str(uuid.uuid4()),
            "timestamp": older_stamp.isoformat(),
            "values": {"temperature_actual": 700.0, "probe_order": "older"}}
        newer_result = _source_payload_probe(probe, newer_payload, duplicate=False)
        older_result = _source_payload_probe(probe, older_payload, duplicate=False)
        known_probe_ids.update({newer_payload["message_id"], older_payload["message_id"]})
        cleanup_guard.record([{"message_id": newer_payload["message_id"]},
                              {"message_id": older_payload["message_id"]}])
        if not newer_result["published"] or not older_result["published"]:
            raise RuntimeError("mqtt_out_of_order_probe_publish_failed")
        if (not newer_result["ack"] or not older_result["ack"]
                or not newer_result["duplicate_matches"] or not older_result["duplicate_matches"]):
            raise RuntimeError("mqtt_out_of_order_probe_commit_ack_missing")
        manual_snapshot_rows = [
            {"machine_id": MACHINES[2], "message_id": newer_payload["message_id"],
             "timestamp": newer_payload["timestamp"], "values_sha256": _hash_values(newer_payload["values"])},
            {"machine_id": MACHINES[2], "message_id": older_payload["message_id"],
             "timestamp": older_payload["timestamp"], "values_sha256": _hash_values(older_payload["values"])},
        ]
        out_of_order_evidence = api_client.query_evidence(known_probe_ids | {duplicate_id}, include_snapshots=True)
        probe_db_rows = [_api_evidence_record(out_of_order_evidence, value)
                         for value in known_probe_ids]
        if any(row["telemetry_rows"] != 1 or row["receipt_rows"] != 1 for row in probe_db_rows):
            raise RuntimeError("mqtt_protocol_probe_reconciliation_failed")
        out_of_order_snapshot = out_of_order_evidence["snapshots"].get(MACHINES[2])
        out_of_order_kept = (isinstance(out_of_order_snapshot, dict)
            and out_of_order_snapshot.get("message_id_sha256") == _sha256(newer_payload["message_id"])
            and out_of_order_snapshot.get("values_sha256") == _hash_values(newer_payload["values"])
            and _parse_time(out_of_order_snapshot.get("timestamp")) == newer_stamp)
        report["out_of_order_kept_latest_snapshot"] = out_of_order_kept
        if not out_of_order_kept:
            raise RuntimeError("mqtt_newest_snapshot_not_preserved")
        identity_probe_passed = _payload_identity_probe(probe, api_client, work)
        identity_probe_path = work / "identity-probe-evidence.json"
        identity_probe = _evidence_file(identity_probe_path)
        identity_probe_id_hash = identity_probe.get("message_id_sha256") if identity_probe else None
        # The rejected identity probe is not expected to persist; hash-only evidence is retained.
        report["payload_identity_mismatch_rejected"] = identity_probe_passed
        if not identity_probe_passed or not isinstance(identity_probe_id_hash, str):
            raise RuntimeError("mqtt_payload_identity_mismatch_not_rejected")

        security = security_probe(mqtt_values["MQTT_HOST"], int(mqtt_values["MQTT_PORT"]),
            mqtt_values["MQTT_TLS_CA"], mqtt_values["ERPSON_MQTT_GATEWAY_USERNAME"],
            mqtt_values["ERPSON_MQTT_GATEWAY_PASSWORD"],
            mqtt_values["ERPSON_MQTT_CONSUMER_USERNAME"],
            mqtt_values["ERPSON_MQTT_CONSUMER_PASSWORD"], work,
            other_username=mqtt_values["ERPSON_MQTT_OTHER_USERNAME"],
            other_password=mqtt_values["ERPSON_MQTT_OTHER_PASSWORD"])
        security_acl = all(security.get(key) is True for key in (
            "cross_tenant_publish_denied", "cross_tenant_subscribe_denied",
            "gateway_ack_publish_denied", "retained_publish_denied",
            "retained_ack_publish_denied", "invalid_credentials_rejected",
            "invalid_tls_ca_rejected"))
        report["security_acl_passed"] = security_acl
        report["tenant_isolation_proven"] = (security.get("cross_tenant_publish_denied") is True
            and security.get("cross_tenant_subscribe_denied") is True)
        report["unauthorized_publication_rejected"] = security.get("cross_tenant_publish_denied") is True
        report["retained_ack_publish_denied"] = security.get("retained_ack_publish_denied") is True
        report["retained_message_rejected"] = (security.get("retained_publish_denied") is True
            and security.get("retained_ack_publish_denied") is True)
        report["invalid_credentials_rejected"] = security.get("invalid_credentials_rejected") is True
        report["untrusted_tls_rejected"] = security.get("invalid_tls_ca_rejected") is True
        report["scenario_results"]["tenant_and_transport_security"] = {
            "status": "passed" if security_acl and report["payload_identity_mismatch_rejected"]
                and report.get("forged_ack_rejected") is True else "failed",
            "duration_seconds": 0.0,
        }
        probe.close()
        probe = None

        # Same simulator, API process/pool, poll cadence, machine set and Gateway build:
        # collect one independent HTTP control window after the MQTT population has drained.
        stage = "http_control_workload"
        http_gateway_build_fingerprint = hashlib.sha256((ROOT / "gateway/core.py").read_bytes()).hexdigest()
        http_config = _gateway_config(work, http_sqlite, http_manifest, transport="http",
            endpoint=endpoint, base_url=base_url, mqtt=mqtt_values, gateway_token=gateway_token)
        http_gateway_env = dict(os.environ)
        for key in _GATEWAY_ENV_KEYS_TO_STRIP:
            http_gateway_env.pop(key, None)
        http_gateway_env.update({"APP_ENV": "cloud_test", "GATEWAY_TOKEN": gateway_token,
            "RUNNER_TEMP": str(runner_temp)})
        if not _gateway_database_isolation_proven(http_config, http_gateway_env):
            raise RuntimeError("http_gateway_database_client_isolation_unverified")
        http_gateway_startup_offset = http_gateway_log.stat().st_size if http_gateway_log.exists() else 0
        http_gateway = MqttGatewayProcess(config_path=http_config, log_path=http_gateway_log,
            workdir=work, env=http_gateway_env)
        http_gateway.start()
        sampler_http = _start_sampler(http_gateway.process)
        http_compare_start_utc = datetime.now(timezone.utc)
        http_compare_started = time.monotonic()
        http_deadline = http_compare_started + duration
        while time.monotonic() < http_deadline:
            if http_gateway.process is None or http_gateway.process.poll() is not None:
                raise RuntimeError("http_gateway_exited_during_comparison_window")
            time.sleep(min(1.0, max(0.05, http_deadline - time.monotonic())))
        http_compare_finished = time.monotonic()
        http_compare_end_utc = datetime.now(timezone.utc)
        _stop_sampler(sampler_http)
        http_sampler_samples = list(sampler_http.samples) if sampler_http is not None else []
        _all_http_ids, http_rows = _read_manifest(http_manifest)
        http_compare_ids = _source_rows_in_window(http_rows, http_compare_start_utc, http_compare_end_utc)
        if not http_compare_ids:
            raise RuntimeError("http_equivalent_steady_window_source_missing")
        http_reconciliation = _wait_id_cohort_reconciled(
            http_sqlite, api_client, http_compare_ids,
            timeout=HTTP_COMPARISON_DRAIN_TIMEOUT_SECONDS,
            require_source_read=True, transport="http")
        report["phase_cohort_reconciliation"]["http_comparison"] = http_reconciliation
        if http_reconciliation.get("passed") is not True:
            raise TimeoutError("http_control_queue_drain_timeout")
        _all_http_ids, http_rows = _read_manifest(http_manifest)
        for message_id in _all_http_ids:
            cleanup_guard.record([{"message_id": message_id}])
        http_stop_result = http_gateway.stop(timeout=55)
        http_gateway = None
        http_snapshot = sqlite_mqtt_snapshot(http_sqlite)
        if not http_snapshot.get("available"):
            raise RuntimeError("http_gateway_sqlite_evidence_missing")

        # Reconcile exact MQTT workload IDs against queue audit plus per-ID DB/receipt counts.
        stage = "final_evidence_collection"
        mqtt_evidence = api_client.query_evidence(mqtt_source_ids, include_snapshots=True,
            since_utc=test_start_utc.isoformat(), include_recent_identity_rows=True)
        http_evidence = api_client.query_evidence(set(_all_http_ids))
        final_api_state = api_client.get_health()
        api_client.stop_session_monitor()
        runtime_session_measurement = api_client.session_measurement()
        final_peak = final_api_state.get("peak_checked_out_connections")
        if type(final_peak) is not int or final_peak < 0:
            raise RuntimeError("api_pool_peak_unavailable")
        evidence_peak = max(mqtt_evidence["peak_checked_out_connections"],
                            http_evidence["peak_checked_out_connections"])
        final_api_state["peak_checked_out_connections"] = max(final_peak, evidence_peak)
        telemetry_ids, receipt_ids, duplicate_telemetry, duplicate_receipts = _api_records_to_sets(
            mqtt_source_ids, mqtt_evidence)
        generated_ids = mqtt_snapshot["generated_ids"]
        attempted_ids = mqtt_snapshot["attempted_ids"]
        application_ack_ids = mqtt_snapshot["application_ack_ids"]
        acknowledged_ids = mqtt_snapshot["acknowledged_ids"]
        checks = _set_reconciliation(mqtt_source_ids, generated_ids, attempted_ids,
            application_ack_ids, telemetry_ids, receipt_ids, duplicate_telemetry,
            duplicate_receipts, acknowledged_ids)
        report.update({
            "independent_source_count": len(mqtt_source_ids),
            "durable_enqueue_count": len(generated_ids),
            "attempted_count": len(attempted_ids),
            "application_ack_count": len(application_ack_ids),
            "telemetry_count": len(telemetry_ids),
            "receipt_count": len(receipt_ids),
            "sampled_source_count": len(mqtt_live_ids),
            "seeded_historical_count": len(history_ids),
            "historical_seed_count": len(history_ids),
            "sampled_and_historical_disjoint": history_ids.isdisjoint(mqtt_live_ids),
            "historical_manifest_unique": len(history_ids) == HISTORY_COUNT,
            "live_source_ids_during_history": len(during_history),
            "historical_acks_during_live_window": sum(1 for event, message_id, recorded_at, *_
                in mqtt_snapshot["event_rows"] if event == "mqtt_application_ack_received"
                and message_id in history_ids
                and healthy_start_utc.timestamp() <= recorded_at <= healthy_end_utc.timestamp()),
            "attempt_events": sum(1 for event, *_ in mqtt_snapshot["event_rows"] if event == "mqtt_publish_started"),
            "missing_ids": len(mqtt_source_ids - telemetry_ids),
            "unknown_ids": 0,
            "unexpected_ids": 0,
            "unexpected_receipt_ids": len(receipt_ids - mqtt_source_ids),
            "duplicate_telemetry_rows": duplicate_telemetry,
            "duplicate_receipt_rows": duplicate_receipts,
            "unresolved_ids": len(mqtt_source_ids - acknowledged_ids),
            "unexplained_sqlstate_error_count": _read_diagnostic_failures(diagnostics_path),
            "database_sqlstate_summary": _read_diagnostic_sqlstates(diagnostics_path),
            "id_set_reconciliation": checks,
            "id_set_fingerprints": {
                key: _sha256("\n".join(sorted(values)))
                for key, values in {
                    "source": mqtt_source_ids,
                    "durable_enqueue": generated_ids,
                    "attempted": attempted_ids,
                    "application_ack": application_ack_ids,
                    "telemetry": telemetry_ids,
                    "receipts": receipt_ids,
                }.items()
            },
            "final_queue_measurements": mqtt_snapshot["queue"],
            "sqlite_integrity": mqtt_snapshot["integrity"],
            "sender_lifecycle_healthy": report.get("sender_operational_after_recoverable_failure") is True,
            "sender_health_evidence": _gateway_sender_health_summary(
                mqtt_gateway_log, mqtt_restart_startup_offset),
            "paho_failure_summary": _gateway_paho_failure_summary(
                mqtt_gateway_log, mqtt_gateway_startup_offset),
            "connection_budget": _pool_report(final_api_state, preflight_budget,
                runtime_session_measurement, gateway_direct_database_clients),
        })
        # Recent identity-scope rows are returned only as hashes. This catches unexpected writes
        # without exporting raw IDs or treating the separate HTTP/protocol-control populations as MQTT.
        all_expected_ids = mqtt_source_ids | known_probe_ids | set(_all_http_ids)
        recent_telemetry = Counter(mqtt_evidence.get("recent_telemetry_ids_sha256") or [])
        recent_receipts = Counter(mqtt_evidence.get("recent_receipt_ids_sha256") or [])
        expected_hash_counts = Counter({_sha256(value): 1 for value in all_expected_ids})
        unexpected_telemetry = recent_telemetry - expected_hash_counts
        unexpected_receipts = recent_receipts - expected_hash_counts
        missing_recent_telemetry = expected_hash_counts - recent_telemetry
        missing_recent_receipts = expected_hash_counts - recent_receipts
        report["unknown_ids"] = sum(unexpected_telemetry.values())
        report["unexpected_ids"] = sum(unexpected_telemetry.values())
        report["missing_ids"] = max(report["missing_ids"], sum(missing_recent_telemetry.values()))
        report["unexpected_receipt_ids"] = max(report["unexpected_receipt_ids"],
            sum(unexpected_receipts.values()))
        report["protocol_probe_reconciliation"] = {
            "known_recent_telemetry_id_count": sum((recent_telemetry & expected_hash_counts).values()),
            "known_recent_receipt_id_count": sum((recent_receipts & expected_hash_counts).values()),
            "unexpected_recent_telemetry_id_count": sum(unexpected_telemetry.values()),
            "unexpected_recent_receipt_id_count": sum(unexpected_receipts.values()),
            "missing_recent_telemetry_id_count": sum(missing_recent_telemetry.values()),
            "missing_recent_receipt_id_count": sum(missing_recent_receipts.values()),
            "expected_run_id_count": len(all_expected_ids),
            "recent_telemetry_row_count": sum(recent_telemetry.values()),
            "recent_receipt_row_count": sum(recent_receipts.values()),
        }
        report["snapshots_match_latest_source"] = _snapshots_match(
            mqtt_evidence.get("snapshots", {}), _expected_snapshot_rows(
                history=history_messages, live_rows=live_rows,
                manual_rows=manual_snapshot_rows, http_rows=http_rows))
        mqtt_sampler_samples = [sample for sampler in sampler_mqtt for sample in sampler.samples]
        report["measurements"] = _metrics_from_snapshot(
            mqtt_snapshot, history_ids, mqtt_live_ids, live_rows, mqtt_sampler_samples,
            mqtt_gateway_log, healthy_started, healthy_finished, healthy_start_utc,
            healthy_end_utc, compare_ids=mqtt_compare_ids)
        mqtt_measurements = report["measurements"]
        http_source_ack = percentiles(_latency_values(http_snapshot, http_compare_ids,
            start_event="source_read", end_event="http_response_received"))
        http_cpu = _sampler_metric(http_sampler_samples, "cpu_percent",
            http_compare_started, http_compare_finished)
        http_rss = _sampler_metric(http_sampler_samples, "rss_bytes",
            http_compare_started, http_compare_finished)
        same_duration = (abs((mqtt_compare_finished - mqtt_compare_started)
            - (http_compare_finished - http_compare_started)) <= 2.0
            and mqtt_compare_finished - mqtt_compare_started >= 120
            and http_compare_finished - http_compare_started >= 120)
        mqtt_config_data = json.loads(gateway_config.read_text(encoding="utf-8"))
        http_config_data = json.loads(http_config.read_text(encoding="utf-8"))
        mqtt_machine_set = {item.get("machine_id") for item in mqtt_config_data.get("machines", [])
            if isinstance(item, dict)}
        http_machine_set = {item.get("machine_id") for item in http_config_data.get("machines", [])
            if isinstance(item, dict)}
        same_machine_set = (mqtt_machine_set == http_machine_set == set(MACHINES)
            and {machine.machine_id for machine in simulator.machines} == set(MACHINES))
        same_poll_interval = (type(mqtt_config_data.get("poll_interval_seconds")) is int
            and type(http_config_data.get("poll_interval_seconds")) is int
            and mqtt_config_data.get("poll_interval_seconds") == SAMPLE_INTERVAL_SECONDS
            and http_config_data.get("poll_interval_seconds") == SAMPLE_INTERVAL_SECONDS)
        same_api_pool = bool(api_process_id_matches(final_api_state, api_client)
            and final_api_state.get("shared_api_mqtt_engine") is True
            and report["connection_budget"]["api_pool_size"] == 3
            and report["connection_budget"]["max_overflow"] == 0)
        same_gateway_audit = bool(mqtt_gateway_build_fingerprint
            and mqtt_gateway_build_fingerprint == http_gateway_build_fingerprint
            and mqtt_config_data.get("e2e_audit_enabled") is True
            and http_config_data.get("e2e_audit_enabled") is True
            and mqtt_config_data.get("sqlite_path") != http_config_data.get("sqlite_path"))
        same_simulator = bool(simulator is not None and simulator.server is not None
            and loop_thread is not None and loop_thread.is_alive()
            and mqtt_config_data.get("endpoint") == http_config_data.get("endpoint"))
        http_request_count = _http_request_count(http_gateway_log)
        mqtt_compare_latency = mqtt_measurements.get("_compare_latency_ms")
        comparable = bool(
            mqtt_compare_ids and http_compare_ids and same_duration and same_simulator
            and same_machine_set and same_poll_interval and same_api_pool and same_gateway_audit
            and isinstance(mqtt_compare_latency, dict) and mqtt_compare_latency.get("count", 0) > 0
            and isinstance(http_source_ack, dict) and http_source_ack.get("count", 0) > 0
            and http_request_count > 0)
        comparison = {
            "performed": True,
            "comparable_conditions_verified": comparable,
            "winner_claimed": False,
            "equivalent_workload": {
                "same_opcua_simulator": same_simulator,
                "same_machine_set": same_machine_set,
                "same_poll_interval": same_poll_interval,
                "same_api_postgresql_pool": same_api_pool,
                "same_gateway_build_and_sqlite_audit": same_gateway_audit,
                "same_steady_window_duration": same_duration,
            },
            "mqtt": {
                "source_to_application_ack_ms": mqtt_compare_latency,
                "cpu_percent": _sampler_metric(mqtt_sampler_samples, "cpu_percent",
                    mqtt_compare_started, mqtt_compare_finished),
                "rss_bytes": _sampler_metric(mqtt_sampler_samples, "rss_bytes",
                    mqtt_compare_started, mqtt_compare_finished),
                "publish_message_count": len(mqtt_compare_ids),
                "source_message_count": len(mqtt_compare_ids),
            },
            "http": {
                "source_to_http_ack_ms": http_source_ack,
                "cpu_percent": http_cpu,
                "rss_bytes": http_rss,
                "http_request_count": http_request_count,
                "source_message_count": len(http_compare_ids),
            },
        }
        report["equivalent_steady_state_comparison"] = comparison
        # Exact per-ID evidence also proves the HTTP control was committed.
        http_telemetry, http_receipts, http_duplicate_t, http_duplicate_r = _api_records_to_sets(
            set(_all_http_ids), http_evidence)
        report["http_control_reconciliation"] = {
            "source_count": len(_all_http_ids),
            "telemetry_count": len(http_telemetry),
            "receipt_count": len(http_receipts),
            "missing_telemetry_count": len(set(_all_http_ids) - http_telemetry),
            "missing_receipt_count": len(set(_all_http_ids) - http_receipts),
            "duplicate_telemetry_rows": http_duplicate_t,
            "duplicate_receipt_rows": http_duplicate_r,
        }
        if (http_telemetry != set(_all_http_ids) or http_receipts != set(_all_http_ids)
                or http_duplicate_t or http_duplicate_r):
            raise RuntimeError("http_comparison_id_reconciliation_failed")
        report["latency_populations_ms"] = {
            "backlog_free_source_to_application_ack_ms": percentiles(_latency_values(
                mqtt_snapshot, initial_live_ids, start_event="source_read",
                end_event="mqtt_application_ack_received")),
            "recovery_period_new_source_to_application_ack_ms": percentiles(_latency_values(
                mqtt_snapshot, outage_live_ids_before_restart,
                start_event="source_read", end_event="mqtt_application_ack_received")),
            "offline_origin_recovery_to_application_ack_ms": percentiles(_latency_values(
                mqtt_snapshot, history_ids, start_event="generated",
                end_event="mqtt_application_ack_received")),
        }
        report["historical_ack_throughput_per_second"] = len(history_ids) / max(
            0.001, (history_drain_finished_mono - history_enqueue_started_mono))
        report["backlog_recovery_seconds"] = round(recovery_elapsed, 3)
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        report["secret_free"] = True

    except BaseException as exc:
        run_error = exc
        exception_class = type(exc).__name__
        # Record the primary failure before collecting any optional evidence. If any later
        # diagnostic/cleanup operation fails, the CLI retains this original stage and class.
        report["failure_stage"] = stage
        if stage == "runner_imports" and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
            report["failure_category"] = exception_class
            report["failure_code"] = "runner_import_failed"
        else:
            report["failure_category"] = exception_class if exception_class in {
                "RuntimeError", "TimeoutError", "OSError", "ValueError", "AssertionError"} else "workload_failed"
            message = _safe_exception_message(exc)
            report["failure_code"] = message if message in PHASE252_MQTT_FAILURE_CODES else None
        report["status"] = "failed"
        report["passed"] = False
        report["failed_conditions"] = ["workload_or_evidence_incomplete"]
        if report.get("workload_started") is not True:
            try:
                report["startup_diagnostic"] = _runner_startup_diagnostic(
                    exc, stage=stage, report=report, cleanup_attempted=False)
            except BaseException:
                report["startup_diagnostic"] = {
                    "stage": stage if stage in PHASE252_MQTT_STARTUP_DIAGNOSTIC_STAGES
                        else "runner_initialization",
                    "exception_class": exception_class,
                    "missing_internal_module": None,
                    "source_function": None,
                    "source_line": None,
                    "workload_started": False,
                    "cleanup_attempted": False,
                    "cleanup_succeeded": None,
                    "tested_commit": report.get("tested_commit"),
                    "github_run_id": report.get("github_run_id"),
                    "github_run_attempt": report.get("github_run_attempt"),
                }
        try:
            if api_client is not None:
                report["api_readiness"] = api_client.readiness_evidence()
            if stage == "api_startup":
                report["api_startup_diagnostic"] = _startup_log_diagnostic(api_log)
                if api_process is not None:
                    api_returncode = api_process.poll()
                    report["api_process_alive_at_failure"] = api_returncode is None
                    if api_returncode is not None:
                        report["api_process_returncode_at_failure"] = int(api_returncode)
            if stage == "mqtt_gateway_startup":
                report["gateway_startup_diagnostic"] = _startup_log_diagnostic(mqtt_gateway_log)
            if gateway is not None:
                gateway_process = gateway.process
                report["gateway_process_present_at_failure"] = gateway_process is not None
                if gateway_process is not None:
                    gateway_returncode = gateway_process.poll()
                    report["gateway_process_alive_at_failure"] = gateway_returncode is None
                    if gateway_returncode is not None:
                        report["gateway_process_returncode_at_failure"] = int(gateway_returncode)
                report["gateway_failure_diagnostic"] = _startup_log_diagnostic(mqtt_gateway_log)
            if (stage in {"steady_workload_window", "historical_backlog_drain"}
                    and healthy_started > 0):
                if report.get("steady_workload_duration_seconds") is None:
                    report["steady_workload_duration_seconds"] = round(time.monotonic() - healthy_started, 3)
                observed_until = datetime.now(timezone.utc)
                steady_diagnostic = _steady_window_diagnostic(
                    mqtt_manifest, history_enqueue_started, healthy_start_utc, observed_until)
                report["steady_window_diagnostic"] = steady_diagnostic
                overlap_count = steady_diagnostic.get("source_reads_since_history_enqueue")
                if type(overlap_count) is int:
                    report["live_source_ids_during_history"] = overlap_count
                queue_at_failure = sqlite_mqtt_queue_state(mqtt_sqlite, include_audit_counts=True)
                if queue_at_failure is not None:
                    report["failure_time_queue_measurements"] = queue_at_failure
        except BaseException:
            # These are supplementary; never allow them to replace the primary exception.
            pass
        # Failure-time snapshots are distinct from later source-stop/final measurements.
        # Readiness capture samples are authoritative; never relabel a later snapshot as the
        # evidence that drove the initial gate decision.
        initial_readiness_failure = stage == "initial_delivery_readiness"
        if not initial_readiness_failure and report.get("failure_time_queue_measurements") is None:
            try:
                report["failure_time_queue_measurements"] = sqlite_mqtt_queue_state(
                    mqtt_sqlite, include_audit_counts=True)
            except Exception:
                pass
        if not initial_readiness_failure and report.get("failure_time_sender_health") is None:
            try:
                report["failure_time_sender_health"] = _gateway_sender_progress_snapshot(
                    mqtt_gateway_log, mqtt_gateway_startup_offset)
            except Exception:
                pass
        if not initial_readiness_failure and report.get("failure_time_consumer_state") is None and api_client is not None:
            try:
                report["failure_time_consumer_state"] = api_client.latest_consumer_diagnostic()
            except Exception:
                pass
        if not initial_readiness_failure and report.get("failure_time_paho_summary") is None and mqtt_gateway_log.is_file():
            try:
                report["failure_time_paho_summary"] = _gateway_paho_failure_summary(
                    mqtt_gateway_log, mqtt_gateway_startup_offset)
            except Exception:
                pass
        if not initial_readiness_failure and report.get("failure_time_retry_categories") is None:
            failure_queue = report.get("failure_time_queue_measurements")
            if isinstance(failure_queue, dict):
                report["failure_time_retry_categories"] = failure_queue.get("retry_categories")
        for name, item in list(report.get("scenario_results", {}).items()):
            if isinstance(item, dict) and item.get("status") == "running":
                report["scenario_results"][name] = {"status": "failed", "duration_seconds": None}
    finally:
        report["_active_failure_stage"] = "runner_cleanup"
        if (remote_latency_enabled and remote_latency_control_dir is not None
                and remote_latency_readiness_start_boundary is not None
                and remote_latency_readiness_stop_boundary is None):
            try:
                remote_latency_readiness_api_timing_end = _remote_latency_api_timing_sample(
                    api_client.latest_consumer_diagnostic() if api_client is not None else None)
                remote_latency_readiness_stop_boundary = _request_remote_latency_boundary(
                    "readiness_stop", remote_latency_control_dir, timeout_seconds=10.0)
            except Exception:
                pass
        if (remote_latency_enabled and remote_latency_control_dir is not None
                and remote_latency_start_boundary is not None
                and remote_latency_stop_boundary is None):
            try:
                remote_latency_api_timing_end = _remote_latency_api_timing_sample(
                    api_client.latest_consumer_diagnostic() if api_client is not None else None)
                remote_latency_stop_boundary = _request_remote_latency_boundary(
                    "stop", remote_latency_control_dir, timeout_seconds=10.0)
            except Exception:
                pass
        if (remote_latency_enabled and remote_latency_sustained_stage_trace is None
                and remote_latency_stop_boundary is not None and mqtt_sqlite.is_file()
                and api_client is not None):
            try:
                remote_latency_sustained_stage_trace = _collect_synthetic_ack_stage_trace(
                    mqtt_sqlite, api_client)
            except Exception:
                pass
        if remote_latency_enabled:
            try:
                write_private_json(work / "remote-latency-window-private.json", {
                    "schema_version": 2,
                    "profile": "disposable_postgresql_remote_transaction_latency",
                    "requested_transaction_delay_ms": {
                        "minimum": REMOTE_LATENCY_MIN_MS, "maximum": REMOTE_LATENCY_MAX_MS},
                    "readiness": {
                        "activation_start_boundary": remote_latency_readiness_start_boundary,
                        "activation_stop_boundary": remote_latency_readiness_stop_boundary,
                        "capture_start_monotonic_ns": remote_latency_readiness_capture_start_monotonic_ns,
                        "capture_stop_monotonic_ns": remote_latency_readiness_capture_stop_monotonic_ns,
                        "recovery_wait_seconds": remote_latency_readiness_recovery_wait_seconds,
                        "result": remote_latency_readiness_result,
                        "recovery_capture": remote_latency_readiness_recovery,
                        "stage_trace": remote_latency_readiness_stage_trace,
                        "queue_sample_failures": remote_latency_readiness_queue_sample_failures,
                        "queue_samples": remote_latency_readiness_queue_samples[:48],
                        "api_health_samples": remote_latency_readiness_health_samples[:48],
                        "api_transaction_timing_before": remote_latency_readiness_api_timing_start,
                        "api_transaction_timing_after": remote_latency_readiness_api_timing_end,
                    },
                    "healthy_workload_duration_seconds": (
                        round(healthy_finished - healthy_started, 3)
                        if healthy_started > 0 and healthy_finished > 0 else None),
                    "sustained_stage_trace_reset": remote_latency_sustained_trace_reset,
                    "start_boundary": remote_latency_start_boundary,
                    "stop_boundary": remote_latency_stop_boundary,
                    "queue_sample_failures": remote_latency_queue_sample_failures,
                    "queue_samples": remote_latency_queue_samples[:600],
                    "api_health_samples": remote_latency_health_samples[:32],
                    "api_transaction_timing_before": remote_latency_api_timing_start,
                    "api_transaction_timing_after": remote_latency_api_timing_end,
                    "sustained_stage_trace": remote_latency_sustained_stage_trace,
                })
            except Exception:
                pass
        if control_dir is not None and control_dir.is_dir():
            try:
                (control_dir / "release-persist-hold").touch(mode=0o600, exist_ok=True)
            except OSError:
                pass
        _stop_sampler(current_sampler)
        _stop_sampler(sampler_http)
        for sampler in sampler_mqtt:
            _stop_sampler(sampler)
        if gateway is not None:
            try:
                mqtt_stop_result = gateway.stop(timeout=55)
                mqtt_stop_results.append(mqtt_stop_result)
                shutdown_progress = _read_gateway_shutdown_progress(mqtt_shutdown_status_path)
                if shutdown_progress is not None:
                    report["gateway_shutdown_progress"] = shutdown_progress
                    report["queue_after_source_stop"] = shutdown_progress.get("queue_after_source_stop")
                    report["queue_after_drain"] = shutdown_progress.get("queue_after_drain")
                    report["sender_after_source_stop"] = shutdown_progress.get("sender_after_source_stop")
                    report["sender_after_graceful_shutdown"] = {
                        "mqtt_transport_metrics": shutdown_progress.get("mqtt_transport_metrics"),
                        "mqtt_sender_lifecycle": shutdown_progress.get("mqtt_sender_lifecycle"),
                        "mqtt_sender_healthy": shutdown_progress.get("mqtt_sender_healthy"),
                    }
                queue_after_process_stop = sqlite_mqtt_queue_state(
                    mqtt_sqlite, include_audit_counts=True)
                if queue_after_process_stop is not None:
                    report["final_queue_measurements"] = queue_after_process_stop
                    if mqtt_stop_result.get("graceful") is True:
                        report["queue_after_graceful_shutdown"] = _safe_queue_snapshot(queue_after_process_stop)
            except Exception:
                try:
                    gateway.kill(timeout=5)
                except Exception:
                    pass
        if http_gateway is not None:
            try:
                http_stop_result = http_gateway.stop(timeout=55)
            except Exception:
                try:
                    http_gateway.kill(timeout=5)
                except Exception:
                    pass
            http_gateway = None
        if store is not None:
            try:
                store.close()
            except Exception:
                pass
        if probe is not None:
            probe.close()
        if broker_stopped and mqtt_values:
            try:
                subprocess.run(["docker", "start", mqtt_values["ERPSON_MQTT_TEST_CONTAINER"]],
                    check=False, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                broker_stopped = False
            except Exception:
                pass
        simulator_stopped = _stop_simulator(loop, loop_thread, simulator, simulator_stop, simulator_task)
        api_exit_code = _stop_api(api_process, api_pid_file)
        if api_client is not None:
            api_client.close()
        try:
            api_pid_file.unlink()
        except FileNotFoundError:
            pass
        # Track every run-owned ID before using the fixed, RLS-checked compensating cleanup role.
        if cleanup_guard is not None:
            try:
                if history_messages:
                    cleanup_stage = "record_history_ids"
                    cleanup_guard.record(history_messages)
                if mqtt_manifest.is_file():
                    cleanup_stage = "read_mqtt_manifest"
                    _mqtt_ids, _mqtt_rows = source_manifest_ids(mqtt_manifest)
                    cleanup_stage = "record_mqtt_ids"
                    cleanup_guard.record([{"message_id": value} for value in _mqtt_ids])
                if http_manifest.is_file():
                    cleanup_stage = "read_http_manifest"
                    _http_ids, _http_rows = source_manifest_ids(http_manifest)
                    cleanup_stage = "record_http_ids"
                    cleanup_guard.record([{"message_id": value} for value in _http_ids])
                if known_probe_ids:
                    cleanup_stage = "record_probe_ids"
                    cleanup_guard.record([{"message_id": value} for value in known_probe_ids])
                cleanup_attempted = True
                report["cleanup_attempted"] = True
                cleanup_stage = "database_cleanup"
                cleanup_guard.cleanup()
                cleanup_succeeded = True
                report["cleanup_succeeded"] = True
            except Exception as exc:
                cleanup_attempted = True
                cleanup_succeeded = False
                report["cleanup_attempted"] = True
                report["cleanup_succeeded"] = False
                report["cleanup_failure_stage"] = cleanup_stage
                report["cleanup_failure_category"] = type(exc).__name__
                cleanup_error = _safe_exception_message(exc)
                report["cleanup_failure_code"] = (
                    _safe_cleanup_failure_code(cleanup_error) if cleanup_error is not None else None)
            finally:
                try:
                    cleanup_stage = "dispose_cleanup_engine"
                    cleanup_guard.close()
                except Exception as exc:
                    cleanup_succeeded = False
                    report["cleanup_attempted"] = cleanup_attempted is True
                    report["cleanup_succeeded"] = False
                    report.setdefault("cleanup_failure_stage", cleanup_stage)
                    report.setdefault("cleanup_failure_category", type(exc).__name__)
                    cleanup_error = _safe_exception_message(exc)
                    report.setdefault("cleanup_failure_code", (
                        _safe_cleanup_failure_code(cleanup_error) if cleanup_error is not None else None))
        else:
            cleanup_attempted = False
        report["cleanup_attempted"] = cleanup_attempted if cleanup_guard is not None else False
        report["cleanup_succeeded"] = cleanup_succeeded if cleanup_guard is not None else None
        report["scoped_cleanup_succeeded"] = cleanup_succeeded if cleanup_guard is not None else False
        startup_diagnostic = report.get("startup_diagnostic")
        if isinstance(startup_diagnostic, dict):
            startup_diagnostic["cleanup_attempted"] = report["cleanup_attempted"] is True
            startup_diagnostic["cleanup_succeeded"] = report.get("cleanup_succeeded") \
                if isinstance(report.get("cleanup_succeeded"), bool) else None
            startup_diagnostic["workload_started"] = report.get("workload_started") is True
        report["shutdown_components"] = {
            "mqtt_gateways": [{
                "exit_code": item.get("exit_code"),
                "graceful": item.get("graceful"),
                "timed_out": item.get("timed_out"),
            } for item in mqtt_stop_results if isinstance(item, dict)][:4],
            "http_gateway": ({key: http_stop_result.get(key)
                for key in ("exit_code", "graceful", "timed_out")}
                if isinstance(http_stop_result, dict) else None),
            "api_exit_code": api_exit_code,
            "api_lifespan_shutdown_complete": _api_lifespan_shutdown_completed(diagnostics_path),
            "api_graceful": None,
            "simulator_stopped": simulator_stopped,
        }
        api_graceful = _api_shutdown_was_graceful(
            api_exit_code, report["shutdown_components"]["api_lifespan_shutdown_complete"])
        report["shutdown_components"]["api_graceful"] = api_graceful
        report["graceful_shutdown"] = bool(
            mqtt_stop_results and all(item.get("graceful") is True for item in mqtt_stop_results)
            and http_stop_result is not None and http_stop_result.get("graceful") is True
            and api_graceful and simulator_stopped)
        if report.get("final_queue_measurements") is None or any(
                value is None for value in report["final_queue_measurements"].values()):
            state = sqlite_mqtt_queue_state(mqtt_sqlite)
            if state is not None:
                report["final_queue_measurements"] = state
        if mqtt_snapshot is not None:
            report["sqlite_integrity"] = mqtt_snapshot.get("integrity")
        if report.get("duration_seconds") is None:
            report["duration_seconds"] = round(time.monotonic() - started, 3)
        if report.get("scenario_results", {}).get("same_sqlite_gateway_restart", {}).get("status") == "blocked":
            report["scenario_results"]["same_sqlite_gateway_restart"] = {
                "status": "passed" if report.get("same_file_gateway_restart_recovered") is True else "failed",
                "duration_seconds": 0.0,
            } if report.get("same_file_gateway_restart_recovered") is True else {
                "status": "blocked", "duration_seconds": None}
        if report.get("scenario_results", {}).get("commit_lost_ack_retry", {}).get("status") == "blocked":
            report["scenario_results"]["commit_lost_ack_retry"] = {
                "status": "passed" if report.get("same_id_retry_after_withheld_ack") is True else "failed",
                "duration_seconds": 0.0,
            } if report.get("same_id_retry_after_withheld_ack") is True else {
                "status": "blocked", "duration_seconds": None}
        if report.get("scenario_results", {}).get("puback_before_persistence", {}).get("status") == "blocked":
            report["scenario_results"]["puback_before_persistence"] = {
                "status": "passed" if report.get("puback_without_commit_kept_sqlite_pending") is True
                    else "blocked", "duration_seconds": 0.0}
        if report.get("scenario_results", {}).get("duplicate_out_of_order_latest", {}).get("status") == "blocked":
            successful = (report.get("duplicate_delivery_idempotent") is True
                and report.get("out_of_order_kept_latest_snapshot") is True
                and report.get("payload_identity_mismatch_rejected") is True)
            report["scenario_results"]["duplicate_out_of_order_latest"] = {
                "status": "passed" if successful else "blocked", "duration_seconds": 0.0}
        if report.get("scenario_results", {}).get("tenant_and_transport_security", {}).get("status") == "blocked":
            success = (report.get("security_acl_passed") is True
                and report.get("forged_ack_rejected") is True)
            report["scenario_results"]["tenant_and_transport_security"] = {
                "status": "passed" if success else "blocked", "duration_seconds": 0.0}
        if report.get("scenario_results", {}).get("same_sqlite_gateway_restart", {}).get("status") == "running":
            report["scenario_results"]["same_sqlite_gateway_restart"] = {
                "status": "passed" if report.get("same_file_gateway_restart_recovered") is True else "failed",
                "duration_seconds": 0.0}
        if report.get("scenario_results", {}).get("historical_3500_live", {}).get("status") == "running":
            report["scenario_results"]["historical_3500_live"] = {
                "status": "passed" if report.get("seeded_historical_count") == HISTORY_COUNT else "failed",
                "duration_seconds": None}
        if report.get("scenario_results", {}).get("normal_120s", {}).get("status") == "running":
            report["scenario_results"]["normal_120s"] = {
                "status": "passed" if (report.get("steady_workload_duration_seconds") is not None
                    and report["steady_workload_duration_seconds"] >= 120) else "blocked",
                "duration_seconds": report.get("steady_workload_duration_seconds")}
        if report.get("scenario_results", {}).get("broker_120s_recovery", {}).get("status") == "running":
            report["scenario_results"]["broker_120s_recovery"] = {
                "status": "passed" if (report.get("broker_restart_reconnected") is True
                    and report.get("broker_session_loss_recovered") is True
                    and report.get("outage_sampling_continued") is True) else "blocked",
                "duration_seconds": report.get("broker_outage_seconds")}
        if run_error is not None:
            report["status"] = "failed"
            report["passed"] = False
        report["graceful_shutdown"] = report.get("graceful_shutdown") is True
        report["cleanup_succeeded"] = report.get("cleanup_succeeded")
        report["scoped_cleanup_succeeded"] = report.get("scoped_cleanup_succeeded") is True
        report["secret_free"] = True
        # All acceptance decisions are recomputed from evidence; no scenario is passed by default.
        failures = evaluate_mqtt_acceptance(report)
        report["failed_conditions"] = failures[:60]
        report["passed"] = not failures and run_error is None
        report["status"] = "passed" if report["passed"] else "failed"
        if failures and "failure_category" not in report:
            report["failure_category"] = "acceptance_conditions_failed"
    report.pop("_active_failure_stage", None)
    return report


def api_process_id_matches(state: dict[str, Any], client: _ApiClient | None) -> bool:
    return bool(client is not None and type(state.get("api_process_id")) is int
        and state.get("api_process_id") == client.process_id)


def write_report(raw: dict[str, Any], path: Path) -> dict[str, Any]:
    clean = sanitize_gateway_mqtt(raw, requested=True)
    encoded = json.dumps(clean, indent=2, sort_keys=True, allow_nan=False)
    if len(encoded.encode("utf-8")) > REPORT_MAX_BYTES:
        raise RuntimeError("mqtt_report_exceeds_size_limit")
    if REPORT_FORBIDDEN.search(encoded):
        raise RuntimeError("mqtt_report_secret_scan_failed")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(encoded + "\n", encoding="utf-8")
    temp.chmod(0o600)
    temp.replace(path)
    path.chmod(0o600)
    markdown = path.with_suffix(".md")
    witness = clean.get("initial_witness_evidence") or {}
    readiness = clean.get("initial_delivery_readiness") or {}
    readiness_bounds = readiness.get("bounds") or {}
    delay_probe = readiness.get("delay_probe") or {}
    readiness_recovery = clean.get("remote_latency_readiness_recovery") or {}
    readiness_samples = readiness.get("samples") or []
    readiness_queues = [item.get("queue") for item in readiness_samples
        if isinstance(item, dict) and isinstance(item.get("queue"), dict)]
    live_oldest_ages = [item.get("oldest_live_pending_age_seconds") for item in readiness_queues
        if isinstance(item.get("oldest_live_pending_age_seconds"), (int, float))
        and not isinstance(item.get("oldest_live_pending_age_seconds"), bool)]
    readiness_peak_pending = max((item.get("pending") for item in readiness_queues
        if type(item.get("pending")) is int), default=None)
    readiness_peak_oldest_age = max(live_oldest_ages) if live_oldest_ages else None
    readiness_senders = [item.get("sender") for item in readiness_samples
        if isinstance(item, dict) and isinstance(item.get("sender"), dict)]
    readiness_sender = readiness_senders[-1] if readiness_senders else {}
    readiness_sender_metrics = readiness_sender.get("mqtt_transport_metrics") or {}
    readiness_last_sample = readiness_samples[-1] if readiness_samples else {}
    readiness_last_consumer = readiness_last_sample.get("consumer") or {}
    readiness_last_consumer_metrics = readiness_last_consumer.get("metrics") or {}
    readiness_last_queue = readiness_last_sample.get("queue") or {}
    ack_stage_trace = readiness.get("synthetic_ack_stage_trace") or {}
    active_worker_counts = [(item.get("consumer") or {}).get("metrics", {}).get("worker_active")
        for item in readiness_samples if isinstance(item, dict)
        and isinstance(item.get("consumer"), dict)]
    active_worker_peak = max((value for value in active_worker_counts if type(value) is int), default=None)
    transaction_maxes = [((item.get("consumer") or {}).get("persistence_timing") or {})
        .get("db_transaction_ms", {}).get("max") for item in readiness_samples
        if isinstance(item, dict) and isinstance(item.get("consumer"), dict)
        and isinstance(((item.get("consumer") or {}).get("persistence_timing") or {})
            .get("db_transaction_ms"), dict)]
    transaction_maxes = [value for value in transaction_maxes
        if isinstance(value, (int, float)) and not isinstance(value, bool)]
    database_transaction_max = max(transaction_maxes) if transaction_maxes else None
    failure_queue = clean.get("failure_time_queue_measurements") or {}
    source_stop_queue = clean.get("queue_after_source_stop") or {}
    drain_end_queue = clean.get("queue_after_drain") or {}
    graceful_queue = clean.get("queue_after_graceful_shutdown") or {}
    lines = ["# Phase 2.5.2 MQTT acceptance", "",
        f"- Status: **{str(clean.get('status', 'failed')).upper()}**",
        f"- Workload started: `{str(clean.get('workload_started')).lower()}`",
        f"- Passed: `{str(clean.get('passed')).lower()}`",
        f"- Tested commit: `{clean.get('tested_commit') or 'unavailable'}`",
        f"- GitHub Actions run / attempt: `{clean.get('github_run_id') or 'unavailable'}` / `{clean.get('github_run_attempt') or 'unavailable'}`",
        f"- Independent MQTT source IDs: `{clean.get('independent_source_count')}`",
        f"- SQLite integrity: `{clean.get('sqlite_integrity')}`",
        f"- Real Supabase validation: `{clean.get('real_supabase_validation_status')}`", "",
        "## Initial witnesses and live-delivery readiness",
        f"- Witness count / Gateway application ACK / persisted telemetry / receipts / outstanding SQLite rows: {witness.get('witness_count')} / {witness.get('gateway_application_ack_count')} / {witness.get('persisted_telemetry_count')} / {witness.get('persisted_receipt_count')} / {witness.get('outbound_pending_count')}",
        f"- Witness ACKed / persisted / receipt-complete / ID-set SHA-256: {witness.get('all_gateway_application_acked')} / {witness.get('all_persisted')} / {witness.get('all_receipts_present')} / {witness.get('witness_id_set_sha256')}",
        f"- Readiness / classification / elapsed / timeout / samples: {readiness.get('readiness_passed')} / {readiness.get('classification')} / {readiness.get('waited_seconds')} / {readiness.get('timeout_seconds')} s / {readiness.get('sample_count')}",
        f"- Successive progress windows / required / source delta / application-ACK delta / net unACKed growth: {readiness.get('progress_window_count')} / {readiness.get('successive_progress_windows_required')} / {readiness.get('source_delta')} / {readiness.get('application_ack_delta')} / {readiness.get('net_backlog_growth')}",
        f"- Readiness sampling / source batch / source poll interval / nominal rate: {readiness.get('sampling_interval_seconds')} s / {readiness_bounds.get('source_messages_per_poll_batch')} / {readiness_bounds.get('source_poll_interval_seconds')} s / {readiness_bounds.get('nominal_source_rate_per_second')} messages/s",
        f"- Minimum source messages per progress window / Gateway capacity / consumer capacity / ACK-timeout-plus-boundary source bound: {readiness_bounds.get('minimum_source_messages_per_progress_window')} / {readiness_bounds.get('gateway_outstanding_capacity')} / {readiness_bounds.get('consumer_processing_capacity')} / {readiness_bounds.get('ack_timeout_plus_boundary_source_bound')}",
        f"- Independent oldest-live-age acceptance guard: {readiness_bounds.get('max_oldest_live_pending_age_seconds')} s (not inferred from the ACK timeout or latency percentiles; not a global delivery guarantee)",
        f"- Gateway / consumer diagnostic stale limits: {readiness_bounds.get('gateway_metric_stale_after_seconds')} / {readiness_bounds.get('consumer_metric_stale_after_seconds')} s",
        f"- Derived live pending bound / observed peak / operational oldest-age ceiling / oldest live age peak: {readiness.get('max_live_pending_bound')} / {readiness_peak_pending} / {readiness_bounds.get('max_oldest_live_pending_age_seconds')} s / {readiness_peak_oldest_age} s",
        f"- Source / application-ACK rates per second: {readiness.get('source_rate_per_second')} / {readiness.get('application_ack_rate_per_second')}; failures: {json.dumps(readiness.get('reason_codes'), sort_keys=True)}",
        f"- Sender observations / Gateway-process-alive samples / process-verified healthy sender samples: {readiness.get('sender_observation_count')} / {readiness.get('gateway_process_alive_sample_count')} / {readiness.get('sender_healthy_sample_count')}",
        f"- Fresh sender healthy / network loop / task / published / broker PUBACK: {readiness_sender.get('healthy')} / {readiness_sender.get('network_loop_alive')} / {readiness_sender.get('sender_task_alive')} / {readiness_sender_metrics.get('published')} / {readiness_sender_metrics.get('broker_puback')}",
        f"- Last readiness ACK counters (observation Unix seconds: SQLite / Gateway sender / API consumer): durable SQLite application ACKs {readiness_last_queue.get('live_application_ack_count')} @ {readiness_last_sample.get('queue_sampled_unix_seconds')} / verified Gateway ACK callbacks {readiness_sender_metrics.get('application_ack_callback_valid')} @ {readiness_sender.get('sampled_unix_seconds')} / consumer ack_published {readiness_last_consumer_metrics.get('ack_published')} @ {readiness_last_consumer.get('sampled_unix_seconds')}",
        f"- Consumer ack_published is Paho publish() rc=0 only (not broker PUBACK or Gateway validation); Gateway callback-valid counts signed/correlated ACKs, while SQLite counts durable ACK decisions.",
        f"- Synthetic per-message ACK trace (captured Unix seconds / Gateway records / consumer records / matched / per-source cap): {ack_stage_trace.get('captured_unix_seconds')} / {ack_stage_trace.get('gateway_trace_message_count')} / {ack_stage_trace.get('consumer_trace_message_count')} / {ack_stage_trace.get('matched_consumer_gateway_message_count')} / {ack_stage_trace.get('message_limit_per_source')}; IDs are SHA-256 only.",
        f"- Consumer peak active workers / database transaction max observed: {active_worker_peak} / {database_transaction_max} ms",
        f"- Remote-latency recovery attempted / wait succeeded / wait seconds / recovery readiness: {readiness_recovery.get('attempted')} / {readiness_recovery.get('wait_succeeded')} / {readiness_recovery.get('wait_seconds')} / {readiness_recovery.get('capture_passed')}",
        f"- Controlled delay enabled / passed / requested / observed / samples / active-worker samples: {delay_probe.get('enabled')} / {delay_probe.get('passed')} / {delay_probe.get('requested_delay_ms')} ms / {delay_probe.get('observed_delay_ms')} ms / {delay_probe.get('sample_count_during_delay')} / {delay_probe.get('active_worker_sample_count')}",
        f"- Delay-window peak queue / oldest age / source rate / application-ACK rate: {delay_probe.get('queue_peak_pending_during_delay')} / {delay_probe.get('oldest_pending_age_peak_seconds_during_delay')} s / {delay_probe.get('source_generation_rate_per_second')} / {delay_probe.get('application_ack_rate_per_second')} per second",
        f"- Readiness Paho summary / retry categories: {json.dumps(readiness.get('paho_failure_summary'), sort_keys=True)} / {json.dumps(readiness.get('failure_time_retry_categories'), sort_keys=True)}",
        f"- Failure-time pending / in-flight / application ACK: {failure_queue.get('pending')} / {failure_queue.get('in_flight')} / {((clean.get('failure_time_sender_health') or {}).get('mqtt_transport_metrics') or {}).get('application_ack')}",
        f"- Closed-cohort reconciliation (IDs exported only as SHA-256/counts): {json.dumps(clean.get('phase_cohort_reconciliation'), sort_keys=True)}",
        "## Queue and sender shutdown phases",
        f"- Queue pending after source stop / after drain / after graceful shutdown: {source_stop_queue.get('pending')} / {drain_end_queue.get('pending')} / {graceful_queue.get('pending')}",
        "", "## Failed acceptance conditions", ""]
    failures = clean.get("failed_conditions") or []
    lines.extend([f"- `{item}`" for item in failures] or ["- None"])
    lines += ["", "This report contains only allowlisted, sanitized measurements."
        " Real Supabase validation remains pending owner review and a separately authorized run.", ""]
    markdown.write_text("\n".join(lines), encoding="utf-8")
    markdown.chmod(0o600)
    return clean


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--report", required=True)
    parser.add_argument("--tested-commit", required=True)
    args = parser.parse_args()
    report_path = Path(args.report)
    raw = _new_report(args)
    if not re.fullmatch(r"[0-9a-f]{40}", args.tested_commit):
        raw.update({"status": "blocked", "passed": False, "tested_commit": "",
            "failure_category": "tested_commit_invalid",
            "failed_conditions": ["tested_commit_invalid"],
            "scenario_results": _blocked_scenarios("blocked")})
    else:
        raw["_active_failure_stage"] = "runner_initialization"
        try:
            raw = run(args, report=raw)
        except BaseException as exc:
            existing_stage = raw.get("failure_stage")
            if isinstance(existing_stage, str) and existing_stage in PHASE252_MQTT_FAILURE_STAGES:
                # A cleanup/reporting error after an already recorded workload failure is secondary.
                # Keep the original failure fields and startup evidence intact.
                raw["status"] = "failed"
                raw["passed"] = False
                diagnostic = raw.get("startup_diagnostic")
                if isinstance(diagnostic, dict):
                    diagnostic["workload_started"] = raw.get("workload_started") is True
                    if isinstance(raw.get("cleanup_attempted"), bool):
                        diagnostic["cleanup_attempted"] = raw["cleanup_attempted"]
                    diagnostic["cleanup_succeeded"] = raw.get("cleanup_succeeded") \
                        if isinstance(raw.get("cleanup_succeeded"), bool) else None
            else:
                stage = raw.get("_active_failure_stage")
                if not isinstance(stage, str) or stage not in PHASE252_MQTT_FAILURE_STAGES:
                    stage = "runner_initialization"
                exception_class = type(exc).__name__
                if stage == "runner_imports" and re.fullmatch(
                        r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
                    raw["failure_category"] = exception_class
                    raw["failure_code"] = "runner_import_failed"
                else:
                    raw["failure_category"] = (
                        "runner_cleanup_failed" if stage == "runner_cleanup" else "runner_startup_failed")
                    safe_message = _safe_exception_message(exc)
                    raw["failure_code"] = (safe_message
                        if safe_message in PHASE252_MQTT_FAILURE_CODES else None)
                raw.update({"status": "failed", "passed": False,
                    "failure_stage": stage,
                    "failed_conditions": ["workload_or_evidence_incomplete"]})
                if raw.get("workload_started") is not True:
                    try:
                        raw["startup_diagnostic"] = _runner_startup_diagnostic(
                            exc, stage=stage, report=raw,
                            cleanup_attempted=raw.get("cleanup_attempted") is True)
                    except BaseException:
                        raw["startup_diagnostic"] = {
                            "stage": stage if stage in PHASE252_MQTT_STARTUP_DIAGNOSTIC_STAGES
                                else "runner_initialization",
                            "exception_class": exception_class if re.fullmatch(
                                r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class) else "Exception",
                            "missing_internal_module": None,
                            "source_function": None,
                            "source_line": None,
                            "workload_started": False,
                            "cleanup_attempted": raw.get("cleanup_attempted") is True,
                            "cleanup_succeeded": raw.get("cleanup_succeeded")
                                if isinstance(raw.get("cleanup_succeeded"), bool) else None,
                            "tested_commit": raw.get("tested_commit"),
                            "github_run_id": raw.get("github_run_id"),
                            "github_run_attempt": raw.get("github_run_attempt"),
                        }
        raw.pop("_active_failure_stage", None)
    try:
        clean = write_report(raw, report_path)
    except BaseException:
        # Fall back through the same strict field allowlist and preserve the primary startup
        # diagnostic; never replace it with a raw reporting or cleanup exception message.
        fallback = _new_report(args)
        for key in ("run_id", "github_run_id", "github_run_attempt", "tested_commit",
                    "failure_category", "failure_code", "failure_stage", "startup_diagnostic",
                    "workload_started", "cleanup_attempted", "cleanup_succeeded",
                    "scoped_cleanup_succeeded", "scenario_results", "final_queue_measurements"):
            if key in raw:
                fallback[key] = raw[key]
        fallback.update({"status": "failed", "passed": False,
            "failed_conditions": raw.get("failed_conditions") or ["report_sanitization_failed"]})
        if fallback.get("startup_diagnostic") is None:
            fallback["failure_category"] = "report_sanitization_failed"
            fallback["failure_code"] = None
            fallback["failure_stage"] = raw.get("failure_stage")
        try:
            clean = sanitize_gateway_mqtt(fallback, requested=True)
            encoded = json.dumps(clean, indent=2, sort_keys=True, allow_nan=False)
            if len(encoded.encode("utf-8")) > REPORT_MAX_BYTES or REPORT_FORBIDDEN.search(encoded):
                return 1
            report_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            temporary = report_path.with_suffix(report_path.suffix + ".tmp")
            temporary.write_text(encoded + "\n", encoding="utf-8")
            temporary.chmod(0o600)
            temporary.replace(report_path)
            report_path.chmod(0o600)
            markdown_path = report_path.with_suffix(".md")
            markdown_path.write_text(
                "# Phase 2.5.2 MQTT acceptance\n\n- Status: **FAILED**\n"
                "- Workload evidence was not accepted; sanitized startup evidence is retained in JSON.\n",
                encoding="utf-8")
            markdown_path.chmod(0o600)
            return 1
        except BaseException:
            return 1
    return 0 if clean.get("passed") is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
