#!/usr/bin/env python3
"""Phase 2.3.2: real Gateway/SQLite historical backlog with concurrent live OPC UA samples.

Cloud writes are confined to the fixed Phase 2.3.1 synthetic fixture. The Gateway sends only
through the production FastAPI HTTP endpoint; this runner opens no runtime-role PostgreSQL engine.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from datetime import datetime, timezone
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from backend.scripts.cloud_ci_roles import GATEWAY, MACHINES, PROJECT_REF, TENANT_A, FACTORY
from gateway_backlog_harness import (
    ACTIVE_DEADLINE_SECONDS, BATCH_SIZE, DRAIN_TIMEOUT_SECONDS, HISTORICAL_COUNT,
    LIVE_MINIMUM_COUNT, LIVE_WINDOW_SECONDS, POLL_INTERVAL_SECONDS, SENDER_CONCURRENCY,
    queue_snapshot, run_gateway_backlog, seed_historical_queue, timing_aggregates,
)

REPORT_FIELDS = (
    "test", "project_ref", "profile", "status", "passed", "duration_seconds", "failed_conditions", "failure_category",
    "historical_source_count", "live_source_count", "total_source_ids", "independent_live_manifest_count",
    "source_manifest_witness_mismatch_count", "historical_timestamps_precede_live",
    "historical_acknowledged",
    "live_acknowledged", "attempted_unique_ids", "acked_unique_ids", "persisted_telemetry_ids",
    "persisted_receipt_ids", "duplicate_database_rows", "idempotent_duplicate_acknowledgements",
    "missing_ids", "unknown_ids", "unsent_ids", "unresolved_ids", "source_ids_reconciled",
    "initial_queue_count", "initial_history_pending", "initial_live_pending", "ending_queue_count",
    "pending_queue_count", "history_pending_count", "live_pending_count", "in_flight_count",
    "blocked_queue_count", "failed_queue_count", "peak_history_queue_depth", "peak_live_queue_depth",
    "peak_in_flight_batches", "gateway_started", "gateway_process_exit_zero", "gateway_shutdown_graceful",
    "gateway_active_duration_seconds", "live_generation_window_seconds", "http_errors", "retry_count",
    "configured_live_window_seconds",
    "live_generation_minimum_count", "sampling_interval_target_seconds", "sampling_interval_p50_seconds",
    "sampling_interval_p95_seconds", "sampling_delay_p50_ms", "sampling_delay_p95_ms",
    "live_source_to_ack_p50_ms", "live_source_to_ack_p95_ms", "live_source_to_database_p50_ms",
    "source_sampling_gap_count", "ack_delivery_gap_count", "db_arrival_gap_count",
    "demoted_message_count", "live_delivery_delays", "live_ack_over_10s_count",
    "lane_transition_message_count_by_reason", "initial_lane_assignment_count",
    "delivery_claimed_by_lane", "server_receive_timestamp_count",
    "gateway_stage_durations_ms", "api_reported_stage_durations_ms",
    "gateway_source_read_to_ack_observation_count", "gateway_source_read_to_ack_source_count",
    "gateway_source_read_to_ack_cardinality_ratio", "polling_diagnostics_ms",
    "live_origin_peak_pending_count", "live_origin_oldest_pending_age_seconds_max",
    "latest_snapshot_update_gap_count", "latest_snapshot_age_ms", "per_machine_latest_state_gaps",
    "clock_or_stamp_anomaly_count", "clock_uncertainty_ms", "timing_coverage_notes",
    "real_supabase_execution", "supavisor_behavior_verified",
    "live_source_to_database_p95_ms", "live_gateway_to_database_p50_ms", "live_gateway_to_database_p95_ms",
    "historical_source_to_database_p50_ms", "historical_source_to_database_p95_ms",
    "live_delivery_gap_count", "historical_ack_throughput_per_second", "live_ack_throughput_per_second",
    "time_to_first_historical_ack_seconds", "time_to_final_historical_ack_seconds",
    "historical_backlog_drain_seconds", "final_queue_drain_seconds", "server_settlement",
    "settlement_started_requests", "settlement_completed_requests", "machine_snapshot_count",
    "snapshots_match_latest_live", "historical_ack_after_newer_live_count",
    "machines_with_late_history_after_live", "late_history_snapshot_guard_verified",
    "cleanup_attempted", "cleanup_succeeded", "runtime_connection_budget",
    "proposed_latency_thresholds", "actual_supavisor_validation",
)


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, max(0, int((len(ordered) - 1) * fraction)))], 3)


def _utc(value) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _write_reports(report: dict) -> None:
    path = Path(os.getenv("ERPSON_CLOUD_GATEWAY_BACKLOG_REPORT", "/tmp/gateway-backlog-report.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    safe = {key: report.get(key) for key in REPORT_FIELDS}
    json_tmp = path.with_suffix(path.suffix + ".tmp")
    json_tmp.write_text(json.dumps(safe, indent=2, sort_keys=True, allow_nan=False), encoding="utf-8")
    json_tmp.chmod(0o600)
    json_tmp.replace(path)
    md_path = path.with_suffix(".md")
    lines = ["# Phase 2.3.2 Gateway historical backlog E2E", "",
             f"- Result: **{'PASS' if safe.get('passed') else 'FAIL'}**",
             f"- Failure category: `{safe.get('failure_category') or 'none'}`", "",
             "## Workload and integrity", ""]
    for key, label in (
        ("historical_source_count", "Historical source messages"), ("live_source_count", "Live source messages"),
        ("attempted_unique_ids", "Attempted unique IDs"), ("acked_unique_ids", "ACKed unique IDs"),
        ("persisted_telemetry_ids", "Persisted telemetry IDs"), ("persisted_receipt_ids", "Persisted receipt IDs"),
        ("missing_ids", "Missing IDs"), ("unknown_ids", "Unknown IDs"), ("duplicate_database_rows", "Duplicate database rows"),
        ("ending_queue_count", "Ending Gateway queue"), ("server_settlement", "Server settlement"),
        ("cleanup_succeeded", "Scoped cleanup"),
    ):
        lines.append(f"- {label}: `{safe.get(key)}`")
    lines.extend(["", "## Timing and connection budget", ""])
    for key, label in (
        ("historical_ack_throughput_per_second", "Historical ACK throughput (messages/s)"),
        ("historical_backlog_drain_seconds", "Historical backlog drain (s)"),
        ("live_source_to_ack_p95_ms", "Live source-to-ACK P95 (ms)"),
        ("live_source_to_database_p95_ms", "Live source-to-database P95 (ms)"),
        ("sampling_interval_p95_seconds", "Sampling interval P95 (s)"),
        ("sampling_delay_p95_ms", "Sampling delay P95 (ms)"),
        ("gateway_source_read_to_ack_observation_count", "Per-source read-to-ACK observations"),
        ("gateway_source_read_to_ack_source_count", "Source-read population"),
        ("gateway_source_read_to_ack_cardinality_ratio", "Read-to-ACK observations per source"),
        ("polling_diagnostics_ms", "OPC UA read and poll scheduling diagnostics"),
        ("final_queue_drain_seconds", "Final shutdown queue drain (s)"),
        ("runtime_connection_budget", "Runtime connection budget"),
    ):
        lines.append(f"- {label}: `{safe.get(key)}`")
    lines.extend(["", "## Freshness, gaps, and evidence scope", "",
        f"- Source sampling / ACK delivery / database arrival gap counts: `{safe.get('source_sampling_gap_count')}` / `{safe.get('ack_delivery_gap_count')}` / `{safe.get('db_arrival_gap_count')}`",
        f"- Latest snapshot source age (ms) / per-machine aggregate: `{safe.get('latest_snapshot_age_ms')}` / `{safe.get('per_machine_latest_state_gaps')}`",
        f"- Clock/stamp anomalies / uncertainty (ms): `{safe.get('clock_or_stamp_anomaly_count')}` / `{safe.get('clock_uncertainty_ms')}`",
        f"- Real Supabase execution / Supavisor behavior independently verified: `{safe.get('real_supabase_execution')}` / `{safe.get('supavisor_behavior_verified')}`",
        f"- Measurement coverage: {safe.get('timing_coverage_notes')}",
        "", "## Proposed backlog latency thresholds", "",
                  "The repository has no previously approved Gateway-backlog latency gate. The values below are explicit proposals, not owner-approved thresholds; CI reports measurements and gates only the fixed bounded deadline and integrity requirements.", "",
                  f"```json\n{json.dumps(safe.get('proposed_latency_thresholds'), indent=2, sort_keys=True)}\n```", "",
                  "This test uses a local OPC UA simulator, the production Gateway queue/sender, and the real FastAPI endpoint. Disposable PostgreSQL CI is not live Supavisor evidence.", ""])
    md_tmp = md_path.with_suffix(md_path.suffix + ".tmp")
    md_tmp.write_text("\n".join(lines), encoding="utf-8")
    md_tmp.chmod(0o600)
    md_tmp.replace(md_path)


def _runtime_budget_report() -> dict:
    from cloud_integration_report import sanitize_connection_budget
    pool_size = int(os.getenv("ERPSON_DB_POOL_SIZE", "-1"))
    overflow = int(os.getenv("ERPSON_DB_MAX_OVERFLOW", "-1"))
    reserved = int(os.getenv("ERPSON_DB_RESERVED_CONNECTIONS", "-1"))
    additional = int(os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET", "-1"))
    report = {"role_limit": 4, "api_pool_size": pool_size, "max_overflow": overflow,
        "reserved_connections": reserved, "other_runtime_clients": additional,
        "planned": pool_size + overflow + additional + reserved, "api_process_count": 1,
        "gateway_direct_database_clients": 0, "preflight_engine_reused": True}
    observed = sanitize_connection_budget(os.getenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", ""))
    safe_keys = ("within_role_limit", "initial_external_session_count",
        "maximum_external_session_count_over_window", "observed_other_runtime_connections",
        "api_owned_runtime_connections", "unverified_api_label_connections",
        "additional_runtime_owned_connections", "unverified_additional_runtime_connections",
        "initial_planned_connection_budget", "final_planned_connection_budget",
        "budget_observation_samples", "budget_observation_window_ms")
    if observed.get("available"):
        report["preflight_observation"] = {key: observed[key] for key in safe_keys if key in observed}
    return report


def _blocked_report() -> dict:
    return {"test": "gateway_historical_backlog_with_live_opcua", "project_ref": PROJECT_REF,
            "profile": "phase232_gateway_backlog", "status": "blocked", "passed": False,
            "failed_conditions": ["workload_not_started"], "failure_category": None, "duration_seconds": None,
            "real_supabase_execution": False, "supavisor_behavior_verified": False,
            "source_sampling_gap_count": None, "ack_delivery_gap_count": None, "db_arrival_gap_count": None,
            "latest_snapshot_update_gap_count": None, "latest_snapshot_age_ms": None,
            "per_machine_latest_state_gaps": None, "clock_or_stamp_anomaly_count": None,
            "clock_uncertainty_ms": None, "timing_coverage_notes": "not measured",
            "historical_source_count": 0, "live_source_count": 0, "total_source_ids": 0,
            "historical_timestamps_precede_live": False,
            "historical_acknowledged": 0, "live_acknowledged": 0, "attempted_unique_ids": 0,
            "acked_unique_ids": 0, "persisted_telemetry_ids": 0, "persisted_receipt_ids": 0,
            "duplicate_database_rows": 0, "idempotent_duplicate_acknowledgements": 0,
            "missing_ids": None, "unknown_ids": None, "unsent_ids": None, "unresolved_ids": None,
            "source_ids_reconciled": False, "initial_queue_count": 0, "initial_history_pending": 0,
            "initial_live_pending": 0, "ending_queue_count": None, "pending_queue_count": None,
            "history_pending_count": None, "live_pending_count": None, "in_flight_count": None,
            "blocked_queue_count": None, "failed_queue_count": None, "peak_history_queue_depth": None,
            "peak_live_queue_depth": None, "peak_in_flight_batches": None, "gateway_started": False,
            "gateway_process_exit_zero": False, "gateway_shutdown_graceful": False,
            "gateway_active_duration_seconds": None, "live_generation_window_seconds": None,
            "http_errors": 0, "retry_count": 0,
            "configured_live_window_seconds": LIVE_WINDOW_SECONDS, "live_generation_minimum_count": LIVE_MINIMUM_COUNT,
            "sampling_interval_target_seconds": POLL_INTERVAL_SECONDS, "sampling_interval_p50_seconds": None,
            "sampling_interval_p95_seconds": None, "sampling_delay_p50_ms": None, "sampling_delay_p95_ms": None,
            "live_source_to_ack_p50_ms": None, "live_source_to_ack_p95_ms": None,
            "live_source_to_database_p50_ms": None, "live_source_to_database_p95_ms": None,
            "live_gateway_to_database_p50_ms": None, "live_gateway_to_database_p95_ms": None,
            "live_delivery_gap_count": None, "historical_ack_throughput_per_second": None,
            "live_ack_throughput_per_second": None, "time_to_first_historical_ack_seconds": None,
            "time_to_final_historical_ack_seconds": None, "historical_backlog_drain_seconds": None,
            "final_queue_drain_seconds": None, "server_settlement": False,
            "settlement_started_requests": 0, "settlement_completed_requests": 0,
            "machine_snapshot_count": 0, "snapshots_match_latest_live": False,
            "historical_ack_after_newer_live_count": 0, "machines_with_late_history_after_live": 0,
            "late_history_snapshot_guard_verified": False,
            "cleanup_attempted": False, "cleanup_succeeded": None,
            "runtime_connection_budget": {"role_limit": 4, "api_pool_size": 3, "max_overflow": 0,
                "reserved_connections": 1, "other_runtime_clients": 0, "planned": 4},
            "proposed_latency_thresholds": {"historical_drain_seconds_max": 600,
                "historical_throughput_messages_per_second_min": 5.833,
                "live_source_to_ack_p95_ms_max": 10000, "sampling_delay_p95_ms_max": 250,
                "status": "proposal_not_owner_approved"}, "actual_supavisor_validation": False}


async def _settle_api(api_url: str, token: str, run_id: str, timeout: float = 60.0) -> dict:
    import httpx
    headers = {"X-Gateway-Token": token, "Tenant-Id": TENANT_A,
               "Factory-Id": FACTORY, "Gateway-Id": GATEWAY}
    endpoint = api_url.rstrip("/") + "/api/telemetry/ingest/benchmark-settlement"
    deadline = time.monotonic() + timeout
    started = completed = 0
    while time.monotonic() < deadline:
        try:
            with httpx.Client(timeout=5) as client:
                first = client.get(endpoint, params={"run_id": run_id, "expected_requests": 0}, headers=headers)
                first.raise_for_status()
                data = first.json()
                started = int(data.get("started", 0)); completed = int(data.get("completed", 0))
                second = client.get(endpoint, params={"run_id": run_id, "expected_requests": started}, headers=headers)
                second.raise_for_status()
                data = second.json()
                started = int(data.get("started", 0)); completed = int(data.get("completed", 0))
                if data.get("settled") is True and completed == started and int(data.get("active", -1)) == 0:
                    return {"settled": True, "started": started, "completed": completed}
        except Exception:
            pass
        await asyncio.sleep(0.5)
    return {"settled": False, "started": started, "completed": completed}


def _database_reconcile(cleanup, generated_ids: set[str], started_at: datetime):
    from sqlalchemy import func, select
    from backend.app.models import GatewayHealth, MachineLatestValue, Telemetry, TelemetryIngestionReceipt

    telemetry_rows = []
    receipt_ids: set[str] = set()
    duplicate_rows = 0
    health_ids: set[str] = set()
    snapshots = {}
    run_rows = []
    with cleanup.Session() as db:
        if generated_ids:
            query_ids = list(generated_ids)
            telemetry_rows = db.scalars(select(Telemetry).where(
                Telemetry.tenant_id == TENANT_A, Telemetry.factory_id == FACTORY,
                Telemetry.gateway_id == GATEWAY, Telemetry.message_id.in_(query_ids))).all()
            receipt_ids = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                TelemetryIngestionReceipt.tenant_id == TENANT_A,
                TelemetryIngestionReceipt.factory_id == FACTORY,
                TelemetryIngestionReceipt.gateway_id == GATEWAY,
                TelemetryIngestionReceipt.message_id.in_(query_ids))).all())
            duplicate_group_sizes = db.scalars(select(func.count()).select_from(Telemetry).where(
                Telemetry.message_id.in_(query_ids)).group_by(Telemetry.message_id).having(func.count() > 1)).all()
            duplicate_rows = sum(max(0, int(size) - 1) for size in duplicate_group_sizes)
            # Independent run-window rows detect unexpected IDs without using insert/receipt counts
            # to construct the generated-ID manifest.
            run_rows = db.scalars(select(Telemetry).where(
                Telemetry.tenant_id == TENANT_A, Telemetry.factory_id == FACTORY,
                Telemetry.gateway_id == GATEWAY, Telemetry.received_at >= started_at)).all()
        health_ids = set(db.scalars(select(GatewayHealth.id).where(
            GatewayHealth.tenant_id == TENANT_A, GatewayHealth.gateway_id == GATEWAY,
            GatewayHealth.observed_at >= started_at)).all())
        snapshots = {row.machine_id: row for row in db.scalars(select(MachineLatestValue).where(
            MachineLatestValue.tenant_id == TENANT_A, MachineLatestValue.factory_id == FACTORY,
            MachineLatestValue.gateway_id == GATEWAY, MachineLatestValue.machine_id.in_(MACHINES))).all()}
    persisted_ids = {row.message_id for row in telemetry_rows}
    run_window_ids = {row.message_id for row in run_rows}
    cleanup.record([{"message_id": item} for item in generated_ids | run_window_ids])
    cleanup.record_health_ids(health_ids)
    return telemetry_rows, receipt_ids, persisted_ids, run_window_ids, duplicate_rows, snapshots, health_ids


def _measure(report: dict, run: dict, history_ids: set[str], started_epoch: float,
             telemetry_rows, receipt_ids: set[str], persisted_ids: set[str], run_window_ids: set[str],
             duplicate_rows: int, snapshots: dict, settlement: dict) -> None:
    queue = run["sqlite"]
    clock_anomalies = [0]

    def clock_delta_ms(start_epoch: float | None, end_epoch: float | None) -> float | None:
        if start_epoch is None or end_epoch is None:
            return None
        value = (end_epoch - start_epoch) * 1000
        if value < 0:
            clock_anomalies[0] += 1
            return None
        return value

    def count_time_gaps(values: list[float], threshold_seconds: float) -> int:
        ordered = sorted(values)
        return sum(1 for left, right in zip(ordered, ordered[1:])
                   if right - left > threshold_seconds)
    generated = queue.get("generated_ids", set())
    attempted = queue.get("attempted_ids", set())
    acked = queue.get("acknowledged_ids", set())
    remaining = queue.get("outbound_ids", set()) | queue.get("error_ids", set())
    rows_by_id = {row.message_id: row for row in telemetry_rows}
    ack_times = {}
    duplicate_acks = 0
    retry_count = 0
    for event, message_id, recorded_at in queue.get("audit", []):
        if event in {"acknowledged", "duplicate_ack"}:
            ack_times[message_id] = float(recorded_at)
            duplicate_acks += int(event == "duplicate_ack")
        elif event == "retry":
            retry_count += 1
    live_ids = generated - history_ids
    hist_acked_times = sorted(ack_times[item] for item in history_ids if item in ack_times)
    live_acked_times = sorted(ack_times[item] for item in live_ids if item in ack_times)
    hist_elapsed = (hist_acked_times[-1] - hist_acked_times[0]) if len(hist_acked_times) > 1 else 0.0
    live_elapsed = (live_acked_times[-1] - live_acked_times[0]) if len(live_acked_times) > 1 else 0.0
    live_source_ack = []
    live_source_db = []
    live_gateway_db = []
    historical_source_db = []
    per_machine = {machine_id: [] for machine_id in MACHINES}
    for message_id in history_ids:
        row = rows_by_id.get(message_id)
        if row is not None:
            stamp = _utc(row.timestamp)
            persisted = _utc(row.received_at)
            if stamp and persisted:
                delta = clock_delta_ms(stamp.timestamp(), persisted.timestamp())
                if delta is not None: historical_source_db.append(delta)
    for message_id in live_ids:
        row = rows_by_id.get(message_id)
        ack_time = ack_times.get(message_id)
        if row is not None:
            stamp = _utc(row.timestamp)
            persisted = _utc(row.received_at)
            gateway_received = _utc(row.gateway_received_at)
            if stamp and persisted:
                delta = clock_delta_ms(stamp.timestamp(), persisted.timestamp())
                if delta is not None: live_source_db.append(delta)
                per_machine.setdefault(row.machine_id, []).append(stamp.timestamp())
            if stamp and ack_time:
                delta = clock_delta_ms(stamp.timestamp(), ack_time)
                if delta is not None: live_source_ack.append(delta)
            if gateway_received and persisted:
                delta = clock_delta_ms(gateway_received.timestamp(), persisted.timestamp())
                if delta is not None: live_gateway_db.append(delta)
    intervals = []
    delays = []
    source_sampling_gap_count = 0
    source_sampling_gaps_by_machine = {}
    for machine_id, stamps in per_machine.items():
        stamps.sort()
        machine_gaps = 0
        for left, right in zip(stamps, stamps[1:]):
            interval = right - left
            intervals.append(interval)
            delays.append((interval - POLL_INTERVAL_SECONDS) * 1000)
            machine_gaps += int(interval > POLL_INTERVAL_SECONDS * 1.5)
        source_sampling_gaps_by_machine[machine_id] = machine_gaps
        source_sampling_gap_count += machine_gaps
    ack_times_by_machine = {}
    db_arrivals_by_machine = {}
    for message_id in live_ids:
        row = rows_by_id.get(message_id)
        if row is None: continue
        if message_id in ack_times:
            ack_times_by_machine.setdefault(row.machine_id, []).append(ack_times[message_id])
        received = _utc(row.received_at)
        if received:
            db_arrivals_by_machine.setdefault(row.machine_id, []).append(received.timestamp())
    ack_delivery_gap_count = sum(count_time_gaps(values, POLL_INTERVAL_SECONDS * 1.5)
                                 for values in ack_times_by_machine.values())
    db_arrival_gap_count = sum(count_time_gaps(values, POLL_INTERVAL_SECONDS * 1.5)
                                for values in db_arrivals_by_machine.values())
    history_source_to_ack = []
    for item in history_ids:
        delta = clock_delta_ms(started_epoch, ack_times.get(item))
        if delta is not None: history_source_to_ack.append(delta)
    first_history = hist_acked_times[0] - started_epoch if hist_acked_times else None
    final_history = hist_acked_times[-1] - started_epoch if hist_acked_times else None
    monitor = run.get("monitor", [])
    hist_peak = max((item.get("history") or 0 for item in monitor), default=HISTORICAL_COUNT)
    live_peak = max((item.get("live") or 0 for item in monitor), default=0)
    inflight_peak = max((item.get("in_flight_batches") or 0 for item in monitor), default=0)
    missing = generated - persisted_ids
    unknown = persisted_ids - generated
    unsent = generated - attempted
    unresolved = generated - (acked | remaining)
    historical_source_times = [_utc(rows_by_id[item].timestamp) for item in history_ids if item in rows_by_id]
    live_source_times = [_utc(rows_by_id[item].timestamp) for item in live_ids if item in rows_by_id]
    timestamps_precede = (len(historical_source_times) == HISTORICAL_COUNT and bool(live_source_times)
        and max(historical_source_times) < min(live_source_times))
    expected_machine_latest = {}
    for row in telemetry_rows:
        if row.message_id in live_ids:
            previous = expected_machine_latest.get(row.machine_id)
            if previous is None or _utc(row.timestamp) > _utc(previous.timestamp):
                expected_machine_latest[row.machine_id] = row
    snapshots_match = len(expected_machine_latest) == 3 and all(
        machine in snapshots and snapshots[machine].message_id == expected.message_id
        for machine, expected in expected_machine_latest.items())
    live_rows_by_machine = {}
    for row in telemetry_rows:
        if row.message_id in live_ids:
            live_rows_by_machine.setdefault(row.machine_id, []).append(row)
    snapshot_update_gaps_by_machine = {}
    for machine_id, machine_rows in live_rows_by_machine.items():
        machine_rows.sort(key=lambda row: _utc(row.received_at) or datetime.min.replace(tzinfo=timezone.utc))
        latest_source_stamp = None
        update_arrivals = []
        for row in machine_rows:
            source_stamp = _utc(row.timestamp)
            received_stamp = _utc(row.received_at)
            if source_stamp and (latest_source_stamp is None or source_stamp > latest_source_stamp):
                latest_source_stamp = source_stamp
                if received_stamp: update_arrivals.append(received_stamp.timestamp())
        snapshot_update_gaps_by_machine[machine_id] = count_time_gaps(
            update_arrivals, POLL_INTERVAL_SECONDS * 1.5)
    latest_snapshot_update_gap_count = sum(snapshot_update_gaps_by_machine.values())
    now_epoch = datetime.now(timezone.utc).timestamp()
    latest_ages = {}
    for index, machine_id in enumerate(MACHINES, start=1):
        snapshot = snapshots.get(machine_id)
        snapshot_stamp = _utc(snapshot.timestamp) if snapshot is not None else None
        age = clock_delta_ms(snapshot_stamp.timestamp(), now_epoch) if snapshot_stamp else None
        latest_ages[f"machine_{index}"] = {
            "latest_snapshot_age_ms": round(age, 3) if age is not None else None,
            "source_sampling_gap_count": source_sampling_gaps_by_machine.get(machine_id),
            "snapshot_update_gap_count": snapshot_update_gaps_by_machine.get(machine_id),
        }
    late_history_machines = set()
    late_history_count = 0
    for history_id in history_ids:
        history_row = rows_by_id.get(history_id)
        ack_epoch = ack_times.get(history_id)
        if history_row is None or ack_epoch is None:
            continue
        history_stamp = _utc(history_row.timestamp)
        for live_row in live_rows_by_machine.get(history_row.machine_id, []):
            live_stamp = _utc(live_row.timestamp)
            live_ack_epoch = ack_times.get(live_row.message_id)
            history_received_at = _utc(history_row.received_at)
            live_received_at = _utc(live_row.received_at)
            if (history_stamp and live_stamp and live_stamp > history_stamp
                    and live_ack_epoch is not None and live_ack_epoch <= ack_epoch
                    and history_received_at and live_received_at and live_received_at <= history_received_at):
                late_history_count += 1
                late_history_machines.add(history_row.machine_id)
                break
    active_duration = float(run.get("active_elapsed_seconds", 0))
    report.update({
        "historical_source_count": len(history_ids), "live_source_count": len(live_ids),
        "total_source_ids": len(generated), "historical_timestamps_precede_live": timestamps_precede,
        "historical_acknowledged": len(acked & history_ids),
        "live_acknowledged": len(acked & live_ids), "attempted_unique_ids": len(attempted),
        "acked_unique_ids": len(acked), "persisted_telemetry_ids": len(persisted_ids),
        "persisted_receipt_ids": len(receipt_ids), "duplicate_database_rows": duplicate_rows,
        "idempotent_duplicate_acknowledgements": duplicate_acks, "missing_ids": len(missing),
        "unknown_ids": len(unknown), "unsent_ids": len(unsent), "unresolved_ids": len(unresolved),
        "source_ids_reconciled": bool(generated == (acked | remaining) and generated >= history_ids),
        "ending_queue_count": queue.get("total"), "pending_queue_count": queue.get("total"),
        "history_pending_count": queue.get("history"), "live_pending_count": queue.get("live"),
        "in_flight_count": queue.get("in_flight"), "blocked_queue_count": queue.get("blocked"),
        "failed_queue_count": queue.get("failed"), "peak_history_queue_depth": hist_peak,
        "peak_live_queue_depth": live_peak, "peak_in_flight_batches": inflight_peak,
        "gateway_started": run.get("gateway_started") is True,
        "gateway_process_exit_zero": run.get("process_exit_zero") is True,
        "gateway_shutdown_graceful": run.get("process_exit_zero") is True and not run.get("forced_termination"),
        "gateway_active_duration_seconds": active_duration,
        "http_errors": int(run.get("shutdown", {}).get("sender_http_errors", 0)),
        "retry_count": int(run.get("shutdown", {}).get("sender_retry_count", 0)),
        "live_generation_window_seconds": run.get("live_generation_window_seconds"),
        "configured_live_window_seconds": LIVE_WINDOW_SECONDS,
        "live_generation_minimum_count": LIVE_MINIMUM_COUNT,
        "sampling_interval_target_seconds": POLL_INTERVAL_SECONDS,
        "sampling_interval_p50_seconds": _percentile(intervals, .50),
        "sampling_interval_p95_seconds": _percentile(intervals, .95),
        "sampling_delay_p50_ms": _percentile(delays, .50),
        "sampling_delay_p95_ms": _percentile(delays, .95),
        "live_source_to_ack_p50_ms": _percentile(live_source_ack, .50),
        "live_source_to_ack_p95_ms": _percentile(live_source_ack, .95),
        "live_source_to_database_p50_ms": _percentile(live_source_db, .50),
        "live_source_to_database_p95_ms": _percentile(live_source_db, .95),
        "live_gateway_to_database_p50_ms": _percentile(live_gateway_db, .50),
        "live_gateway_to_database_p95_ms": _percentile(live_gateway_db, .95),
        "historical_source_to_database_p50_ms": _percentile(historical_source_db, .50),
        "historical_source_to_database_p95_ms": _percentile(historical_source_db, .95),
        "source_sampling_gap_count": source_sampling_gap_count,
        "ack_delivery_gap_count": ack_delivery_gap_count,
        "db_arrival_gap_count": db_arrival_gap_count,
        "latest_snapshot_update_gap_count": latest_snapshot_update_gap_count,
        "latest_snapshot_age_ms": max((item["latest_snapshot_age_ms"] for item in latest_ages.values()
                                        if item["latest_snapshot_age_ms"] is not None), default=None),
        "per_machine_latest_state_gaps": latest_ages,
        "live_delivery_gap_count": ack_delivery_gap_count,
        "clock_or_stamp_anomaly_count": clock_anomalies[0],
        "clock_uncertainty_ms": None,
        "timing_coverage_notes": "Gateway stages use monotonic clocks; FastAPI reports per-batch auth/pool/transaction/commit durations and server-receive UTC. Latest-snapshot update gaps/ages are inferred from persisted source timestamps and DB arrival times; cross-host clock uncertainty remains unmeasured. API durations are batch-level mapped to each message.",
        "historical_ack_throughput_per_second": round(len(acked & history_ids) / hist_elapsed, 3) if hist_elapsed > 0 else None,
        "live_ack_throughput_per_second": round(len(acked & live_ids) / live_elapsed, 3) if live_elapsed > 0 else None,
        "time_to_first_historical_ack_seconds": round(first_history, 3) if first_history is not None else None,
        "time_to_final_historical_ack_seconds": round(final_history, 3) if final_history is not None else None,
        "historical_backlog_drain_seconds": round(final_history, 3) if final_history is not None else None,
        "final_queue_drain_seconds": run.get("shutdown", {}).get("queue_drain_duration_seconds"),
        "server_settlement": settlement.get("settled") is True,
        "settlement_started_requests": int(settlement.get("started", 0)),
        "settlement_completed_requests": int(settlement.get("completed", 0)),
        "machine_snapshot_count": len(snapshots), "snapshots_match_latest_live": snapshots_match,
        "historical_ack_after_newer_live_count": late_history_count,
        "machines_with_late_history_after_live": len(late_history_machines),
        "late_history_snapshot_guard_verified": len(late_history_machines) == len(MACHINES) and snapshots_match,
        "_generated_ids": generated, "_ack_ids": acked, "_history_ack_times": history_source_to_ack,
        "_run_window_ids": run_window_ids, "_retry_count": retry_count,
    })
    del active_duration


def _failed_conditions(report: dict, run: dict | None, sqlite_initial: dict | None) -> list[str]:
    failed = []
    if sqlite_initial is None or report.get("initial_queue_count") != HISTORICAL_COUNT:
        failed.append("initial_history_queue_not_3500")
    if report.get("historical_source_count") != HISTORICAL_COUNT:
        failed.append("historical_source_count_mismatch")
    if not report.get("historical_timestamps_precede_live"):
        failed.append("historical_timestamps_not_older_than_live")
    if (report.get("live_source_count") or 0) < LIVE_MINIMUM_COUNT:
        failed.append("live_generation_below_minimum")
    if (report.get("live_generation_window_seconds") or 0) < LIVE_WINDOW_SECONDS:
        failed.append("live_generation_window_short")
    if report.get("historical_acknowledged") != HISTORICAL_COUNT:
        failed.append("historical_ack_count_mismatch")
    if report.get("live_acknowledged") != report.get("live_source_count"):
        failed.append("live_ack_count_mismatch")
    if report.get("independent_live_manifest_count") != report.get("live_source_count"):
        failed.append("live_source_manifest_count_mismatch")
    if report.get("source_manifest_witness_mismatch_count") != 0:
        failed.append("live_source_manifest_witness_mismatch")
    if report.get("missing_ids") != 0: failed.append("missing_ids")
    if report.get("unknown_ids") != 0: failed.append("unknown_ids")
    if report.get("unsent_ids") != 0: failed.append("unsent_ids")
    if report.get("unresolved_ids") != 0: failed.append("unresolved_ids")
    if report.get("persisted_telemetry_ids") != report.get("total_source_ids"):
        failed.append("persisted_telemetry_count_mismatch")
    if report.get("persisted_receipt_ids") != report.get("total_source_ids"):
        failed.append("persisted_receipt_count_mismatch")
    if report.get("duplicate_database_rows") != 0: failed.append("duplicate_database_rows")
    if report.get("ending_queue_count") != 0: failed.append("queue_not_empty")
    if report.get("blocked_queue_count") != 0 or report.get("failed_queue_count") != 0:
        failed.append("blocked_or_failed_queue_not_empty")
    if report.get("in_flight_count") != 0: failed.append("in_flight_requests_remain")
    if not report.get("source_ids_reconciled"): failed.append("source_id_reconciliation_failed")
    if not report.get("server_settlement"): failed.append("server_settlement_failed")
    if not report.get("gateway_process_exit_zero"): failed.append("gateway_process_exit_nonzero")
    if not report.get("gateway_shutdown_graceful"): failed.append("gateway_shutdown_not_graceful")
    if report.get("http_errors") != 0: failed.append("http_errors_nonzero")
    if report.get("retry_count") != 0: failed.append("retry_count_nonzero")
    if run and run.get("outcome") != "healthy_window_and_history_complete": failed.append("workload_deadline_or_gateway_failure")
    if not report.get("snapshots_match_latest_live"): failed.append("latest_machine_snapshots_incorrect")
    if not report.get("late_history_snapshot_guard_verified"):
        failed.append("late_historical_snapshot_order_not_observed")
    if not report.get("cleanup_succeeded"): failed.append("scoped_cleanup_failed")
    return failed


def _is_real_supabase_database(database_url: str) -> bool:
    try:
        from sqlalchemy.engine import make_url
        host = (make_url(database_url).host or "").lower().rstrip(".")
        return host.endswith(".supabase.co") or host.endswith(".supabase.com")
    except Exception:
        return False


def main() -> int:
    report = _blocked_report()
    cleanup = None
    started_at = datetime.now(timezone.utc)
    report_started_monotonic = time.monotonic()
    run = None
    initial = None
    settlement = {"settled": False, "started": 0, "completed": 0}
    runtime_budget = report.get("runtime_connection_budget")
    try:
        if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1" or os.getenv("ERPSON_SUPABASE_PROJECT_REF") != PROJECT_REF:
            raise RuntimeError("preflight_scope_blocked")
        if os.getenv("ERPSON_CLOUD_GATEWAY_BACKLOG_E2E_ENABLED") != "1":
            raise RuntimeError("gateway_backlog_feature_gate_blocked")
        token = os.getenv("GATEWAY_TOKEN", "")
        if len(token) < 32 or not os.getenv("ERPSON_FIXTURE_DATABASE_URL"):
            raise RuntimeError("cloud_credentials_missing")
        report["real_supabase_execution"] = _is_real_supabase_database(os.environ["ERPSON_FIXTURE_DATABASE_URL"])
        report["supavisor_behavior_verified"] = False
        runtime_budget = _runtime_budget_report()
        report["runtime_connection_budget"] = runtime_budget
        if (runtime_budget["api_pool_size"] != 3 or runtime_budget["max_overflow"] != 0
                or runtime_budget["reserved_connections"] != 1 or runtime_budget["other_runtime_clients"] != 0
                or runtime_budget["planned"] != 4):
            raise RuntimeError("connection_budget_profile_mismatch")
        preflight_observation = runtime_budget.get("preflight_observation", {})
        if preflight_observation and preflight_observation.get("within_role_limit") is not True:
            raise RuntimeError("connection_budget_preflight_blocked")
        from phase231_mac_benchmark import FixtureCleanup
        config = {"tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY,
                  "machines": [{"machine_id": item, "tags": []} for item in MACHINES]}
        cleanup = FixtureCleanup(config, token, "phase231_ci")
        report["cleanup_attempted"] = True
        report["status"] = "running"
        run_id = uuid4().hex[:12]
        with tempfile.TemporaryDirectory(prefix="phase232-gateway-backlog-") as directory:
            temp = Path(directory)
            sqlite_path = temp / "gateway.sqlite3"
            manifest_path = temp / "historical-source-manifest.json"
            status_path = temp / "gateway-shutdown.json"
            config_path = temp / "gateway.json"
            log_path = temp / "gateway.log"
            history_ids = seed_historical_queue(sqlite_path, manifest_path, MACHINES,
                                                TENANT_A, FACTORY, GATEWAY)
            initial = queue_snapshot(sqlite_path, history_ids)
            report.update({"initial_queue_count": initial.get("total"),
                           "initial_history_pending": initial.get("history"),
                           "initial_live_pending": initial.get("live")})
            if len(history_ids) != HISTORICAL_COUNT or initial.get("total") != HISTORICAL_COUNT:
                raise RuntimeError("initial_queue_validation_failed")
            report["status"] = "delivering"
            started_at = datetime.now(timezone.utc)
            started_epoch = time.time()
            report["gateway_started"] = True  # fail closed until the bounded settlement check proves otherwise
            run = asyncio.run(run_gateway_backlog(sqlite_path=sqlite_path, manifest_path=manifest_path,
                config_path=config_path, status_path=status_path, gateway_log_path=log_path,
                api_url=os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000"), token=token,
                run_id=run_id, tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
                machine_ids=MACHINES))
            queue = run["sqlite"]
            stage_aggregates = timing_aggregates(queue)
            report["demoted_message_count"] = stage_aggregates["demoted_message_count"]
            report["lane_transition_message_count_by_reason"] = stage_aggregates["lane_transition_message_count_by_reason"]
            report["initial_lane_assignment_count"] = stage_aggregates["initial_lane_assignment_count"]
            report["delivery_claimed_by_lane"] = stage_aggregates["delivery_claimed_by_lane"]
            report["server_receive_timestamp_count"] = stage_aggregates["server_receive_timestamp_count"]
            report["gateway_stage_durations_ms"] = stage_aggregates["stages"]
            report["api_reported_stage_durations_ms"] = stage_aggregates["api_reported_stage_durations_ms"]
            source_read_count = stage_aggregates["source_read_message_count"]
            source_ack_count = stage_aggregates["stages"]["gateway_source_read_to_ack_ms"]["count"]
            report["gateway_source_read_to_ack_observation_count"] = source_ack_count
            report["gateway_source_read_to_ack_source_count"] = source_read_count
            report["gateway_source_read_to_ack_cardinality_ratio"] = (
                round(source_ack_count / source_read_count, 3) if source_read_count else None)
            report["polling_diagnostics_ms"] = stage_aggregates["polling_diagnostics_ms"]
            report["live_delivery_delays"] = stage_aggregates["delays"]
            report["live_ack_over_10s_count"] = stage_aggregates["delays"]["over_10s"]
            report["live_origin_peak_pending_count"] = run.get("live_origin_peak_pending_count")
            report["live_origin_oldest_pending_age_seconds_max"] = run.get("live_origin_oldest_pending_age_seconds_max")
            report["live_source_to_ack_p50_ms"] = stage_aggregates["stages"]["source_sample_to_ack_ms"]["p50"]
            report["live_source_to_ack_p95_ms"] = stage_aggregates["stages"]["source_sample_to_ack_ms"]["p95"]
            report["clock_or_stamp_anomaly_count"] = stage_aggregates["clock_or_stamp_anomaly_count"]
            report["timing_coverage_notes"] = stage_aggregates["coverage_note"]
            report["gateway_started"] = run.get("gateway_started") is True
            report["gateway_process_exit_zero"] = run.get("process_exit_zero") is True
            report["gateway_shutdown_graceful"] = run.get("process_exit_zero") is True and not run.get("forced_termination")
            report["gateway_active_duration_seconds"] = run.get("active_elapsed_seconds")
            report["live_generation_window_seconds"] = run.get("live_generation_window_seconds")
            generated_ids = set(queue.get("generated_ids", set()))
            report["historical_source_count"] = len(history_ids)
            report["live_source_count"] = len(generated_ids - history_ids)
            report["total_source_ids"] = len(generated_ids)
            report["independent_live_manifest_count"] = stage_aggregates["independent_source_manifest_count"]
            report["source_manifest_witness_mismatch_count"] = stage_aggregates["manifest_source_witness_mismatch_count"]
            # The queue audit and independent pre-delivery manifest, not successful DB inserts,
            # define the source-ID set. Register it before any compensation can run.
            cleanup.record([{"message_id": item} for item in (generated_ids | history_ids)])
            settlement = asyncio.run(_settle_api(os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000"),
                                                 token, run_id))
            if settlement["settled"]:
                reconciled = _database_reconcile(cleanup, generated_ids | history_ids, started_at)
                _measure(report, run, history_ids, started_epoch, *reconciled[:5],
                         reconciled[5], settlement)
            else:
                report.update({"server_settlement": False, "settlement_started_requests": settlement["started"],
                               "settlement_completed_requests": settlement["completed"],
                               "ending_queue_count": queue.get("total"), "pending_queue_count": queue.get("total"),
                               "history_pending_count": queue.get("history"), "live_pending_count": queue.get("live"),
                               "in_flight_count": queue.get("in_flight"), "blocked_queue_count": queue.get("blocked"),
                               "failed_queue_count": queue.get("failed"), "gateway_started": run.get("gateway_started"),
                               "gateway_process_exit_zero": run.get("process_exit_zero"),
                               "gateway_shutdown_graceful": run.get("process_exit_zero") and not run.get("forced_termination"),
                               "gateway_active_duration_seconds": run.get("active_elapsed_seconds"),
                               "live_generation_window_seconds": run.get("live_generation_window_seconds")})
                report["failure_category"] = "server_settlement_unconfirmed"
                # No reconciliation or cleanup races an unsettled server request.
            report["clock_or_stamp_anomaly_count"] = (
                int(report.get("clock_or_stamp_anomaly_count") or 0) + stage_aggregates["clock_or_stamp_anomaly_count"])
            report["live_source_to_ack_p50_ms"] = stage_aggregates["stages"]["source_sample_to_ack_ms"]["p50"]
            report["live_source_to_ack_p95_ms"] = stage_aggregates["stages"]["source_sample_to_ack_ms"]["p95"]
            report["runtime_connection_budget"] = runtime_budget
            report["proposed_latency_thresholds"] = {"historical_drain_seconds_max": 600,
                "historical_throughput_messages_per_second_min": 5.833,
                "live_source_to_ack_p95_ms_max": 10000, "sampling_delay_p95_ms_max": 250,
                "status": "proposal_not_owner_approved",
                "justification": "600-second bounded ceiling implies 3500/600=5.833 msg/s; live P95 10s is above the prior real HTTP burst P95 of 8.10s, with 25% headroom; sampling delay target is one eighth of the 2s period."}
            report["actual_supavisor_validation"] = False
            report["status"] = "reconciled" if settlement["settled"] else "settlement_unconfirmed"
            # Preserve sanitized evidence before the cleanup role can remove run rows.
            report["cleanup_succeeded"] = None
            report["failed_conditions"] = _failed_conditions(report, run, initial)
            report["passed"] = False
            report["duration_seconds"] = round(time.monotonic() - report_started_monotonic, 3)
            _write_reports(report)
            if settlement["settled"]:
                try:
                    report["cleanup_succeeded"] = bool(cleanup.cleanup())
                except Exception as exc:
                    report["cleanup_succeeded"] = False
                    report["failure_category"] = "scoped_cleanup_failed"
                report["failed_conditions"] = _failed_conditions(report, run, initial)
                report["passed"] = not report["failed_conditions"] and report["cleanup_succeeded"] is True
                report["status"] = "passed" if report["passed"] else "failed"
                report["failure_category"] = None if report["passed"] else (report.get("failure_category") or "acceptance_conditions_failed")
            report["duration_seconds"] = round(time.monotonic() - report_started_monotonic, 3)
            _write_reports(report)
    except Exception as exc:
        safe_classes = {"RuntimeError", "TimeoutError", "OSError", "OperationalError", "InterfaceError", "HTTPStatusError"}
        category = str(exc) if str(exc) in {"preflight_scope_blocked", "gateway_backlog_feature_gate_blocked",
            "cloud_credentials_missing", "initial_queue_validation_failed", "historical_manifest_not_unique",
            "historical_initial_queue_mismatch", "historical_initial_queue_state_invalid",
            "server_settlement_unconfirmed"} else (type(exc).__name__ if type(exc).__name__ in safe_classes else "workload_failed")
        report["status"] = "blocked" if not report.get("gateway_started") else "failed"
        report["failure_category"] = category
        report["failed_conditions"] = [category]
        report["passed"] = False
        report["cleanup_attempted"] = cleanup is not None
        # Safe evidence is emitted even when preflight blocks the workload before Gateway start.
        report["duration_seconds"] = round(time.monotonic() - report_started_monotonic, 3)
        _write_reports(report)
        if cleanup is not None:
            # No DB reconciliation/cleanup occurs before the explicit bounded API settlement barrier.
            if settlement.get("settled") is True or not report.get("gateway_started"):
                try:
                    report["cleanup_succeeded"] = bool(cleanup.cleanup())
                except Exception:
                    report["cleanup_succeeded"] = False
        report["duration_seconds"] = round(time.monotonic() - report_started_monotonic, 3)
        _write_reports(report)
    finally:
        if cleanup is not None:
            try:
                cleanup.close()
            except Exception:
                pass
    print(json.dumps({key: report.get(key) for key in REPORT_FIELDS}, sort_keys=True, allow_nan=False))
    return 0 if report.get("passed") is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
