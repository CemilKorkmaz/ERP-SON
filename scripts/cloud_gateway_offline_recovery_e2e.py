#!/usr/bin/env python3
"""Phase 2.4.1 opt-in, fixed-fixture Gateway transport/crash recovery E2E.

All Gateway sends traverse the production HTTP client and a loopback-only fault proxy to the
real FastAPI endpoint. The Gateway process has no PostgreSQL DSN. Cloud execution is gated by
the reviewed workflow input, existing protected Environment, shared preflight, and cleanup role.
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, PROJECT_REF, TENANT_A
from gateway_backlog_harness import queue_snapshot, timing_aggregates
from gateway_recovery_acceptance import recovery_acceptance, targeted_idempotency_acceptance, validated_count
from gateway_recovery_harness import GatewayFaultProxy, ProductionGatewayRun

RUN_IDS: set[str] = set()
KNOWN_IDS: set[str] = set()

REPORT_FIELDS = (
    "test", "status", "passed", "failure_category", "failed_conditions", "duration_seconds",
    "cloud_project_ref", "real_supabase_execution", "runtime_connection_budget", "recovery_limits",
    "scenario_a", "scenario_b", "scenario_c", "independent_source_read_count",
    "durable_generated_count", "acknowledged_count", "persisted_telemetry_count",
    "persisted_receipt_count", "missing_telemetry_ids", "missing_receipt_ids", "unknown_persisted_ids",
    "duplicate_telemetry_rows", "gateway_health_rows_cleaned", "source_manifest_witness_mismatch_count", "read_to_enqueue_gap_count",
    "retry_count", "http_transport_error_count", "expected_transport_failure_count",
    "unexpected_transport_failure_count", "retry_backoff_observed_max_seconds",
    "retry_attempts_max", "retrying_pending_peak", "offline_queue_peak", "offline_queue_growth",
    "sampling_interval_target_seconds", "sampling_delay_target_ms", "sampling_interval_p95_seconds", "sampling_delay_p95_ms",
    "polling_diagnostics_ms", "gateway_source_read_to_ack_observation_count",
    "gateway_source_read_to_ack_source_count", "gateway_source_read_to_ack_cardinality_ratio",
    "offline_committed_ids_retained", "peak_inflight_batches",
    "offline_outage_seconds", "offline_sampling_continued", "post_restore_sampling_seconds",
    "post_restore_drain_seconds", "post_recovery_live_ack_latency_ms",
    "healthy_live_latency_ms", "offline_origin_latency_ms",
    "history_claimed_count", "live_claimed_count", "fair_recovery_observed",
    "snapshot_ordering_verified", "sqlite_integrity", "queue_empty", "stable_committed_ids",
    "gateway_downtime_seconds", "gateway_restart_startup_seconds", "lease_recovery_seconds",
    "committed_inflight_at_kill", "recovered_lease_count", "restart_to_first_source_seconds",
    "restart_to_first_ack_seconds", "gateway_restarted_with_same_database_and_config",
    "sampling_during_gateway_downtime", "lost_ack_ids_retained", "same_id_retried",
    "idempotent_one_telemetry_one_receipt", "connection_budget", "startup_guard_checks",
    "workload_started", "workload_duration_seconds", "cleanup_attempted", "cleanup_succeeded", "secret_free",
    "scenario_final_queue_measurements", "scenario_acceptance_failed_conditions",
    "blocked_proxy_http_response_count", "lost_ack_request_count",
)


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[max(0, int((len(ordered) - 1) * q))], 3)


def _write_report(report: dict) -> None:
    path = Path(os.getenv("ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT",
                          "/tmp/gateway-offline-recovery-report.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    safe = {key: report.get(key) for key in REPORT_FIELDS}
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(safe, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)
    path.chmod(0o600)
    md = ["# Phase 2.4.1 Gateway durable offline and crash recovery", "",
          f"- Status: **{str(safe.get('status', 'blocked')).upper()}**",
          f"- Failure category: `{safe.get('failure_category') or 'none'}`",
          "- The report is sanitized; message IDs, tokens, DSNs, and raw payloads are not emitted.", ""]
    for key, label in (
        ("offline_outage_seconds", "Scenario A outage (s)"),
        ("scenario_a", "Scenario details and fault activation/observation/removal/recovery timestamps"),
        ("offline_queue_growth", "Scenario A queue growth"),
        ("retry_backoff_observed_max_seconds", "Observed queued retry wait max (s; sender cap 300)"),
        ("retry_attempts_max", "Observed pending-row retry attempts max"),
        ("retrying_pending_peak", "Retrying pending rows peak"),
        ("post_restore_sampling_seconds", "Sampling after restore (s)"),
        ("post_restore_drain_seconds", "Recovery drain (s)"),
        ("post_recovery_live_ack_latency_ms", "Post-recovery live source-to-ACK (ms)"),
        ("retry_count", "Per-message retry audit events (not HTTP requests)"),
        ("expected_transport_failure_count", "Intentional blocked/lost-ACK request events (not per-message retries)"),
        ("blocked_proxy_http_response_count", "Intentional proxy HTTP 503 responses (batch request population)"),
        ("lost_ack_request_count", "Committed requests whose response was deliberately withheld"),
        ("http_transport_error_count", "Actual proxy-to-upstream transport exceptions"),
        ("unexpected_transport_failure_count", "Unexpected upstream transport/HTTP failures"),
        ("healthy_live_latency_ms", "Healthy-network live source-to-ACK (ms)"),
        ("offline_origin_latency_ms", "Offline-origin live source-to-ACK (ms)"),
        ("sampling_interval_p95_seconds", "Observed sampling interval P95 (s)"),
        ("sampling_delay_target_ms", "Sampling-delay reference threshold (ms; not changed)"),
        ("sampling_delay_p95_ms", "Sampling delay P95 (ms), 2-second target retained"),
        ("polling_diagnostics_ms", "OPC UA read and poll scheduling diagnostics"),
        ("gateway_source_read_to_ack_observation_count", "Source-read-to-ACK observations"),
        ("gateway_source_read_to_ack_source_count", "Independent source-read population"),
        ("gateway_source_read_to_ack_cardinality_ratio", "Stage observations per source message"),
        ("gateway_downtime_seconds", "Scenario B Gateway downtime (s)"),
        ("gateway_restart_startup_seconds", "Restart process initialization (s)"),
        ("lease_recovery_seconds", "Lease recovery (s)"),
        ("committed_inflight_at_kill", "Committed in-flight IDs at abrupt termination"),
        ("recovered_lease_count", "Committed leases reclaimed and acknowledged"),
        ("restart_to_first_ack_seconds", "Restart to first ACK (s)"),
        ("read_to_enqueue_gap_count", "Read witnesses without durable enqueue"),
        ("idempotent_one_telemetry_one_receipt", "Scenario C idempotency"),
        ("sqlite_integrity", "SQLite integrity checks"),
        ("queue_empty", "Final queues empty"),
        ("scenario_final_queue_measurements", "Post-stop SQLite queue counts (null means unavailable)"),
        ("scenario_acceptance_failed_conditions", "Per-scenario acceptance failure reasons"),
        ("blocked_proxy_http_response_count", "Intentional blocked proxy HTTP 503 responses (not retry audit events)"),
        ("lost_ack_request_count", "Committed-but-delayed/lost ACK requests (not blocked outage requests)"),
        ("runtime_connection_budget", "Runtime connection budget"),
        ("recovery_limits", "Configured timeout, lease, and retry limits (not a delivery-time guarantee)"),
        ("cleanup_succeeded", "Scoped cleanup"),
    ):
        md.append(f"- {label}: `{safe.get(key)}`")
    md += ["", "## Startup guard", ""]
    guard = safe.get("startup_guard_checks") if isinstance(safe.get("startup_guard_checks"), dict) else {}
    for key in STARTUP_GUARD_REASONS:
        md.append(f"- {key}: `{guard.get(key)}`")
    md += ["", "## Scenario status", ""]
    for key in ("scenario_a", "scenario_b", "scenario_c"):
        md.append(f"- {key.upper()}: `{(safe.get(key) or {}).get('status', 'blocked')}`")
    md += ["", "## Recovery interpretation", "",
           "- A durable guarantee applies only to successfully committed SQLite rows. OPC UA reads while the Gateway process is stopped are not claimed or included as committed telemetry.",
           "- Lease bounds follow the configured HTTP timeouts and SQLite lease; retry backoff remains capped by the production sender.",
           "- Machine snapshot freshness is inferred from persisted timestamps/IDs, not from browser-rendered UI state.", ""]
    md_path = path.with_suffix(".md")
    md_path.write_text("\n".join(md), encoding="utf-8")
    md_path.chmod(0o600)


def _source_manifest_ids(sqlite_path: Path) -> set[str]:
    path = sqlite_path.with_name("live-source-manifest.jsonl")
    ids = set()
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                item = json.loads(line)
                if isinstance(item, dict) and isinstance(item.get("message_id"), str):
                    ids.add(item["message_id"])
            except ValueError:
                continue
    return ids


def _record_local_inventory(sqlite_path: Path, cleanup) -> set[str]:
    snapshot = queue_snapshot(sqlite_path)
    ids = set(snapshot.get("generated_ids", set()))
    ids |= set(snapshot.get("live_source_manifest_ids", set()))
    ids |= set(snapshot.get("outbound_ids", set()))
    ids |= set(snapshot.get("error_ids", set()))
    KNOWN_IDS.update(ids)
    cleanup.record([{"message_id": mid} for mid in ids])
    return ids


def _sampling_metrics(sqlite_path: Path, target_seconds: float = 2.0) -> dict:
    by_machine: dict[str, list[float]] = {}
    manifest = sqlite_path.with_name("live-source-manifest.jsonl")
    if manifest.is_file():
        for line in manifest.read_text(encoding="utf-8").splitlines():
            try:
                row = json.loads(line)
                stamp = datetime.fromisoformat(str(row["source_timestamp"]).replace("Z", "+00:00"))
                if stamp.tzinfo is None:
                    continue
                by_machine.setdefault(str(row["machine_id"]), []).append(stamp.timestamp())
            except (ValueError, KeyError, TypeError):
                continue
    intervals, delays = [], []
    for stamps in by_machine.values():
        stamps.sort()
        for left, right in zip(stamps, stamps[1:]):
            interval = right - left
            if interval >= 0:
                intervals.append(interval)
                delays.append((interval - target_seconds) * 1000)
    return {"target_seconds": target_seconds, "interval_count": len(intervals),
        "sampling_interval_p50_seconds": _percentile(intervals, .5),
        "sampling_interval_p95_seconds": _percentile(intervals, .95),
        "sampling_interval_max_seconds": max(intervals, default=None),
        "sampling_delay_p50_ms": _percentile(delays, .5),
        "sampling_delay_p95_ms": _percentile(delays, .95),
        "sampling_delay_max_ms": max(delays, default=None)}


def _lease_ids(sqlite_path: Path) -> tuple[set[str], dict[str, float]]:
    if not sqlite_path.is_file():
        return set(), {}
    with sqlite3.connect(str(sqlite_path), timeout=2) as db:
        rows = db.execute("SELECT message_id,lease_until FROM outbound WHERE lease_owner IS NOT NULL").fetchall()
    leases = {str(mid): float(until or 0) for mid, until in rows}
    return {mid for mid, until in leases.items() if until > time.time()}, leases


def _integrity(sqlite_path: Path) -> str | None:
    if not sqlite_path.is_file():
        return None
    try:
        with sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True, timeout=5) as db:
            return str(db.execute("PRAGMA integrity_check").fetchone()[0])
    except sqlite3.Error:
        return None


def _seed_history(sqlite_path: Path, machine_ids: tuple[str, ...], count: int = 60) -> set[str]:
    from gateway.core import StoreAndForward
    now = datetime.now(timezone.utc)
    store = StoreAndForward(str(sqlite_path), audit_enabled=True)
    ids = set()
    try:
        for index in range(count):
            message_id = str(uuid4())
            machine_id = machine_ids[index % len(machine_ids)]
            stamp = (now - timedelta(days=1, milliseconds=count - index)).isoformat()
            payload = {"schema_version": 1, "message_id": message_id, "tenant_id": TENANT_A,
                "factory_id": FACTORY, "gateway_id": GATEWAY, "machine_id": machine_id,
                "timestamp": stamp, "gateway_received_at": now.isoformat(), "source": "opcua",
                "quality": "GOOD", "values": {"temperature_actual": 680.0 + index % 20,
                    "temperature_target": 750.0, "machine_state": "recovery-history"}}
            store.enqueue(payload)
            ids.add(message_id)
    finally:
        store.close()
    return ids


def _latencies(snapshot: dict, fault_start: float, fault_end: float) -> tuple[list[float], list[float]]:
    events: dict[str, dict[str, list[dict]]] = {}
    for row in snapshot.get("timing_audit", []):
        events.setdefault(row["message_id"], {}).setdefault(row["event"], []).append(row)
    healthy, offline_origin = [], []
    for records in events.values():
        source = records.get("source_read", [])
        ack = records.get("acknowledged", []) + records.get("duplicate_ack", [])
        if not source or not ack:
            continue
        start = min(source, key=lambda row: row.get("monotonic_ns", 0))
        end = min(ack, key=lambda row: row.get("monotonic_ns", 0))
        left, right = start.get("monotonic_ns"), end.get("monotonic_ns")
        if not isinstance(left, int) or not isinstance(right, int) or right < left:
            continue
        delta = (right - left) / 1_000_000
        stamp = float(start.get("recorded_at", 0))
        if fault_start <= stamp <= fault_end:
            offline_origin.append(delta)
        else:
            healthy.append(delta)
    return healthy, offline_origin


def _post_recovery_live_latencies(snapshot: dict, restored_at: float) -> list[float]:
    """Per-source monotonic read-to-valid-ACK durations for reads after restoration."""
    events: dict[str, dict[str, list[dict]]] = {}
    for row in snapshot.get("timing_audit", []):
        events.setdefault(row["message_id"], {}).setdefault(row["event"], []).append(row)
    values = []
    for records in events.values():
        source = records.get("source_read", [])
        ack = records.get("acknowledged", []) + records.get("duplicate_ack", [])
        if not source or not ack:
            continue
        start = min(source, key=lambda row: row.get("monotonic_ns", 0))
        if float(start.get("recorded_at", 0)) < restored_at:
            continue
        end = min(ack, key=lambda row: row.get("monotonic_ns", 0))
        left, right = start.get("monotonic_ns"), end.get("monotonic_ns")
        if isinstance(left, int) and isinstance(right, int) and right >= left:
            values.append((right - left) / 1_000_000)
    return values


def _runtime_pool_report() -> dict:
    from cloud_gateway_backlog_e2e import _runtime_budget_report
    return _runtime_budget_report()


STARTUP_GUARD_REASONS = {
    "cloud_execution_enabled": "cloud_execution_disabled",
    "project_scope_matches": "project_scope_mismatch",
    "opcua_authorized": "opcua_authorization_missing_or_disabled",
    "offline_recovery_profile_enabled": "offline_recovery_profile_missing_or_disabled",
    "required_credentials_available": "required_credential_unavailable",
    "connection_budget_matches": "connection_budget_mismatch",
}


def startup_guard_diagnostics() -> dict:
    """Return only fixed, non-secret authorization and connection-budget diagnostics."""
    checks = {
        "cloud_execution_enabled": os.getenv("ERPSON_CLOUD_TEST_ENABLE") == "1",
        "project_scope_matches": os.getenv("ERPSON_SUPABASE_PROJECT_REF") == PROJECT_REF,
        "opcua_authorized": os.getenv("ERPSON_CLOUD_OPCUA_E2E_ENABLED") == "true",
        "offline_recovery_profile_enabled": (
            os.getenv("ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_E2E_ENABLED") == "1"),
        "required_credentials_available": (
            len(os.getenv("GATEWAY_TOKEN", "")) >= 32
            and bool(os.getenv("DATABASE_URL", ""))
            and bool(os.getenv("ERPSON_FIXTURE_DATABASE_URL", ""))),
    }
    budget = None
    try:
        budget = _runtime_pool_report()
        checks["connection_budget_matches"] = (
            budget.get("role_limit") == 4 and budget.get("api_pool_size") == 3
            and budget.get("max_overflow") == 0 and budget.get("reserved_connections") == 1
            and budget.get("other_runtime_clients") == 0 and budget.get("planned") == 4
            and budget.get("within_role_limit") is not False)
    except Exception:
        checks["connection_budget_matches"] = False
    failures = [reason for key, reason in STARTUP_GUARD_REASONS.items() if checks.get(key) is not True]
    return {"checks": checks, "failed_conditions": failures,
            "failure_category": failures[0] if failures else None,
            "runtime_connection_budget": budget}


async def _scenario_a(temp: Path, proxy: GatewayFaultProxy, token: str, cleanup) -> tuple[dict, set[str], str]:
    sqlite_path = temp / "scenario-a.sqlite3"
    run_id = uuid4().hex[:12]
    RUN_IDS.add(run_id)
    gateway = ProductionGatewayRun(workdir=temp, sqlite_path=sqlite_path, proxy_url=proxy.url,
        token=token, run_id=run_id, tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
        machine_ids=MACHINES, read_timeout_seconds=8, batch_size=25)
    result = {"status": "running"}
    all_ids: set[str] = set()
    try:
        proxy.blocked = False
        await gateway.start()
        warm_until = time.monotonic() + 30
        while time.monotonic() < warm_until:
            await asyncio.sleep(.5)
        warm = queue_snapshot(sqlite_path)
        healthy_before = len(warm.get("acknowledged_ids", set()))
        blocked_before = proxy.blocked_request_count
        upstream_transport_before = proxy.upstream_transport_error_count
        upstream_http_before = proxy.upstream_http_error_count
        fault_started = time.time()
        proxy.first_blocked_request_at = None
        proxy.blocked = True
        fault_mono = time.monotonic()
        history_ids = await asyncio.to_thread(_seed_history, sqlite_path, MACHINES, 60)
        offline_start = queue_snapshot(sqlite_path)
        offline_generated_before = set(offline_start.get("generated_ids", set()))
        offline_initial_depth = int(offline_start.get("total") or 0)
        peak = offline_initial_depth
        peak_inflight_batches = 0
        peak_retry_wait_seconds = float(offline_start.get("retry_wait_seconds_max") or 0)
        peak_retry_attempts = int(offline_start.get("retry_attempts_max") or 0)
        peak_retrying_pending = int(offline_start.get("retrying_pending_count") or 0)
        source_counts = []
        offline_end = fault_mono + 120
        while time.monotonic() < offline_end:
            snapshot = queue_snapshot(sqlite_path)
            peak = max(peak, int(snapshot.get("total") or 0))
            peak_inflight_batches = max(peak_inflight_batches, int(snapshot.get("in_flight_batches") or 0))
            peak_retry_wait_seconds = max(peak_retry_wait_seconds, float(snapshot.get("retry_wait_seconds_max") or 0))
            peak_retry_attempts = max(peak_retry_attempts, int(snapshot.get("retry_attempts_max") or 0))
            peak_retrying_pending = max(peak_retrying_pending, int(snapshot.get("retrying_pending_count") or 0))
            source_counts.append(len(snapshot.get("live_source_manifest_ids", set())))
            await asyncio.sleep(min(1.0, max(.05, offline_end - time.monotonic())))
        offline_final = queue_snapshot(sqlite_path)
        offline_live_ids = set(offline_final.get("generated_ids", set())) - offline_generated_before
        offline_committed_ids_retained = offline_live_ids <= set(offline_final.get("outbound_ids", set()))
        fault_removed = time.time()
        proxy.blocked = False
        restore_mono = time.monotonic()
        offline_ids = set(offline_final.get("live_source_manifest_ids", set())) | history_ids
        first_offline_backlog_drained = None
        recovery_observed_at = None
        deadline = restore_mono + 900
        final = {}
        while time.monotonic() < deadline:
            final = queue_snapshot(sqlite_path)
            peak = max(peak, int(final.get("total") or 0))
            peak_retry_wait_seconds = max(peak_retry_wait_seconds, float(final.get("retry_wait_seconds_max") or 0))
            peak_retry_attempts = max(peak_retry_attempts, int(final.get("retry_attempts_max") or 0))
            peak_retrying_pending = max(peak_retrying_pending, int(final.get("retrying_pending_count") or 0))
            acknowledged_now = set(final.get("acknowledged_ids", set()))
            if first_offline_backlog_drained is None and offline_ids <= acknowledged_now:
                first_offline_backlog_drained = time.monotonic() - restore_mono
                recovery_observed_at = time.time()
            elapsed_restore = time.monotonic() - restore_mono
            if elapsed_restore >= 120 and first_offline_backlog_drained is not None:
                break
            await asyncio.sleep(1)
        stopped = await gateway.stop(graceful=True)
        final = queue_snapshot(sqlite_path)
        source_ids = _source_manifest_ids(sqlite_path)
        generated = set(final.get("generated_ids", set()))
        acked = set(final.get("acknowledged_ids", set()))
        all_ids |= source_ids | generated | history_ids
        KNOWN_IDS.update(all_ids)
        cleanup.record([{"message_id": mid} for mid in all_ids])
        audit_events = [event for event, _, _ in final.get("audit", [])]
        live_claims = audit_events.count("lane_claimed_live")
        history_claims = audit_events.count("lane_claimed_history")
        healthy_latency, offline_latency = _latencies(final, fault_started, fault_removed)
        retries = sum(1 for event in audit_events if event == "retry")
        timing = timing_aggregates(final)
        post_recovery_latency = _post_recovery_live_latencies(final, fault_removed)
        unexpected_transport = (proxy.upstream_transport_error_count - upstream_transport_before
                                + proxy.upstream_http_error_count - upstream_http_before)
        expected_outage_failures = proxy.blocked_request_count - blocked_before
        sampling = _sampling_metrics(sqlite_path)
        offline_sampling_ok = len(source_counts) > 80 and len(set(source_counts)) > 1
        fair_ok = live_claims > 0 and history_claims > 0
        a_extra = []
        for ok, reason in ((unexpected_transport == 0, "unexpected_upstream_failure"),
                (not (source_ids - generated), "source_witness_without_durable_enqueue"),
                (offline_sampling_ok, "offline_sampling_not_observed"), (fair_ok, "fair_recovery_not_observed"),
                (bool(post_recovery_latency), "post_recovery_live_ack_missing"),
                (first_offline_backlog_drained is not None, "offline_backlog_drain_missing"),
                (fault_removed - fault_started >= 120, "outage_shorter_than_120_seconds"),
                (time.monotonic() - restore_mono >= 120, "post_restore_sampling_shorter_than_120_seconds"),
                (peak - offline_initial_depth > 0, "offline_queue_did_not_grow"),
                (offline_committed_ids_retained, "offline_committed_ids_not_retained"),
                (expected_outage_failures > 0 and retries > 0, "intentional_outage_retry_not_observed"),
                (proxy.blocked_request_count > blocked_before, "blocked_transport_not_observed"),
                (peak < 500 and peak_inflight_batches <= 3, "offline_queue_or_inflight_bound_exceeded"),
                (peak_retry_wait_seconds <= 300, "retry_wait_cap_exceeded")):
            if not ok: a_extra.append(reason)
        acceptance = recovery_acceptance(final, sqlite_integrity=_integrity(sqlite_path),
            graceful_shutdown=stopped.get("graceful") is True, generated_ids=generated,
            acknowledged_ids=acked, additional_failures=a_extra)
        result.update({"status": "passed" if acceptance["passed"] else "failed",
            "acceptance_failed_conditions": acceptance["failed_conditions"],
            "final_queue_measurements": acceptance["final_queue_measurements"],
            "queue_measurement_available": acceptance["queue_measurement_available"],
            "warmup_acknowledged": healthy_before, "outage_seconds": round(fault_removed - fault_started, 3),
            "fault_timeline_utc": {"activated_at": datetime.fromtimestamp(fault_started, timezone.utc).isoformat(),
                "first_failed_gateway_request_observed_at": (datetime.fromtimestamp(proxy.first_blocked_request_at, timezone.utc).isoformat()
                    if proxy.first_blocked_request_at is not None else None),
                "removed_at": datetime.fromtimestamp(fault_removed, timezone.utc).isoformat(),
                "recovery_observed_at": (datetime.fromtimestamp(recovery_observed_at, timezone.utc).isoformat()
                    if recovery_observed_at is not None else None)},
            "offline_queue_initial": offline_initial_depth, "offline_queue_peak": peak,
            "offline_queue_growth": max(0, peak - offline_initial_depth),
            "retry_backoff_observed_max_seconds": round(peak_retry_wait_seconds, 3),
            "retry_attempts_max": peak_retry_attempts,
            "retrying_pending_peak": peak_retrying_pending,
            "offline_committed_ids_retained": offline_committed_ids_retained,
            "peak_inflight_batches": peak_inflight_batches,
            "offline_proxy_failures": expected_outage_failures,
            "expected_transport_failure_count": expected_outage_failures,
            "unexpected_transport_failure_count": unexpected_transport,
            "error_queue_count": validated_count(final, "failed"),
            "source_ids": len(source_ids), "generated_ids": len(generated), "acknowledged_ids": len(acked),
            "acknowledged_count": len(acked),
            "source_witness_mismatch_count": len(source_ids - generated),
            "read_witness_not_committed_count": len(source_ids - generated),
            "generated_without_ack_count": len(generated - acked), "retry_count": retries,
            "sampling_continued_offline": offline_sampling_ok,
            "sampling_after_restore_seconds": round(time.monotonic() - restore_mono, 3),
            "peak_queue": peak, "live_claimed": live_claims, "history_claimed": history_claims,
            "fair_recovery_observed": live_claims > 0 and history_claims > 0,
            "sampling_metrics": sampling,
            "polling_diagnostics_ms": timing["polling_diagnostics_ms"],
            "source_read_ack_observation_count": timing["stages"]["gateway_source_read_to_ack_ms"]["count"],
            "source_read_message_count": timing["source_read_message_count"],
            "post_recovery_live_ack_latency_ms": {"count": len(post_recovery_latency),
                "p50": _percentile(post_recovery_latency, .5), "p95": _percentile(post_recovery_latency, .95),
                "max": max(post_recovery_latency, default=None)},
            "healthy_live_latency_ms": {"count": len(healthy_latency), "p50": _percentile(healthy_latency, .5),
                "p95": _percentile(healthy_latency, .95), "max": max(healthy_latency, default=None)},
            "offline_origin_latency_ms": {"count": len(offline_latency), "p50": _percentile(offline_latency, .5),
                "p95": _percentile(offline_latency, .95), "max": max(offline_latency, default=None)},
            "queue_empty": acceptance["queue_measurement_available"]
                and all(value == 0 for value in acceptance["final_queue_measurements"].values()),
            "sqlite_integrity": _integrity(sqlite_path), "graceful_stop": stopped.get("graceful"),
            "drain_after_minimum_sampling_seconds": first_offline_backlog_drained,
            "committed_ids_count": len(generated | history_ids)})
        return result, all_ids, generated | history_ids, run_id
    except Exception:
        await gateway.stop(graceful=False)
        try:
            _record_local_inventory(sqlite_path, cleanup)
        except Exception:
            pass
        raise


async def _scenario_b(temp: Path, proxy: GatewayFaultProxy, token: str, cleanup) -> tuple[dict, set[str], str]:
    sqlite_path = temp / "scenario-b.sqlite3"
    run_id = uuid4().hex[:12]
    RUN_IDS.add(run_id)
    gateway = ProductionGatewayRun(workdir=temp, sqlite_path=sqlite_path, proxy_url=proxy.url,
        token=token, run_id=run_id, tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
        machine_ids=MACHINES, read_timeout_seconds=8, batch_size=5)
    result = {"status": "running"}
    ids: set[str] = set()
    try:
        proxy.blocked = False
        proxy.drop_next_ack = True
        blocked_before = proxy.blocked_request_count
        dropped_before = proxy.dropped_ack_count
        dropped_status_count_before = len(proxy.dropped_ack_statuses)
        upstream_transport_before = proxy.upstream_transport_error_count
        upstream_http_before = proxy.upstream_http_error_count
        await gateway.start()
        deadline = time.monotonic() + 35
        committed_inflight: set[str] = set()
        lease_times: dict[str, float] = {}
        while time.monotonic() < deadline:
            inflight, lease_times = _lease_ids(sqlite_path)
            committed_response_lost_ids = set(proxy.dropped_ack_ids)
            if proxy.dropped_ack_count and (inflight & committed_response_lost_ids):
                committed_inflight = inflight & committed_response_lost_ids
                break
            await asyncio.sleep(.1)
        if not committed_inflight:
            raise RuntimeError("abrupt_scenario_no_committed_inflight_row")
        dropped_statuses = proxy.dropped_ack_statuses[dropped_status_count_before:]
        if not dropped_statuses or any(status != 200 for status in dropped_statuses):
            raise RuntimeError("lost_ack_server_commit_status_not_success")
        before = queue_snapshot(sqlite_path)
        ids |= set(before.get("generated_ids", set())) | set(before.get("live_source_manifest_ids", set()))
        kill_started = time.monotonic()
        await gateway.terminate_abruptly()
        kill_finished = time.monotonic()
        proxy.blocked = True
        down_manifest_before = _source_manifest_ids(sqlite_path)
        # Simulator remains active while the Gateway process is absent; it must not be described
        # as supplying samples to the stopped Gateway.
        await asyncio.sleep(5)
        down_manifest_after = _source_manifest_ids(sqlite_path)
        if down_manifest_before != down_manifest_after:
            raise RuntimeError("manifest_changed_while_gateway_stopped")
        gateway_down_at = time.monotonic()
        db_identity_before = (sqlite_path.resolve(), gateway.config_path.resolve())
        restart_wall_started = time.time()
        restart_started = time.monotonic()
        await gateway.start()
        restart_ready_at = time.monotonic()
        restart_startup_seconds = gateway.startup_duration_seconds
        first_source_elapsed = None

        def observe_first_restarted_source() -> None:
            nonlocal first_source_elapsed
            if first_source_elapsed is not None:
                return
            observed = queue_snapshot(sqlite_path)
            prior_manifest = set(down_manifest_after)
            for event in observed.get("timing_audit", []):
                if (event.get("event") == "source_read"
                        and event.get("message_id") not in prior_manifest
                        and isinstance(event.get("recorded_at"), (int, float))
                        and event["recorded_at"] >= restart_wall_started):
                    first_source_elapsed = max(0.0, float(event["recorded_at"]) - restart_wall_started)
                    break

        observe_first_restarted_source()
        if db_identity_before != (sqlite_path.resolve(), gateway.config_path.resolve()):
            raise RuntimeError("restart_database_or_config_identity_changed")
        # Wait until every in-flight lease present at termination has expired; bounded by the
        # concrete persisted lease timestamps, not an assumed sleep value.
        lease_deadline = max(lease_times.values(), default=time.time())
        while time.time() < lease_deadline + 1:
            observe_first_restarted_source()
            await asyncio.sleep(min(1.0, max(.05, lease_deadline + 1 - time.time())))
        lease_recovered = time.monotonic()
        observe_first_restarted_source()
        proxy.blocked = False
        first_ack_elapsed = None
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            snapshot = queue_snapshot(sqlite_path)
            observe_first_restarted_source()
            if first_ack_elapsed is None and committed_inflight & set(snapshot.get("acknowledged_ids", set())):
                first_ack_elapsed = time.monotonic() - restart_started
            pending_original = committed_inflight & set(snapshot.get("outbound_ids", set()))
            if not pending_original and first_ack_elapsed is not None and first_source_elapsed is not None:
                break
            await asyncio.sleep(.5)
        # Keep resumed sampling/delivery visible, then stop sampling gracefully so the queue can drain.
        await asyncio.sleep(12)
        snapshot_before_stop = queue_snapshot(sqlite_path)
        ids |= set(snapshot_before_stop.get("generated_ids", set())) | set(snapshot_before_stop.get("live_source_manifest_ids", set()))
        stopped = await gateway.stop(graceful=True)
        final = queue_snapshot(sqlite_path)
        ids |= set(final.get("generated_ids", set())) | _source_manifest_ids(sqlite_path)
        KNOWN_IDS.update(ids)
        cleanup.record([{"message_id": mid} for mid in ids])
        unexpected_transport = (proxy.upstream_transport_error_count - upstream_transport_before
                                + proxy.upstream_http_error_count - upstream_http_before)
        b_extra = []
        for ok, reason in ((unexpected_transport == 0, "unexpected_upstream_failure"),
                (committed_inflight <= set(final.get("acknowledged_ids", set())), "committed_inflight_ids_not_acknowledged"),
                (first_source_elapsed is not None, "restart_source_read_not_observed"),
                (first_ack_elapsed is not None, "restart_ack_not_observed"),
                (db_identity_before == (sqlite_path.resolve(), gateway.config_path.resolve()), "restart_database_or_config_changed")):
            if not ok: b_extra.append(reason)
        acceptance = recovery_acceptance(final, sqlite_integrity=_integrity(sqlite_path),
            graceful_shutdown=stopped.get("graceful") is True,
            generated_ids=set(final.get("generated_ids", set())),
            acknowledged_ids=set(final.get("acknowledged_ids", set())), additional_failures=b_extra)
        result.update({"status": "passed" if acceptance["passed"] else "failed",
            "acceptance_failed_conditions": acceptance["failed_conditions"],
            "final_queue_measurements": acceptance["final_queue_measurements"],
            "queue_measurement_available": acceptance["queue_measurement_available"],
            "source_ids": len(_source_manifest_ids(sqlite_path)),
            "generated_ids": len(set(final.get("generated_ids", set()))),
            "acknowledged_count": len(set(final.get("acknowledged_ids", set()))),
            "source_witness_mismatch_count": len(_source_manifest_ids(sqlite_path) - set(final.get("generated_ids", set()))),
            "retry_count": sum(1 for event, _, _ in final.get("audit", []) if event == "retry"),
            "committed_inflight_at_kill": len(committed_inflight),
            "server_commit_confirmed": bool(dropped_statuses) and all(status == 200 for status in dropped_statuses),
            "committed_response_status": 200 if dropped_statuses else None,
            "recovered_lease_count": len(committed_inflight & set(final.get("acknowledged_ids", set()))),
            "expected_transport_failure_count": (proxy.blocked_request_count - blocked_before
                + proxy.dropped_ack_count - dropped_before),
            "unexpected_transport_failure_count": unexpected_transport,
            "error_queue_count": validated_count(final, "failed"),
            "committed_pending_ids_retained": len(committed_inflight & set(before.get("outbound_ids", set()))),
            "gateway_downtime_seconds": round(restart_ready_at - kill_finished, 3),
            "gateway_restart_startup_seconds": restart_startup_seconds,
            "lease_recovery_seconds": round(lease_recovered - restart_started, 3),
            "restart_to_first_source_seconds": None if first_source_elapsed is None else round(first_source_elapsed, 3),
            "restart_to_first_ack_seconds": None if first_ack_elapsed is None else round(first_ack_elapsed, 3),
            "sampling_during_gateway_downtime": False,
            "same_sqlite_and_config_reused": db_identity_before == (sqlite_path.resolve(), gateway.config_path.resolve()),
            "read_witness_not_committed_count": len(_source_manifest_ids(sqlite_path) - set(final.get("generated_ids", set()))),
            "queue_empty": acceptance["queue_measurement_available"]
                and all(value == 0 for value in acceptance["final_queue_measurements"].values()),
            "sqlite_integrity": _integrity(sqlite_path), "graceful_final_stop": stopped.get("graceful"),
            "source_observed_while_transport_blocked": first_source_elapsed is not None,
            "restart_source_timing_method": "gateway_audit.source_read.recorded_at observed from restart attempt while transport remains blocked and prior lease expires"})
        return result, ids, set(final.get("generated_ids", set())), run_id
    except Exception:
        await gateway.stop(graceful=False)
        try:
            _record_local_inventory(sqlite_path, cleanup)
        except Exception:
            pass
        raise


async def _scenario_c(temp: Path, proxy: GatewayFaultProxy, token: str, cleanup) -> tuple[dict, set[str], str]:
    sqlite_path = temp / "scenario-c.sqlite3"
    run_id = uuid4().hex[:12]
    RUN_IDS.add(run_id)
    gateway = ProductionGatewayRun(workdir=temp, sqlite_path=sqlite_path, proxy_url=proxy.url,
        token=token, run_id=run_id, tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
        machine_ids=MACHINES, read_timeout_seconds=8, batch_size=1)
    result = {"status": "running"}
    ids: set[str] = set()
    try:
        proxy.blocked = False
        proxy.drop_next_ack = True
        dropped_before = proxy.dropped_ack_count
        dropped_ids_before = len(proxy.dropped_ack_ids)
        dropped_status_count_before = len(proxy.dropped_ack_statuses)
        await gateway.start()
        deadline = time.monotonic() + 60
        target_ids: set[str] = set()
        while time.monotonic() < deadline:
            if proxy.dropped_ack_count > dropped_before:
                target_ids = set(proxy.dropped_ack_ids[dropped_ids_before:])
                if target_ids:
                    break
            await asyncio.sleep(.1)
        if not target_ids:
            raise RuntimeError("lost_ack_fault_not_observed")
        dropped_statuses = proxy.dropped_ack_statuses[dropped_status_count_before:]
        if not dropped_statuses or any(status != 200 for status in dropped_statuses):
            raise RuntimeError("lost_ack_server_commit_status_not_success")
        after_lost_ack = queue_snapshot(sqlite_path)
        retained_ids = target_ids & set(after_lost_ack.get("outbound_ids", set()))
        deadline = time.monotonic() + 120
        repeated: set[str] = set()
        while time.monotonic() < deadline:
            snapshot = queue_snapshot(sqlite_path)
            observed_counts = Counter(mid for request_ids in proxy.observed_ids for mid in request_ids)
            repeated = {mid for mid in target_ids if observed_counts[mid] >= 2}
            if repeated == target_ids and not (target_ids & set(snapshot.get("outbound_ids", set()))):
                break
            await asyncio.sleep(.25)
        await asyncio.sleep(6)
        stopped = await gateway.stop(graceful=True)
        final = queue_snapshot(sqlite_path)
        ids |= set(final.get("generated_ids", set())) | _source_manifest_ids(sqlite_path)
        KNOWN_IDS.update(ids)
        cleanup.record([{"message_id": mid} for mid in ids])
        telemetry_counts: dict[str, int] = {}
        receipt_counts: dict[str, int] = {}
        if target_ids:
            from sqlalchemy import func, select
            from backend.app.models import Telemetry, TelemetryIngestionReceipt
            with cleanup.Session() as db:
                telemetry_counts = {str(mid): int(count) for mid, count in db.execute(
                    select(Telemetry.message_id, func.count()).where(Telemetry.message_id.in_(target_ids))
                    .group_by(Telemetry.message_id)).all()}
                receipt_counts = {str(mid): int(count) for mid, count in db.execute(
                    select(TelemetryIngestionReceipt.message_id, func.count())
                    .where(TelemetryIngestionReceipt.message_id.in_(target_ids))
                    .group_by(TelemetryIngestionReceipt.message_id)).all()}
        idempotency = targeted_idempotency_acceptance(target_ids, telemetry_counts, receipt_counts)
        c_extra = list(idempotency["failed_conditions"])
        if repeated != target_ids: c_extra.append("lost_ack_ids_not_retried_same_id")
        if retained_ids != target_ids: c_extra.append("lost_ack_ids_not_retained_before_retry")
        if not dropped_statuses or any(status != 200 for status in dropped_statuses):
            c_extra.append("lost_ack_server_commit_unconfirmed")
        acceptance = recovery_acceptance(final, sqlite_integrity=_integrity(sqlite_path),
            graceful_shutdown=stopped.get("graceful") is True,
            generated_ids=set(final.get("generated_ids", set())),
            acknowledged_ids=set(final.get("acknowledged_ids", set())), additional_failures=c_extra)
        result.update({"status": "passed" if acceptance["passed"] else "failed",
            "acceptance_failed_conditions": acceptance["failed_conditions"],
            "final_queue_measurements": acceptance["final_queue_measurements"],
            "queue_measurement_available": acceptance["queue_measurement_available"],
            "targeted_idempotency": idempotency,
            "source_ids": len(_source_manifest_ids(sqlite_path)),
            "generated_ids": len(set(final.get("generated_ids", set()))),
            "acknowledged_count": len(set(final.get("acknowledged_ids", set()))),
            "source_witness_mismatch_count": len(_source_manifest_ids(sqlite_path) - set(final.get("generated_ids", set()))),
            "read_witness_not_committed_count": len(_source_manifest_ids(sqlite_path) - set(final.get("generated_ids", set()))),
            "retry_count": sum(1 for event, _, _ in final.get("audit", []) if event == "retry"),
            "committed_ack_lost_count": proxy.dropped_ack_count - dropped_before,
            "server_commit_confirmed": bool(dropped_statuses) and all(status == 200 for status in dropped_statuses),
            "committed_response_status": 200 if dropped_statuses else None,
            "lost_ack_ids_retained_before_retry": len(retained_ids),
            "same_ids_retried": len(repeated), "retry_ids_match": repeated == target_ids,
            "queue_empty_after_stop": acceptance["queue_measurement_available"]
                and all(value == 0 for value in acceptance["final_queue_measurements"].values()),
            "error_queue_count": acceptance["final_queue_measurements"]["failed"],
            "targeted_telemetry_exactly_one": idempotency["telemetry_exactly_one_count"],
            "targeted_receipt_exactly_one": idempotency["receipt_exactly_one_count"],
            "sqlite_integrity": _integrity(sqlite_path), "graceful_final_stop": stopped.get("graceful")})
        return result, ids, set(final.get("generated_ids", set())), run_id
    except Exception:
        await gateway.stop(graceful=False)
        try:
            _record_local_inventory(sqlite_path, cleanup)
        except Exception:
            pass
        raise


def main() -> int:
    report = {"test": "phase241_gateway_offline_recovery", "status": "blocked", "passed": False,
        "failure_category": None, "failed_conditions": [], "cloud_project_ref": PROJECT_REF,
        "real_supabase_execution": None, "runtime_connection_budget": None,
        "startup_guard_checks": None, "workload_started": False, "workload_duration_seconds": None,
        "scenario_a": {"status": "blocked"}, "scenario_b": {"status": "blocked"},
        "scenario_c": {"status": "blocked"}, "secret_free": True,
        "cleanup_attempted": False, "cleanup_succeeded": None}
    started = time.monotonic()
    cleanup = None
    workload_started_at = None
    run_started_at = None
    current_scenario = None
    settled_run_ids: set[str] = set()
    guard = startup_guard_diagnostics()
    report["startup_guard_checks"] = guard["checks"]
    report["runtime_connection_budget"] = guard["runtime_connection_budget"]
    if guard["failed_conditions"]:
        report["failure_category"] = guard["failure_category"]
        report["failed_conditions"] = guard["failed_conditions"]
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        _write_report(report)
        print(json.dumps({key: report.get(key) for key in REPORT_FIELDS}, sort_keys=True, allow_nan=False))
        return 1
    try:
        token = os.getenv("GATEWAY_TOKEN", "")
        report["real_supabase_execution"] = ".supabase." in os.getenv("ERPSON_FIXTURE_DATABASE_URL", "")
        budget = guard["runtime_connection_budget"]
        report["runtime_connection_budget"] = budget
        report["recovery_limits"] = {"gateway_connect_timeout_seconds": 3,
            "gateway_read_timeout_seconds": 8, "gateway_write_timeout_seconds": 3,
            "gateway_pool_timeout_seconds": 2,
            "configured_lease_seconds": max(45, 3 + 8 + 3 + 2 + 10),
            "sender_retry_backoff_cap_seconds": 300,
            "interpretation": "The maximum persisted retry wait and remaining lease are separate configured bounds; actual recovery/drain durations are measured and are not guaranteed by this limit summary."}
        from phase231_mac_benchmark import FixtureCleanup
        fixture_config = {"tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY,
                          "machines": [{"machine_id": mid, "tags": []} for mid in MACHINES]}
        cleanup = FixtureCleanup(fixture_config, token, "phase231_ci")
        report["workload_started"] = True
        workload_started_at = time.monotonic()
        report["status"] = "running"
        run_started_at = datetime.now(timezone.utc)
        proxy = GatewayFaultProxy(os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000"),
                                  lost_ack_delay_seconds=35)
        async def execute():
            nonlocal current_scenario
            await proxy.start()
            results = []
            try:
                with tempfile.TemporaryDirectory(prefix="phase241-gateway-recovery-") as directory:
                    base = Path(directory)
                    for name, function in (("scenario_a", _scenario_a),
                                           ("scenario_b", _scenario_b),
                                           ("scenario_c", _scenario_c)):
                        current_scenario = name
                        report[name] = {"status": "running"}
                        case = base / name
                        case.mkdir(mode=0o700)
                        result, ids, committed_ids, run_id = await function(case, proxy, token, cleanup)
                        report[name] = result
                        current_scenario = None
                        results.append((name, result, ids, committed_ids, run_id))
                return results
            finally:
                await proxy.close()
        results = asyncio.run(execute())
        all_ids: set[str] = set()
        committed_ids: set[str] = set()
        for name, result, ids, durable_ids, run_id in results:
            report[name] = result
            all_ids |= ids
            committed_ids |= durable_ids
            settled_run_ids.add(run_id)
        # Barrier each benchmark run before read-only reconciliation and scoped compensation.
        from cloud_gateway_backlog_e2e import _settle_api
        for run_id in settled_run_ids:
            barrier = asyncio.run(_settle_api(os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000"), token, run_id))
            if barrier.get("settled") is not True:
                raise RuntimeError("server_settlement_unconfirmed")
        from sqlalchemy import func, select
        from backend.app.models import Telemetry, TelemetryIngestionReceipt, MachineLatestValue, GatewayHealth
        with cleanup.Session() as db:
            telemetry_rows = db.scalars(select(Telemetry).where(
                Telemetry.tenant_id == TENANT_A, Telemetry.factory_id == FACTORY,
                Telemetry.gateway_id == GATEWAY, Telemetry.message_id.in_(list(committed_ids)))).all()
            receipt_ids = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                TelemetryIngestionReceipt.tenant_id == TENANT_A,
                TelemetryIngestionReceipt.factory_id == FACTORY,
                TelemetryIngestionReceipt.gateway_id == GATEWAY,
                TelemetryIngestionReceipt.message_id.in_(list(committed_ids)))).all())
            duplicate_count = sum(max(0, int(count) - 1) for count in db.scalars(
                select(func.count()).select_from(Telemetry).where(Telemetry.message_id.in_(list(committed_ids)))
                .group_by(Telemetry.message_id).having(func.count() > 1)).all())
            run_window_ids = set(db.scalars(select(Telemetry.message_id).where(
                Telemetry.tenant_id == TENANT_A, Telemetry.factory_id == FACTORY,
                Telemetry.gateway_id == GATEWAY, Telemetry.received_at >= run_started_at)).all())
            snapshots = {row.machine_id: row for row in db.scalars(select(MachineLatestValue).where(
                MachineLatestValue.tenant_id == TENANT_A, MachineLatestValue.factory_id == FACTORY,
                MachineLatestValue.machine_id.in_(MACHINES))).all()}
            health_ids = set(db.scalars(select(GatewayHealth.id).where(
                GatewayHealth.tenant_id == TENANT_A, GatewayHealth.gateway_id == GATEWAY,
                GatewayHealth.observed_at >= run_started_at)).all())
        cleanup.record_health_ids(health_ids)
        report["gateway_health_rows_cleaned"] = len(health_ids)
        persisted_ids = {str(row.message_id) for row in telemetry_rows}
        report["independent_source_read_count"] = sum(int((report[name] or {}).get("source_ids", 0))
            for name in ("scenario_a", "scenario_b", "scenario_c"))
        report["durable_generated_count"] = len(committed_ids)
        report["acknowledged_count"] = sum(int((report[name] or {}).get("acknowledged_count", 0))
            for name in ("scenario_a", "scenario_b", "scenario_c"))
        report["persisted_telemetry_count"] = len(persisted_ids)
        report["persisted_receipt_count"] = len(receipt_ids)
        report["missing_telemetry_ids"] = len(committed_ids - persisted_ids)
        report["missing_receipt_ids"] = len(committed_ids - receipt_ids)
        report["unknown_persisted_ids"] = len(run_window_ids - committed_ids)
        report["duplicate_telemetry_rows"] = duplicate_count
        report["source_manifest_witness_mismatch_count"] = sum(int((report[name] or {}).get("source_witness_mismatch_count", 0))
            for name in ("scenario_a", "scenario_b", "scenario_c"))
        report["read_to_enqueue_gap_count"] = sum(int((report[name] or {}).get("read_witness_not_committed_count", 0))
            for name in ("scenario_a", "scenario_b", "scenario_c"))
        report["retry_count"] = sum(int((report[name] or {}).get("retry_count", 0))
            for name in ("scenario_a", "scenario_b", "scenario_c"))
        # True proxy upstream transport exceptions are distinct from intentional HTTP 503s and
        # response delays used for fault injection. Keep populations explicitly separate.
        report["http_transport_error_count"] = proxy.upstream_transport_error_count
        report["blocked_proxy_http_response_count"] = proxy.blocked_request_count
        report["lost_ack_request_count"] = proxy.dropped_ack_count
        report["expected_transport_failure_count"] = proxy.blocked_request_count + proxy.dropped_ack_count
        report["unexpected_transport_failure_count"] = (proxy.upstream_transport_error_count
            + proxy.upstream_http_error_count)
        report["retry_backoff_observed_max_seconds"] = (report["scenario_a"] or {}).get("retry_backoff_observed_max_seconds")
        report["retry_attempts_max"] = (report["scenario_a"] or {}).get("retry_attempts_max")
        report["retrying_pending_peak"] = (report["scenario_a"] or {}).get("retrying_pending_peak")
        report["offline_queue_peak"] = (report["scenario_a"] or {}).get("offline_queue_peak")
        report["offline_queue_growth"] = (report["scenario_a"] or {}).get("offline_queue_growth")
        report["offline_committed_ids_retained"] = (report["scenario_a"] or {}).get("offline_committed_ids_retained")
        report["peak_inflight_batches"] = (report["scenario_a"] or {}).get("peak_inflight_batches")
        report["offline_outage_seconds"] = (report["scenario_a"] or {}).get("outage_seconds")
        report["offline_sampling_continued"] = (report["scenario_a"] or {}).get("sampling_continued_offline")
        report["post_restore_sampling_seconds"] = (report["scenario_a"] or {}).get("sampling_after_restore_seconds")
        report["post_restore_drain_seconds"] = (report["scenario_a"] or {}).get("drain_after_minimum_sampling_seconds")
        report["post_recovery_live_ack_latency_ms"] = (report["scenario_a"] or {}).get("post_recovery_live_ack_latency_ms")
        report["healthy_live_latency_ms"] = (report["scenario_a"] or {}).get("healthy_live_latency_ms")
        report["offline_origin_latency_ms"] = (report["scenario_a"] or {}).get("offline_origin_latency_ms")
        sampling = (report["scenario_a"] or {}).get("sampling_metrics", {})
        report["sampling_interval_target_seconds"] = sampling.get("target_seconds")
        report["sampling_delay_target_ms"] = 250
        report["sampling_interval_p95_seconds"] = sampling.get("sampling_interval_p95_seconds")
        report["sampling_delay_p95_ms"] = sampling.get("sampling_delay_p95_ms")
        report["polling_diagnostics_ms"] = (report["scenario_a"] or {}).get("polling_diagnostics_ms")
        report["gateway_source_read_to_ack_observation_count"] = (report["scenario_a"] or {}).get("source_read_ack_observation_count")
        report["gateway_source_read_to_ack_source_count"] = (report["scenario_a"] or {}).get("source_read_message_count")
        source_count = report["gateway_source_read_to_ack_source_count"] or 0
        report["gateway_source_read_to_ack_cardinality_ratio"] = (
            round(report["gateway_source_read_to_ack_observation_count"] / source_count, 3)
            if source_count else None)
        report["history_claimed_count"] = (report["scenario_a"] or {}).get("history_claimed")
        report["live_claimed_count"] = (report["scenario_a"] or {}).get("live_claimed")
        report["fair_recovery_observed"] = (report["scenario_a"] or {}).get("fair_recovery_observed")
        latest_ids = {}
        for machine_id in MACHINES:
            machine_rows = [row for row in telemetry_rows if row.machine_id == machine_id]
            if machine_rows:
                latest_row = max(machine_rows, key=lambda row: row.timestamp.replace(tzinfo=timezone.utc)
                                 if row.timestamp.tzinfo is None else row.timestamp.astimezone(timezone.utc))
                latest_ids[machine_id] = str(latest_row.message_id)
        report["snapshot_ordering_verified"] = (set(snapshots) == set(MACHINES)
            and set(latest_ids) == set(MACHINES)
            and all(str(snapshots[mid].message_id) == latest_ids[mid] for mid in MACHINES)
            and duplicate_count == 0)
        report["sqlite_integrity"] = {name: (report[name] or {}).get("sqlite_integrity")
            for name in ("scenario_a", "scenario_b", "scenario_c")}
        report["queue_empty"] = all((report[name] or {}).get("queue_empty",
            (report[name] or {}).get("queue_empty_after_stop")) is True
            and (report[name] or {}).get("queue_measurement_available") is True
            and (report[name] or {}).get("final_queue_measurements", {}).get("failed") == 0
            for name in ("scenario_a", "scenario_b", "scenario_c"))
        report["scenario_final_queue_measurements"] = {name: (report[name] or {}).get("final_queue_measurements")
            for name in ("scenario_a", "scenario_b", "scenario_c")}
        report["scenario_acceptance_failed_conditions"] = {name: (report[name] or {}).get("acceptance_failed_conditions")
            for name in ("scenario_a", "scenario_b", "scenario_c")}
        report["blocked_proxy_http_response_count"] = proxy.blocked_request_count
        report["lost_ack_request_count"] = proxy.dropped_ack_count
        report["stable_committed_ids"] = (report["scenario_b"] or {}).get("committed_pending_ids_retained")
        report["gateway_downtime_seconds"] = (report["scenario_b"] or {}).get("gateway_downtime_seconds")
        report["gateway_restart_startup_seconds"] = (report["scenario_b"] or {}).get("gateway_restart_startup_seconds")
        report["lease_recovery_seconds"] = (report["scenario_b"] or {}).get("lease_recovery_seconds")
        report["committed_inflight_at_kill"] = (report["scenario_b"] or {}).get("committed_inflight_at_kill")
        report["recovered_lease_count"] = (report["scenario_b"] or {}).get("recovered_lease_count")
        report["restart_to_first_source_seconds"] = (report["scenario_b"] or {}).get("restart_to_first_source_seconds")
        report["restart_to_first_ack_seconds"] = (report["scenario_b"] or {}).get("restart_to_first_ack_seconds")
        report["gateway_restarted_with_same_database_and_config"] = (report["scenario_b"] or {}).get("same_sqlite_and_config_reused")
        report["sampling_during_gateway_downtime"] = (report["scenario_b"] or {}).get("sampling_during_gateway_downtime")
        report["lost_ack_ids_retained"] = (report["scenario_c"] or {}).get("lost_ack_ids_retained_before_retry")
        report["same_id_retried"] = (report["scenario_c"] or {}).get("retry_ids_match")
        report["idempotent_one_telemetry_one_receipt"] = (report["scenario_c"] or {}).get("retry_ids_match") and duplicate_count == 0
        report["connection_budget"] = budget
        report["cleanup_attempted"] = True
        report["passed"] = (all((report[name] or {}).get("status") == "passed" for name in ("scenario_a", "scenario_b", "scenario_c"))
            and committed_ids == persisted_ids and persisted_ids == receipt_ids and duplicate_count == 0
            and run_window_ids <= committed_ids and report["snapshot_ordering_verified"]
            and report["queue_empty"] and report["read_to_enqueue_gap_count"] >= 0
            and report["unexpected_transport_failure_count"] == 0)
        report["status"] = "passed" if report["passed"] else "failed"
        report["failed_conditions"] = [] if report["passed"] else ["recovery_acceptance_conditions_failed"]
        report["failure_category"] = None if report["passed"] else "recovery_acceptance_conditions_failed"
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        report["workload_duration_seconds"] = (round(time.monotonic() - workload_started_at, 3)
            if workload_started_at is not None else None)
        _write_report(report)
        report["cleanup_succeeded"] = bool(cleanup.cleanup())
        if report["cleanup_succeeded"] is not True:
            report["passed"] = False
            report["status"] = "failed"
            report["failure_category"] = "scoped_cleanup_failed"
            report["failed_conditions"] = ["scoped_cleanup_failed"]
        cleanup.close()
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        _write_report(report)
    except Exception as exc:
        category = str(exc) if str(exc) in {"server_settlement_unconfirmed",
            "abrupt_scenario_no_committed_inflight_row", "manifest_changed_while_gateway_stopped",
            "restart_database_or_config_identity_changed", "lost_ack_fault_not_observed",
            "lost_ack_server_commit_status_not_success"} else type(exc).__name__
        report["status"] = "blocked" if cleanup is None and report["status"] == "blocked" else "failed"
        report["failure_category"] = category
        report["failed_conditions"] = [category]
        if current_scenario and (report.get(current_scenario) or {}).get("status") == "running":
            report[current_scenario] = {"status": "failed", "failure_category": category}
        report["passed"] = False
        report["cleanup_attempted"] = cleanup is not None
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        report["workload_duration_seconds"] = (round(time.monotonic() - workload_started_at, 3)
            if workload_started_at is not None else None)
        _write_report(report)
        # Failure paths still settle each known run and reconcile its bounded fixture rows before
        # any compensation. If settlement or independent-ID inventory is uncertain, do not delete.
        if cleanup is not None and RUN_IDS and run_started_at is not None:
            try:
                from cloud_gateway_backlog_e2e import _settle_api
                barriers = [asyncio.run(_settle_api(os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000"),
                    os.getenv("GATEWAY_TOKEN", ""), run_id)) for run_id in RUN_IDS]
                if all(item.get("settled") is True for item in barriers):
                    from sqlalchemy import select
                    from backend.app.models import Telemetry, GatewayHealth
                    with cleanup.Session() as db:
                        run_ids = set(db.scalars(select(Telemetry.message_id).where(
                            Telemetry.tenant_id == TENANT_A, Telemetry.factory_id == FACTORY,
                            Telemetry.gateway_id == GATEWAY, Telemetry.received_at >= run_started_at)).all())
                        health_ids = set(db.scalars(select(GatewayHealth.id).where(
                            GatewayHealth.tenant_id == TENANT_A, GatewayHealth.gateway_id == GATEWAY,
                            GatewayHealth.observed_at >= run_started_at)).all())
                    if run_ids <= KNOWN_IDS:
                        cleanup.record([{"message_id": mid} for mid in run_ids])
                        cleanup.record_health_ids(health_ids)
                        report["cleanup_succeeded"] = bool(cleanup.cleanup())
                    else:
                        report["failure_category"] = "cleanup_inventory_not_reconciled"
                        report["failed_conditions"] = ["cleanup_inventory_not_reconciled"]
            except Exception:
                report["cleanup_succeeded"] = False
            report["duration_seconds"] = round(time.monotonic() - started, 3)
            _write_report(report)
        if cleanup is not None:
            try:
                cleanup.close()
            except Exception:
                pass
        report["workload_duration_seconds"] = (round(time.monotonic() - workload_started_at, 3)
            if workload_started_at is not None else None)
        _write_report(report)
    print(json.dumps({key: report.get(key) for key in REPORT_FIELDS}, sort_keys=True, allow_nan=False))
    return 0 if report.get("passed") is True else 1


if __name__ == "__main__":
    if sys.argv[1:] == ["--check-startup-guard"]:
        diagnostic = startup_guard_diagnostics()
        print(json.dumps({"startup_guard_checks": diagnostic["checks"],
                          "failed_conditions": diagnostic["failed_conditions"],
                          "failure_category": diagnostic["failure_category"],
                          "runtime_connection_budget": diagnostic["runtime_connection_budget"]},
                         sort_keys=True, allow_nan=False))
        raise SystemExit(0 if not diagnostic["failed_conditions"] else 1)
    if sys.argv[1:]:
        raise SystemExit("unsupported command-line arguments")
    raise SystemExit(main())
