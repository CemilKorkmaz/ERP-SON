#!/usr/bin/env python3
"""Protected Phase 2.4.2 soak runner on the existing dedicated synthetic fixture."""
from __future__ import annotations
import asyncio, json, os, sys, tempfile, time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]
from backend.scripts.cloud_ci_roles import GATEWAY, MACHINES, PROJECT_REF, TENANT_A, FACTORY

PROFILE = os.getenv("ERPSON_GATEWAY_SOAK_PROFILE", "long")
REPORT_ENV = "ERPSON_CLOUD_GATEWAY_SOAK_REPORT"


def _report_json_safe(value, depth=0):
    if depth > 8:
        return None
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        import math
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        return value[:256]
    if isinstance(value, dict):
        return {str(key)[:96]: _report_json_safe(item, depth+1)
            for key, item in list(value.items())[:512] if isinstance(key, str)}
    if isinstance(value, (list, tuple)):
        return [_report_json_safe(item, depth+1) for item in value[:2048]]
    return None


def _write(report: dict) -> None:
    path = Path(os.getenv(REPORT_ENV, "/tmp/gateway-soak-report.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    safe = _report_json_safe(report)
    if not isinstance(safe, dict):
        safe = _blocked("report_sanitization_failed")
    safe["secret_free"] = True
    safe["profile"] = PROFILE
    path.write_text(json.dumps(safe, sort_keys=True, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    path.chmod(0o600)
    validation = safe.get("resource_measurement_validation") if isinstance(safe.get("resource_measurement_validation"), dict) else {}
    resource = safe.get("resource_report") if isinstance(safe.get("resource_report"), dict) else {}
    final_queue = safe.get("final_queue") if isinstance(safe.get("final_queue"), dict) else {}
    lines = ["# Phase 2.4.2 Gateway soak", "", f"- Profile: **{PROFILE}**",
        f"- Status: **{str(safe.get('status', 'blocked')).upper()}**",
        f"- Generation measured / target: `{safe.get('generation_measured_seconds')}` / `{safe.get('generation_target_seconds')}` seconds",
        f"- Machines / poll interval: `{safe.get('machine_count')}` / `{safe.get('poll_interval_seconds')}` seconds",
        f"- Cloud workload started: `{str(bool(safe.get('workload_started'))).lower()}`",
        f"- Failure category / conditions: `{safe.get('failure_category') or 'none'}` / `{', '.join(safe.get('failed_conditions') or []) or 'none'}`", "",
        "## Reconciliation and final state",
        f"- Source / independent manifest / durable generated / attempted / ACKed / telemetry / receipts: "
        f"{safe.get('source_read_ids_count')} / {safe.get('independent_manifest_ids_count')} / "
        f"{safe.get('generated_ids_count')} / {safe.get('attempted_ids_count')} / "
        f"{safe.get('acknowledged_ids_count')} / {safe.get('persisted_telemetry_ids_count')} / "
        f"{safe.get('persisted_receipt_ids_count')}",
        f"- Missing / unknown / duplicates / unresolved queue IDs: {safe.get('missing_ids_count')} / "
        f"{safe.get('unknown_ids_count')} / {safe.get('duplicate_rows')} / {safe.get('unresolved_queue_ids_count')}",
        f"- Final pending/history/live/in-flight/blocked/failed: {json.dumps(final_queue, sort_keys=True)}",
        f"- SQLite integrity / DB bytes / WAL bytes: {safe.get('sqlite_integrity')} / {safe.get('sqlite_bytes')} / {safe.get('sqlite_wal_bytes')}",
        f"- Gateway graceful shutdown / exit code: {json.dumps(safe.get('gateway_shutdown'), sort_keys=True)}",
        f"- Settlement / cleanup succeeded: {json.dumps(safe.get('settlement'), sort_keys=True)} / {safe.get('cleanup_succeeded')}", "",
        "## Resource evidence and acceptance",
        f"- Resource measurement availability: `{validation.get('available')}`; invalid/missing measurements: "
        f"{', '.join(validation.get('failed_measurements') or []) or 'none'}",
        f"- Post-drain queue growth zero criterion: "
        f"{json.dumps((validation.get('performance_criteria') or {}).get('post_drain_growth_zero'), sort_keys=True)}",
        f"- Queue growth during generation / drain / post-drain: "
        f"{json.dumps({key: (resource.get('queue') or {}).get(key) for key in ('backlog_growth_during_generation', 'drain_growth_after_generation_end', 'post_drain_growth')}, sort_keys=True)}",
        f"- Gateway/API resource sample counts: {json.dumps({name: (resource.get(name) or {}).get('sample_count') for name in ('gateway', 'api')}, sort_keys=True)}",
        f"- Post-drain process sample before Gateway exit: "
        f"{json.dumps(resource.get('post_drain_process_observation'), sort_keys=True)}",
        "- Process CPU/RSS/thread/FD summaries (p95/max/end; trends use measured elapsed timestamps):"]
    for name in ("gateway", "api"):
        process = resource.get(name) if isinstance(resource.get(name), dict) else {}
        rows = {metric: {stat: (((process.get(metric) or {}).get('full_run') or {}).get(stat))
                    for stat in ('p95', 'max', 'end', 'trend_per_hour', 'trend_elapsed_seconds')}
                for metric in ('cpu_percent', 'rss_bytes', 'thread_count', 'fd_count')}
        lines.append(f"- {name}: `{json.dumps(rows, sort_keys=True)}`")
    sampling = safe.get("sampling_metrics") if isinstance(safe.get("sampling_metrics"), dict) else {}
    nominal_count = int(float(safe.get("generation_target_seconds") or 0) / float(safe.get("poll_interval_seconds") or 1))
    source_counts = sampling.get("source_read_count_by_machine")
    lines += ["", "## Faults, recovery and latency populations"]
    for index, fault in enumerate(safe.get("interruptions") or [], 1):
        proof = next((item for item in safe.get("recovery_proofs", [])
                      if item.get("fault_index") == fault.get("index")), {})
        lines.append(f"- Fault {index}: duration {fault.get('measured_duration_seconds')}s; blocked HTTP "
            f"{fault.get('blocked_requests')} ({fault.get('blocked_http_requests_per_second')} req/s); "
            f"queue {fault.get('queue_depth_at_start')}→{fault.get('queue_depth_before_recovery')} "
            f"(growth {fault.get('queue_growth_during_fault')}); first fresh live ACK "
            f"{proof.get('recovery_latency_seconds')}s; offline-origin count/ACK/completion "
            f"{fault.get('offline_origin_source_count')}/{fault.get('offline_origin_acknowledged_count')}/"
            f"{fault.get('offline_origin_backlog_completion_seconds')}s")
    latencies = safe.get("live_latency_populations_ms") if isinstance(safe.get("live_latency_populations_ms"), dict) else {}
    for name in ("steady_healthy_source_read_to_ack", "recovery_period_source_read_to_ack",
                 "unclassified_healthy_source_read_to_ack", "healthy_source_read_to_ack",
                 "interruption_origin_source_read_to_ack"):
        if name in latencies:
            lines.append(f"- {name}: `{json.dumps(latencies[name], sort_keys=True)}`")
    retry = safe.get("retry_populations") if isinstance(safe.get("retry_populations"), dict) else {}
    lines += ["", "## Sampling, retries and scope",
        f"- Nominal sample count per machine (target/poll) / observed counts: {nominal_count} / {json.dumps(source_counts, sort_keys=True)}",
        f"- Sampling interval P95 / delay P95 / reference delay target (not a formal gate): "
        f"{(sampling.get('interval_seconds') or {}).get('p95')} s / {(sampling.get('delay_ms') or {}).get('p95')} ms / {sampling.get('reference_delay_p95_ms')} ms",
        f"- Retry populations: `{json.dumps(retry, sort_keys=True)}`",
        f"- Proposed resource targets (owner review; non-gating): `{json.dumps(safe.get('resource_targets'), sort_keys=True)}`",
        f"- Runtime connection budget: `{json.dumps(safe.get('runtime_connection_budget'), sort_keys=True)}`", "",
        "This report distinguishes measurement availability from resource stability and formal acceptance. "
        "Proposed RSS/thread/FD targets are owner-review proposals, not gates. RSS increase alone is not classified as a leak; resource trends use observed elapsed timestamps. "
        "Unclassified healthy latency samples are those captured inside an open recovery interval whose end was not observed; they are kept out of the steady/recovery populations. "
        "The legacy healthy ACK population retains its non-fault definition and may include recovery-period messages; steady healthy and recovery-period distributions are also reported.", ""]
    path.with_suffix(".md").write_text("\n".join(lines), encoding="utf-8")
    path.with_suffix(".md").chmod(0o600)


def _blocked(reason: str) -> dict:
    return {"test": "phase242_gateway_long_running_soak", "profile": PROFILE,
        "status": "blocked", "passed": False, "failure_category": reason,
        "failed_conditions": [reason], "workload_started": False,
        "generation_target_seconds": 180 if PROFILE == "short" else 3600,
        "generation_measured_seconds": None, "machine_count": 3,
        "poll_interval_seconds": 2, "resource_report": None,
        "resource_measurement_validation": {"available": False,
            "failed_measurements": ["workload_not_started"], "measurements": {},
            "performance_criteria": {"post_drain_growth_zero": {"passed": False,
                "value": None, "reason": "measurement_unavailable_or_invalid"}}},
        "source_read_ids_count": None, "generated_ids_count": None,
        "attempted_ids_count": None, "acknowledged_ids_count": None,
        "persisted_telemetry_ids_count": None, "persisted_receipt_ids_count": None,
        "missing_ids_count": None, "unknown_ids_count": None,
        "duplicate_rows": None, "final_queue": {k: None for k in
          ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")},
        "settlement": None, "cleanup_attempted": False, "cleanup_succeeded": None,
        "runtime_connection_budget": {"role_limit": 4, "api_pool_size": 3,
            "max_overflow": 0, "reserved_connections": 1, "other_runtime_clients": 0,
            "gateway_direct_database_clients": 0, "planned": 4},
        "proposed_resource_targets": {"status": "proposal_for_owner_review",
            "process_rss_growth_after_drain_bytes_max": 32 * 1024 * 1024,
            "gateway_thread_count_max": 32, "gateway_fd_count_max": 128,
            "post_drain_queue_growth_max": 0}, "secret_free": True}


def startup_guard_diagnostics() -> dict:
    pool = int(os.getenv("ERPSON_DB_POOL_SIZE", "-1"))
    overflow = int(os.getenv("ERPSON_DB_MAX_OVERFLOW", "-1"))
    reserved = int(os.getenv("ERPSON_DB_RESERVED_CONNECTIONS", "-1"))
    additional = int(os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET", "-1"))
    checks = {"cloud_execution_enabled": os.getenv("ERPSON_CLOUD_TEST_ENABLE") == "1",
        "project_scope_matches": os.getenv("ERPSON_SUPABASE_PROJECT_REF") == PROJECT_REF,
        "soak_profile_enabled": os.getenv("ERPSON_CLOUD_GATEWAY_SOAK_E2E_ENABLED") == "1",
        "opcua_authorized": os.getenv("ERPSON_CLOUD_OPCUA_E2E_ENABLED") == "true",
        "long_profile_selected": os.getenv("ERPSON_GATEWAY_SOAK_PROFILE") == "long",
        "dedicated_credentials_present": len(os.getenv("GATEWAY_TOKEN", "")) >= 32
            and bool(os.getenv("ERPSON_FIXTURE_DATABASE_URL")),
        "connection_budget_matches": (pool, overflow, reserved, additional) == (3, 0, 1, 0),
        "local_api_url": os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000").startswith("http://127.0.0.1:")}
    return {"checks": checks, "failed_conditions": [k for k, v in checks.items() if not v],
        "connection_budget": {"role_limit": 4, "api_pool_size": pool,
            "max_overflow": overflow, "reserved_connections": reserved,
            "other_runtime_clients": additional, "gateway_direct_database_clients": 0,
            "planned": pool + overflow + reserved + additional}}


def main() -> int:
    from cloud_gateway_backlog_e2e import _database_reconcile, _settle_api
    from phase231_mac_benchmark import FixtureCleanup
    report = _blocked("cloud_soak_preflight_blocked")
    cleanup = None
    started = time.monotonic()
    settlement = None
    try:
        if PROFILE not in {"short", "long"}:
            raise RuntimeError("unsupported_soak_profile")
        if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1" or os.getenv("ERPSON_SUPABASE_PROJECT_REF") != PROJECT_REF:
            raise RuntimeError("protected_cloud_scope_blocked")
        if os.getenv("ERPSON_CLOUD_GATEWAY_SOAK_E2E_ENABLED") != "1":
            raise RuntimeError("gateway_soak_feature_gate_blocked")
        if os.getenv("ERPSON_CLOUD_OPCUA_E2E_ENABLED") != "true":
            raise RuntimeError("opcua_owner_authorization_missing")
        token = os.getenv("GATEWAY_TOKEN", "")
        if len(token) < 32 or not os.getenv("ERPSON_FIXTURE_DATABASE_URL"):
            raise RuntimeError("cloud_credentials_missing")
        pool = int(os.getenv("ERPSON_DB_POOL_SIZE", "-1"))
        overflow = int(os.getenv("ERPSON_DB_MAX_OVERFLOW", "-1"))
        reserved = int(os.getenv("ERPSON_DB_RESERVED_CONNECTIONS", "-1"))
        additional = int(os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET", "-1"))
        from cloud_gateway_backlog_e2e import _runtime_budget_report
        budget = _runtime_budget_report()
        report["runtime_connection_budget"] = budget
        if (pool, overflow, reserved, additional) != (3, 0, 1, 0) or budget["planned"] != 4:
            raise RuntimeError("connection_budget_profile_mismatch")
        preflight_budget = budget.get("preflight_observation")
        if not isinstance(preflight_budget, dict) or preflight_budget.get("within_role_limit") is not True:
            raise RuntimeError("connection_budget_preflight_blocked")
        config = {"tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY,
                  "machines": [{"machine_id": item, "tags": []} for item in MACHINES]}
        cleanup = FixtureCleanup(config, token, "phase231_ci")
        report.update(status="running", work_started_at_utc=datetime.now(timezone.utc).isoformat(),
                      cleanup_attempted=True, runtime_connection_budget=budget)
        run_id = uuid4().hex[:12]
        api_url = os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000")
        api_pid = None
        api_pid_file = Path(os.getenv("RUNNER_TEMP", "/tmp")) / "erp-api.pid"
        try:
            api_pid = int(api_pid_file.read_text().strip())
        except (OSError, ValueError):
            pass
        with tempfile.TemporaryDirectory(prefix="phase242-gateway-soak-") as directory:
            from gateway_soak_harness import run_profile
            report["workload_started"] = True
            report["status"] = "running"
            started_at = datetime.now(timezone.utc)
            run = asyncio.run(run_profile(profile=PROFILE, workdir=Path(directory), api_url=api_url,
                token=token, run_id=run_id, tenant_id=TENANT_A, factory_id=FACTORY,
                gateway_id=GATEWAY, machine_ids=tuple(MACHINES), api_pid=api_pid))
            report.update({k: v for k, v in run.items() if k not in {"final_queue", "observations"}})
            report["generation_target_seconds"] = run["generation_target_seconds"]
            queue = run["final_queue"]
            generated = set(queue.get("generated_ids", set()))
            source_ids = set(queue.get("source_read_ids", set()))
            manifest_ids = set(queue.get("manifest_ids", set()))
            attempted = set(queue.get("attempted_ids", set()))
            acked = set(queue.get("acknowledged_ids", set()))
            from backend.app.models import MachineLatestValue, Telemetry
            settlement = asyncio.run(_settle_api(api_url, token, run_id, timeout=120))
            report["settlement"] = settlement
            if settlement.get("settled") is not True:
                raise RuntimeError("server_settlement_unconfirmed")
            reconciled = _database_reconcile(cleanup, generated, started_at)
            telemetry_rows, receipt_ids, persisted_ids, run_window_ids, duplicate_rows, snapshots, health_ids = reconciled
            persisted = set(persisted_ids)
            unknown = run_window_ids - generated
            missing = generated - persisted
            from sqlalchemy import select
            from backend.app.models import TelemetryIngestionReceipt
            with cleanup.Session() as db:
                run_window_receipts = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.tenant_id == TENANT_A,
                    TelemetryIngestionReceipt.factory_id == FACTORY,
                    TelemetryIngestionReceipt.gateway_id == GATEWAY,
                    TelemetryIngestionReceipt.accepted_at >= started_at)).all())
            unknown_receipts = run_window_receipts - generated
            missing_receipts = generated - set(receipt_ids)
            pending_queue_ids = set(queue.get("outbound_ids", set())) | set(queue.get("error_ids", set()))
            unknown_attempted = attempted - generated
            missing_attempted = generated - attempted
            unknown_acked = acked - generated
            missing_acked = generated - acked
            source_mismatch = len(source_ids ^ manifest_ids) + len(generated ^ source_ids)
            snapshot_latest = {}
            for machine_id in MACHINES:
                machine_rows = [row for row in telemetry_rows if row.machine_id == machine_id]
                if machine_rows:
                    latest = max(machine_rows, key=lambda row: row.timestamp.replace(tzinfo=timezone.utc)
                                 if row.timestamp.tzinfo is None else row.timestamp.astimezone(timezone.utc))
                    snapshot_latest[machine_id] = str(latest.message_id)
            snapshot_ok = (set(snapshots) == set(MACHINES) and set(snapshot_latest) == set(MACHINES)
                and all(str(snapshots[mid].message_id) == snapshot_latest[mid] for mid in MACHINES))
            queue_summary = {k: queue.get(k) for k in
                ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")}
            resource = run["resource_report"]
            from gateway_soak_harness import evaluate_acceptance, validate_required_resource_measurements
            resource_validation = validate_required_resource_measurements(run)
            failures = evaluate_acceptance(run, generated_ids=generated, source_ids=source_ids,
                manifest_ids=manifest_ids, attempted_ids=attempted, acknowledged_ids=acked,
                persisted_ids=persisted, receipt_ids=set(receipt_ids), unknown_ids=unknown,
                missing_ids=missing, duplicate_rows=duplicate_rows,
                snapshot_ordering_verified=snapshot_ok, settlement_confirmed=True,
                resource_validation=resource_validation)
            if unknown or missing or unknown_receipts or missing_receipts:
                failures.append("database_missing_or_unknown_ids")
            if missing_attempted or unknown_attempted or missing_acked or unknown_acked or pending_queue_ids:
                failures.append("durable_queue_id_settlement_mismatch")
            report.update({"status": "passed" if not failures else "failed", "passed": not failures,
                "failure_category": None if not failures else failures[0], "failed_conditions": failures,
                "source_read_ids_count": len(source_ids), "independent_manifest_ids_count": len(manifest_ids),
                "durably_queued_ids_count": len(generated), "generated_ids_count": len(generated),
                "attempted_ids_count": len(attempted),
                "acknowledged_ids_count": len(acked), "sqlite_deleted_ids_count": len(generated & acked),
                "persisted_telemetry_ids_count": len(persisted),
                "persisted_receipt_ids_count": len(receipt_ids), "missing_ids_count": len(missing),
                "unknown_ids_count": len(unknown), "duplicate_rows": duplicate_rows,
                "missing_receipt_ids_count": len(missing_receipts),
                "unknown_receipt_ids_count": len(unknown_receipts),
                "missing_attempted_ids_count": len(missing_attempted),
                "unknown_attempted_ids_count": len(unknown_attempted),
                "missing_acknowledged_ids_count": len(missing_acked),
                "unknown_acknowledged_ids_count": len(unknown_acked),
                "unresolved_queue_ids_count": len(pending_queue_ids),
                "source_read_manifest_mismatch_count": source_mismatch,
                "queue_id_reconciliation": {"generated_equals_source": generated == source_ids,
                    "independent_manifest_matches_source": source_ids == manifest_ids,
                    "attempted_equals_acknowledged": attempted == acked,
                    "acked_equals_persisted": acked == persisted,
                    "telemetry_equals_receipts": persisted == set(receipt_ids)},
                "final_queue": queue_summary, "sqlite_integrity": queue.get("sqlite_integrity"),
                "sqlite_bytes": queue.get("sqlite_bytes"), "sqlite_wal_bytes": queue.get("wal_bytes"),
                "snapshot_ordering_verified": snapshot_ok,
                "machine_snapshot_count": len(snapshots), "generated_machine_latest_ids_count": len(snapshot_latest),
                "database_health_rows_count": len(health_ids),
                "cleanup_attempted": True, "server_settlement": settlement,
                "resource_report": resource, "resource_report_available": resource_validation["available"],
                "resource_measurement_validation": resource_validation,
                "resource_targets": {"status": "proposal_for_owner_review",
                    "process_rss_growth_after_drain_bytes_max": 33554432,
                    "gateway_thread_count_max": 32, "gateway_fd_count_max": 128,
                    "post_drain_queue_growth_max": 0}})
            if report["status"] == "failed":
                report["failed_conditions"] = failures
            report["cleanup_succeeded"] = bool(cleanup.cleanup())
            if report["cleanup_succeeded"] is not True:
                report.update(status="failed", passed=False, failure_category="scoped_cleanup_failed",
                              failed_conditions=["scoped_cleanup_failed"])
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        _write(report)
    except Exception as exc:
        category = str(exc) if str(exc) in {"server_settlement_unconfirmed",
            "source_manifest_enqueue_reconciliation_failed", "healthy_recovery_window_not_observed_before_next_fault",
            "final_healthy_recovery_window_not_observed", "fault_window_exceeded_generation_boundary"} else type(exc).__name__
        report.update(status="failed" if cleanup is not None else "blocked", passed=False,
                      failure_category=category, failed_conditions=[category],
                      duration_seconds=round(time.monotonic()-started, 3), cleanup_attempted=cleanup is not None)
        # On failure, only clean after successful settlement and independently bounded IDs.
        if cleanup is not None and report.get("workload_started"):
            try:
                from sqlalchemy import select
                from backend.app.models import Telemetry, GatewayHealth
                barriers = settlement or asyncio.run(_settle_api(os.getenv("ERPSON_API_URL", "http://127.0.0.1:8000"), token, run_id, timeout=120))
                if barriers.get("settled") is True:
                    with cleanup.Session() as db:
                        ids = set(db.scalars(select(Telemetry.message_id).where(
                            Telemetry.tenant_id == TENANT_A, Telemetry.factory_id == FACTORY,
                            Telemetry.gateway_id == GATEWAY, Telemetry.received_at >= started_at)).all())
                        health = set(db.scalars(select(GatewayHealth.id).where(
                            GatewayHealth.tenant_id == TENANT_A, GatewayHealth.gateway_id == GATEWAY,
                            GatewayHealth.observed_at >= started_at)).all())
                    if len(ids) <= 25000:
                        cleanup.record([{"message_id": value} for value in ids])
                        cleanup.record_health_ids(health)
                        report["cleanup_succeeded"] = bool(cleanup.cleanup())
                    else:
                        report["failure_category"] = "cleanup_inventory_over_bound"
                        report["cleanup_succeeded"] = False
            except Exception:
                report["cleanup_succeeded"] = False
        report["duration_seconds"] = round(time.monotonic()-started, 3)
        _write(report)
    finally:
        if cleanup is not None:
            cleanup.close()
    print(json.dumps({k: report.get(k) for k in ("profile", "status", "passed", "failure_category",
        "failed_conditions", "generation_measured_seconds", "cleanup_succeeded")}, sort_keys=True))
    return 0 if report.get("passed") is True else 1

if __name__ == "__main__":
    if sys.argv[1:] == ["--check-startup-guard"]:
        diagnostic = startup_guard_diagnostics()
        print(json.dumps(diagnostic, sort_keys=True, allow_nan=False))
        raise SystemExit(0 if not diagnostic["failed_conditions"] else 1)
    if sys.argv[1:]:
        raise SystemExit("unsupported command-line arguments")
    raise SystemExit(main())
