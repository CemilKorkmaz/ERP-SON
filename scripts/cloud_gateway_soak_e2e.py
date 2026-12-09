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


def _write(report: dict) -> None:
    path = Path(os.getenv(REPORT_ENV, "/tmp/gateway-soak-report.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    safe = dict(report)
    safe["secret_free"] = True
    safe["profile"] = PROFILE
    path.write_text(json.dumps(safe, sort_keys=True, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    path.chmod(0o600)
    lines = ["# Phase 2.4.2 Gateway soak", "", f"- Profile: **{PROFILE}**",
        f"- Status: **{str(safe.get('status', 'blocked')).upper()}**",
        f"- Generation: `{safe.get('generation_measured_seconds')}` seconds",
        f"- Cloud workload started: `{str(bool(safe.get('workload_started'))).lower()}`",
        f"- Failure category: `{safe.get('failure_category') or 'none'}`", "",
        "This report distinguishes requested fault schedules from measured fault windows. "
        "RSS increase alone is not classified as a leak; backlog-period and post-drain trends are separate.", ""]
    path.with_suffix(".md").write_text("\n".join(lines), encoding="utf-8")
    path.with_suffix(".md").chmod(0o600)


def _blocked(reason: str) -> dict:
    return {"test": "phase242_gateway_long_running_soak", "profile": PROFILE,
        "status": "blocked", "passed": False, "failure_category": reason,
        "failed_conditions": [reason], "workload_started": False,
        "generation_target_seconds": 180 if PROFILE == "short" else 3600,
        "generation_measured_seconds": None, "machine_count": 3,
        "poll_interval_seconds": 2, "resource_report": None,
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
            required_measurements = [resource.get("gateway", {}).get("availability"),
                resource.get("api", {}).get("availability"),
                resource.get("queue", {}).get("backlog_growth_during_generation"),
                resource.get("queue", {}).get("drain_growth_after_generation_end"),
                resource.get("queue", {}).get("post_drain_growth"),
                queue.get("sqlite_integrity") == "ok", queue.get("sqlite_bytes") is not None,
                queue.get("wal_bytes") is not None, run.get("opcua_metrics", {}).get("available") is True,
                run.get("scheduling_metrics", {}).get("available") is True,
                run.get("sampling_metrics", {}).get("available") is True,
                run.get("sampling_metrics", {}).get("machine_count") == 3,
                run.get("sampling_metrics", {}).get("clock_anomaly_count") == 0,
                run.get("sampling_metrics", {}).get("interval_seconds", {}).get("p95") is not None,
                run.get("sampling_metrics", {}).get("delay_ms", {}).get("p95") is not None,
                (run.get("http_metrics", {}).get("response_latency_ms", {}).get("count", 0) or 0) > 0,
                run.get("gateway_timing_aggregates", {}).get("clock_or_stamp_anomaly_count") == 0,
                run.get("live_latency_populations_ms", {}).get("populations_are_disjoint") is True,
                (run.get("live_latency_populations_ms", {}).get("healthy_source_read_to_ack", {}).get("count", 0) or 0) > 0,
                (run.get("live_latency_populations_ms", {}).get("interruption_origin_source_read_to_ack", {}).get("count", 0) or 0) > 0]
            from gateway_soak_harness import evaluate_acceptance
            failures = evaluate_acceptance(run, generated_ids=generated, source_ids=source_ids,
                manifest_ids=manifest_ids, attempted_ids=attempted, acknowledged_ids=acked,
                persisted_ids=persisted, receipt_ids=set(receipt_ids), unknown_ids=unknown,
                missing_ids=missing, duplicate_rows=duplicate_rows,
                snapshot_ordering_verified=snapshot_ok, settlement_confirmed=True,
                resource_measurements_available=all(required_measurements))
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
                "resource_report": resource, "resource_report_available": all(required_measurements),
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
