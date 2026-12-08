#!/usr/bin/env python3
"""Create allowlisted, credential-free JSON and Markdown summaries for the cloud workflow."""
from __future__ import annotations
import argparse, json, time
from pathlib import Path

BENCH_KEYS = (
    "run_id", "scope", "fixture_profile", "duration_seconds", "normal_window_duration_seconds", "normal_sampling_seconds", "virtual_machines",
    "normal_generated", "total_generated_including_burst", "accepted", "inserted", "duplicates",
    "retry", "rejected", "http_errors", "normal_message_rate", "capacity_burst_messages_per_second",
    "api_ack_ms", "source_to_api_ack_ms", "server_persistence_ms", "sql_statement_calls_per_batch",
    "message_id_integrity", "cleanup_succeeded", "run_error", "cleanup_error",
    "gateway_sqlite_queue", "history_backlog_test", "browser_render_latency", "note",
)
AUTH_KEYS = ("test", "project_ref", "duration_seconds", "login", "tenant_isolation", "http_statuses", "passed", "failure")
BROWSER_KEYS = ("test", "project_ref", "duration_seconds", "stage", "error_category", "browser_started", "auth_form_rendered", "login_succeeded", "dashboard_rendered", "passed", "secrets_written")
SHUTDOWN_STAGE_KEYS = (
    "signal_received", "collector_stopped", "drain_started", "drain_finished",
    "sender_workers_stopped", "heartbeat_stopped", "opcua_disconnected", "http_client_closed",
    "sqlite_closed", "main_coroutine_finished", "asyncio_run_shutdown_started",
    "default_executor_shutdown", "process_exited",
)
E2E_KEYS = ("test", "project_ref", "duration_seconds", "simulator_started", "gateway_started",
    "fastapi_ready", "gateway_process_exit_zero", "gateway_exit_code", "shutdown_reason",
    "shutdown_duration_seconds", "queue_drain_duration_seconds", "shutdown_parent_budget_seconds",
    "shutdown_stages", "shutdown_failure_stage", "opcua_disconnect_fallback", "total_generated_messages",
    "unique_telemetry_ids", "unique_receipt_ids", "acknowledged_messages", "pending_messages",
    "in_flight_messages", "in_flight_messages_at_shutdown", "retry_count", "duplicate_count", "duplicate_enqueue_count",
    "lost_unaccounted_messages", "telemetry_count", "receipt_count", "machine_count",
    "source_opcua_only", "message_id_integrity", "gateway_sqlite_queue_start", "gateway_sqlite_queue_end",
    "gateway_sqlite_error_queue_end", "gateway_sqlite_blocked_end", "opcua_to_db_persist_ms_p50",
    "opcua_to_db_persist_ms_p95", "cleanup_attempted", "cleanup_succeeded", "e2e_passed",
    "failed_conditions", "passed", "failure")


def sanitize_shutdown_stages(raw):
    raw = raw if isinstance(raw, dict) else {}
    stages = {}
    for name in SHUTDOWN_STAGE_KEYS:
        value = raw.get(name, {})
        value = value if isinstance(value, dict) else {}
        item = {"completed": value.get("completed") is True}
        for key in ("elapsed_seconds", "duration_seconds"):
            number = value.get(key)
            item[key] = number if isinstance(number, (int, float)) and not isinstance(number, bool) else None
        stages[name] = item
    return stages


def load(path):
    if not path or not Path(path).is_file():
        return None
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--benchmark")
    parser.add_argument("--auth")
    parser.add_argument("--browser")
    parser.add_argument("--opcua-e2e")
    parser.add_argument("--opcua-e2e-requested", action="store_true")
    parser.add_argument("--benchmark-requested", action="store_true")
    parser.add_argument("--auth-requested", action="store_true")
    parser.add_argument("--browser-requested", action="store_true")
    parser.add_argument("--workflow-status", required=True, choices=("success", "failure", "blocked", "cancelled"))
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--started-at-file")
    parser.add_argument("--preflight-passed-file")
    args = parser.parse_args()
    benchmark, auth, browser, opcua_e2e = load(args.benchmark), load(args.auth), load(args.browser), load(args.opcua_e2e)
    sanitized_benchmark = {key: benchmark[key] for key in BENCH_KEYS if benchmark and key in benchmark}
    sanitized_auth = {key: auth[key] for key in AUTH_KEYS if auth and key in auth}
    sanitized_browser = {key: browser[key] for key in BROWSER_KEYS if browser and key in browser}
    sanitized_e2e = {key: opcua_e2e[key] for key in E2E_KEYS if opcua_e2e and key in opcua_e2e}
    if opcua_e2e is not None:
        sanitized_e2e["shutdown_stages"] = sanitize_shutdown_stages(opcua_e2e.get("shutdown_stages"))
        failure_stage = opcua_e2e.get("shutdown_failure_stage")
        sanitized_e2e["shutdown_failure_stage"] = failure_stage if failure_stage in SHUTDOWN_STAGE_KEYS else None
    run_tested = benchmark is not None
    auth_tested = auth is not None
    browser_tested = browser is not None
    e2e_tested = opcua_e2e is not None
    selected_checks_passed = args.workflow_status == "success" and (not args.benchmark_requested or (run_tested and
        benchmark.get("message_id_integrity") is True and benchmark.get("cleanup_succeeded") is True and
        not benchmark.get("http_errors") and not benchmark.get("retry") and not benchmark.get("rejected"))) and (
        not args.auth_requested or (auth_tested and auth.get("passed") is True)) and (
        not args.browser_requested or (browser_tested and browser.get("passed") is True)) and (
        not args.opcua_e2e_requested or (e2e_tested and opcua_e2e.get("e2e_passed", opcua_e2e.get("passed")) is True
            and opcua_e2e.get("message_id_integrity") is True and opcua_e2e.get("cleanup_succeeded") is True))
    generated = (int(benchmark.get("total_generated_including_burst", 0)) if run_tested else
                 (int(opcua_e2e.get("total_generated_messages", 0)) if e2e_tested else None))
    recorded = (int(benchmark.get("inserted", 0)) if run_tested else
                (int(opcua_e2e.get("unique_telemetry_ids", 0)) if e2e_tested else None))
    preflight_passed = bool(args.preflight_passed_file and Path(args.preflight_passed_file).is_file())
    failed_tests = []
    if args.workflow_status != "success" and not preflight_passed:
        failed_tests.append("workflow_or_preflight")
    if args.benchmark_requested and not run_tested: failed_tests.append("benchmark_report_missing")
    if args.auth_requested and not auth_tested: failed_tests.append("auth_report_missing")
    if args.browser_requested and not browser_tested: failed_tests.append("browser_report_missing")
    if args.opcua_e2e_requested and not e2e_tested: failed_tests.append("opcua_gateway_e2e_report_missing")
    if e2e_tested and not (opcua_e2e.get("e2e_passed", opcua_e2e.get("passed"))
                           and opcua_e2e.get("message_id_integrity")):
        failed_tests.append("opcua_gateway_e2e")
        for condition in opcua_e2e.get("failed_conditions", []):
            if isinstance(condition, str) and condition.replace("_", "").isalnum():
                failed_tests.append(f"opcua_e2e:{condition[:80]}")
    if e2e_tested and opcua_e2e.get("cleanup_succeeded") is not True:
        failed_tests.append("opcua_scoped_cleanup")
    if run_tested and not (benchmark.get("message_id_integrity") and benchmark.get("cleanup_succeeded")):
        failed_tests.append("message_integrity_or_cleanup")
    if run_tested and (benchmark.get("http_errors") or benchmark.get("retry") or benchmark.get("rejected")):
        failed_tests.append("telemetry_http_ingestion")
    if auth_tested and not auth.get("passed"): failed_tests.append("auth_tenant_isolation")
    if browser_tested and not browser.get("passed"): failed_tests.append("playwright_browser_smoke")
    durations = [float(item.get("duration_seconds", 0)) for item in (benchmark, auth, browser, opcua_e2e) if item]
    ack = benchmark.get("api_ack_ms", {}) if run_tested else {}
    e2e_ack = sanitized_e2e if e2e_tested else {}
    workflow_elapsed = None
    if args.started_at_file and Path(args.started_at_file).is_file():
        try: workflow_elapsed = max(0, round(time.time() - float(Path(args.started_at_file).read_text().strip()), 3))
        except Exception: workflow_elapsed = None
    summary_metrics = {
        "workflow_test_duration_seconds": workflow_elapsed,
        "selected_test_duration_seconds": round(sum(durations), 3),
        "generated_message_count": generated,
        "recorded_message_count": recorded,
        "unique_receipt_count": e2e_ack.get("unique_receipt_ids") if e2e_tested else None,
        "acknowledged_message_count": e2e_ack.get("acknowledged_messages") if e2e_tested else None,
        "pending_message_count": e2e_ack.get("pending_messages") if e2e_tested else None,
        "in_flight_message_count": e2e_ack.get("in_flight_messages") if e2e_tested else None,
        "in_flight_at_shutdown_count": e2e_ack.get("in_flight_messages_at_shutdown") if e2e_tested else None,
        "gateway_exit_code": e2e_ack.get("gateway_exit_code") if e2e_tested else None,
        "shutdown_reason": e2e_ack.get("shutdown_reason") if e2e_tested else None,
        "shutdown_duration_seconds": e2e_ack.get("shutdown_duration_seconds") if e2e_tested else None,
        "queue_drain_duration_seconds": e2e_ack.get("queue_drain_duration_seconds") if e2e_tested else None,
        "shutdown_parent_budget_seconds": e2e_ack.get("shutdown_parent_budget_seconds") if e2e_tested else None,
        "shutdown_stages": e2e_ack.get("shutdown_stages") if e2e_tested else None,
        "shutdown_failure_stage": e2e_ack.get("shutdown_failure_stage") if e2e_tested else None,
        "opcua_disconnect_fallback": e2e_ack.get("opcua_disconnect_fallback") if e2e_tested else None,
        "starting_queue_count": e2e_ack.get("gateway_sqlite_queue_start") if e2e_tested else None,
        "ending_queue_count": e2e_ack.get("gateway_sqlite_queue_end") if e2e_tested else None,
        "throughput_messages_per_second": benchmark.get("normal_message_rate") if run_tested else None,
        "api_ack_latency_ms_p50": ack.get("p50") if run_tested else None,
        "api_ack_latency_ms_p95": ack.get("p95") if run_tested else None,
        "opcua_to_db_persist_latency_ms_p50": e2e_ack.get("opcua_to_db_persist_ms_p50") if e2e_tested else None,
        "opcua_to_db_persist_latency_ms_p95": e2e_ack.get("opcua_to_db_persist_ms_p95") if e2e_tested else None,
        "estimated_lost_message_count": (max(0, generated - int(benchmark.get("accepted", 0))) if run_tested
            else (e2e_ack.get("lost_unaccounted_messages") if e2e_tested else None)),
        "lost_unaccounted_message_count": e2e_ack.get("lost_unaccounted_messages") if e2e_tested else None,
        "duplicate_count": benchmark.get("duplicates") if run_tested else (e2e_ack.get("duplicate_count") if e2e_tested else None),
        "retry_count": benchmark.get("retry") if run_tested else (e2e_ack.get("retry_count") if e2e_tested else None),
        "error_queue_count": e2e_ack.get("gateway_sqlite_error_queue_end") if e2e_tested else None,
        "blocked_queue_count": e2e_ack.get("gateway_sqlite_blocked_end") if e2e_tested else None,
        "error_count": ((int(benchmark.get("http_errors", 0)) + int(benchmark.get("rejected", 0))) if run_tested
            else (e2e_ack.get("gateway_sqlite_error_queue_end") if e2e_tested else None)),
        "failed_tests": failed_tests,
        "cleanup_result": (benchmark.get("cleanup_succeeded") if run_tested else
            (e2e_ack.get("cleanup_succeeded") if e2e_tested else
             ("not completed; no benchmark report" if args.benchmark_requested or args.opcua_e2e_requested
              else "not applicable / benchmark not selected"))),
    }
    not_measured = [
        "OPC UA simulator to Gateway to Supabase full path (unless optional E2E selected)",
        "3,500-history cloud backlog while live continues (CI PostgreSQL profile is isolated, not Supabase)",
        "Gateway SQLite queue restart/recovery and connection-interruption backlog drain",
        "MQTT broker QoS/application ACK path",
        "Browser-rendered ERP p50/p95 latency",
        "10-minute load unless explicitly selected and a benchmark report exists",
    ]
    if e2e_tested:
        not_measured[0] = "Production PLC-to-Gateway behavior; E2E uses only the synthetic OPC UA simulator"
    summary = {
        "report_version": 1,
        "workflow_status": args.workflow_status,
        "selected_checks_passed": selected_checks_passed,
        "read_only_preflight_passed": preflight_passed,
        "benchmark": sanitized_benchmark if run_tested else {"status": "report missing" if args.benchmark_requested else "not selected"},
        "auth_tenant_smoke": sanitized_auth if auth_tested else {"status": "report missing" if args.auth_requested else "not selected"},
        "playwright_browser_smoke": sanitized_browser if browser_tested else {"status": "report missing" if args.browser_requested else "not selected"},
        "opcua_gateway_supabase_e2e": sanitized_e2e if e2e_tested else {"status": "report missing" if args.opcua_e2e_requested else "not selected"},
        "metrics": summary_metrics,
        "queue_counts": {"starting": e2e_ack.get("gateway_sqlite_queue_start") if e2e_tested else None,
                         "ending": e2e_ack.get("gateway_sqlite_queue_end") if e2e_tested else None,
                         "note": "Only the optional E2E uses a fresh runner-temp Gateway SQLite file; HTTP benchmark bypasses it."},
        "not_measured_in_this_cloud_workflow": not_measured,
        "secrets_written": False,
    }
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "cloud-integration-report.json").write_text(json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8")
    b = sanitized_benchmark
    rows = [
        "# ERP-SON Supabase integration run",
        "",
        f"- Workflow result: **{args.workflow_status}**",
        f"- Selected checks passed: **{selected_checks_passed}**",
        f"- Workflow test duration: **{workflow_elapsed if workflow_elapsed is not None else 'n/a'} s**",
        f"- Direct HTTP benchmark: **{'reported' if run_tested else 'not run / no report'}**",
    ]
    if run_tested:
        rows += [
            f"- Duration: {b.get('duration_seconds', 'n/a')} s",
            f"- Generated: {b.get('total_generated_including_burst', 'n/a')} (normal window {b.get('normal_generated', 'n/a')})",
            f"- Accepted / inserted: {b.get('accepted', 'n/a')} / {b.get('inserted', 'n/a')}",
            f"- Start/end Gateway queue: **not measured** (direct HTTP bypass)",
            f"- Normal API rate / burst capacity: {b.get('normal_message_rate', 'n/a')} / {b.get('capacity_burst_messages_per_second', 'n/a')} msg/s",
            f"- API ACK latency p50/p95: {b.get('api_ack_ms', {}).get('p50', 'n/a')} / {b.get('api_ack_ms', {}).get('p95', 'n/a')} ms",
            f"- Source-to-API ACK p50/p95: {b.get('source_to_api_ack_ms', {}).get('p50', 'n/a')} / {b.get('source_to_api_ack_ms', {}).get('p95', 'n/a')} ms",
            f"- Estimated unaccepted IDs: {max(0, int(b.get('total_generated_including_burst', 0)) - int(b.get('accepted', 0)))}",
            f"- Duplicates / retries / rejects / HTTP errors: {b.get('duplicates', 'n/a')} / {b.get('retry', 'n/a')} / {b.get('rejected', 'n/a')} / {b.get('http_errors', 'n/a')}",
            f"- Message-ID integrity / cleanup: {b.get('message_id_integrity', 'n/a')} / {b.get('cleanup_succeeded', 'n/a')}",
        ]
    if e2e_tested:
        rows += ["", "## OPC UA simulator → Gateway → temporary SQLite → FastAPI → Supabase",
                 f"- Simulator / Gateway / FastAPI: {sanitized_e2e.get('simulator_started')} / {sanitized_e2e.get('gateway_started')} / {sanitized_e2e.get('fastapi_ready')}",
                 f"- OPC UA telemetry / receipts / machines: {sanitized_e2e.get('telemetry_count')} / {sanitized_e2e.get('receipt_count')} / {sanitized_e2e.get('machine_count')}",
                 f"- Generated / unique DB telemetry / unique receipts / acknowledged: {sanitized_e2e.get('total_generated_messages')} / {sanitized_e2e.get('unique_telemetry_ids')} / {sanitized_e2e.get('unique_receipt_ids')} / {sanitized_e2e.get('acknowledged_messages')}",
                 f"- Pending / in-flight-at-shutdown / ending in-flight / retries / duplicate ACKs / unaccounted: {sanitized_e2e.get('pending_messages')} / {sanitized_e2e.get('in_flight_messages_at_shutdown')} / {sanitized_e2e.get('in_flight_messages')} / {sanitized_e2e.get('retry_count')} / {sanitized_e2e.get('duplicate_count')} / {sanitized_e2e.get('lost_unaccounted_messages')}",
                 f"- ID integrity / SQLite ending pending / error queue / blocked: {sanitized_e2e.get('message_id_integrity')} / {sanitized_e2e.get('gateway_sqlite_queue_end')} / {sanitized_e2e.get('gateway_sqlite_error_queue_end')} / {sanitized_e2e.get('gateway_sqlite_blocked_end')}",
                 f"- Gateway exit / shutdown / drain seconds: {sanitized_e2e.get('gateway_exit_code')} / {sanitized_e2e.get('shutdown_reason')} / {sanitized_e2e.get('shutdown_duration_seconds')} / {sanitized_e2e.get('queue_drain_duration_seconds')}",
                 f"- Shutdown last incomplete stage: {sanitized_e2e.get('shutdown_failure_stage') or 'none reported'}; OPC UA socket fallback: {sanitized_e2e.get('opcua_disconnect_fallback')}",
                 f"- Shutdown stage timings (safe stage names / numeric data): {json.dumps(sanitized_e2e.get('shutdown_stages'), sort_keys=True, separators=(',', ':'))}",
                 f"- E2E / scoped cleanup: {sanitized_e2e.get('e2e_passed')} / {sanitized_e2e.get('cleanup_succeeded')} (separate results)",
                 f"- Failed conditions: {', '.join(sanitized_e2e.get('failed_conditions') or []) or 'none'}",
                 f"- OPC UA gateway timestamp to Supabase persistence p50/p95 (not HTTP ACK round-trip): {sanitized_e2e.get('opcua_to_db_persist_ms_p50')} / {sanitized_e2e.get('opcua_to_db_persist_ms_p95')} ms",
                 "- This is a short synthetic smoke, not a 10-minute capacity test or connection-loss/restart recovery test."]
    if auth_tested:
        rows += ["", "## Supabase Auth / tenant scope",
                 f"- Sign-in A/B: {sanitized_auth.get('login')}",
                 f"- Tenant isolation assertions: {sanitized_auth.get('tenant_isolation')}",
                 f"- Duration: {sanitized_auth.get('duration_seconds', 'n/a')} s"]
    if browser_tested:
        rows += ["", "## Playwright / browser",
                 f"- Login form / sign-in / dashboard: {sanitized_browser.get('auth_form_rendered')} / {sanitized_browser.get('login_succeeded')} / {sanitized_browser.get('dashboard_rendered')}",
                 f"- Failure stage/category: {sanitized_browser.get('stage', 'n/a')} / {sanitized_browser.get('error_category', 'none')}",
                 f"- Duration: {sanitized_browser.get('duration_seconds', 'n/a')} s"]
    rows += ["", "## Not measured by this run", ""] + [f"- {item}" for item in summary["not_measured_in_this_cloud_workflow"]]
    rows += ["", "No DSN, passwords, API keys, bearer tokens, certificate contents, or raw service logs are included.", ""]
    (out / "cloud-integration-report.md").write_text("\n".join(rows), encoding="utf-8")
    print(f"Sanitized reports written: {out / 'cloud-integration-report.json'} and .md")
    return 0 if selected_checks_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
