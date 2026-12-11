#!/usr/bin/env python3
"""Validate CI cloud inputs, materialize a temporary CA and normalized TLS DSNs.

All secret values are read from the process environment, never printed or written to
tracked files. A sanitized environment file is emitted for later trusted steps only.
"""
from __future__ import annotations

import base64
import json
import os
import ssl
import sys
from pathlib import Path
import argparse
import shlex
import uuid

from sqlalchemy.engine import make_url

EXPECTED_REF = "dycumykhciwzplyiqftz"
PREPARATION_GUARD_REASONS = {
    "cloud_execution_enabled": "cloud_execution_disabled",
    "project_scope_matches": "project_scope_mismatch",
    "opcua_authorized": "opcua_authorization_missing_or_disabled",
    "offline_recovery_profile_enabled": "offline_recovery_profile_missing_or_disabled",
    "required_credentials_available": "required_credential_unavailable",
    "connection_budget_matches": "connection_budget_mismatch",
}


def _write_blocked_recovery_report() -> None:
    """Persist sanitized fail-closed diagnostics if recovery preparation itself blocks."""
    if "--require-gateway-offline-recovery" not in sys.argv:
        return
    path_value = os.getenv("ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT", "")
    if not path_value:
        return
    run_opcua = os.getenv("RUN_OPCUA_E2E", "false").lower() == "true"
    run_burst = os.getenv("RUN_BURST_DIAGNOSTIC", "false").lower() == "true"
    pool_size = 2 if (run_opcua or run_burst) else 3
    additional_pool = 1 if run_opcua else 0
    checks = {
        "cloud_execution_enabled": os.getenv("ERPSON_CLOUD_TEST_ENABLED") == "true",
        "project_scope_matches": os.getenv("ERPSON_SUPABASE_PROJECT_REF") == EXPECTED_REF,
        "opcua_authorized": os.getenv("ERPSON_CLOUD_OPCUA_E2E_ENABLED") == "true",
        "offline_recovery_profile_enabled": (
            os.getenv("RUN_GATEWAY_OFFLINE_RECOVERY", "false").lower() == "true"),
        "required_credentials_available": (len(os.getenv("ERPSON_CLOUD_TEST_GATEWAY_TOKEN", "")) >= 32
            and bool(os.getenv("ERPSON_CLOUD_RUNTIME_DATABASE_URL", ""))
            and bool(os.getenv("ERPSON_CLOUD_CLEANUP_DATABASE_URL", ""))),
        "connection_budget_matches": (pool_size == 3 and additional_pool == 0
            and pool_size + additional_pool + 1 == 4),
    }
    failures = [reason for key, reason in PREPARATION_GUARD_REASONS.items() if not checks[key]]
    category = failures[0] if failures else "preparation_configuration_invalid"
    report = {"test": "phase241_gateway_offline_recovery", "status": "blocked", "passed": False,
        "failure_category": category, "failed_conditions": failures or [category],
        "startup_guard_checks": checks, "workload_started": False,
        "workload_duration_seconds": None, "duration_seconds": None,
        "scenario_a": {"status": "blocked"}, "scenario_b": {"status": "blocked"},
        "scenario_c": {"status": "blocked"}, "cleanup_attempted": False,
        "cleanup_succeeded": None, "secret_free": True}
    path = Path(path_value)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)
    path.chmod(0o600)
    markdown = path.with_suffix(".md")
    markdown.write_text("# Phase 2.4.1 Gateway Recovery\n\n- Status: **BLOCKED**\n"
        f"- Failure category: `{category}`\n- Fixed reasons: `{', '.join(failures or [category])}`\n",
        encoding="utf-8")
    markdown.chmod(0o600)


def _write_blocked_gateway_mqtt_report() -> None:
    if "--require-gateway-mqtt" not in sys.argv:
        return
    path_value = os.getenv("ERPSON_CLOUD_GATEWAY_MQTT_REPORT", "")
    if not path_value:
        return
    report = {
        "schema_version": 2, "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt", "status": "blocked", "passed": False,
        "failure_category": "cloud_preparation_blocked",
        "failed_conditions": ["cloud_preparation_blocked"], "workload_started": False,
        "scenario_results": {name: {"status": "blocked", "duration_seconds": None} for name in (
            "normal_120s", "historical_3500_live", "broker_120s_recovery",
            "same_sqlite_gateway_restart", "commit_lost_ack_retry",
            "puback_before_persistence", "duplicate_out_of_order_latest",
            "tenant_and_transport_security")},
        "final_queue_measurements": {name: None for name in (
            "pending", "live_pending", "history_pending", "in_flight",
            "blocked_pending", "failed", "error_queue", "retry_deferred")},
        "cleanup_attempted": False, "cleanup_succeeded": None,
        "secret_free": True, "real_supabase_validation_status": "unverified_pending_owner_run",
    }
    path = Path(path_value)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)
    path.chmod(0o600)
    path.with_suffix(".md").write_text(
        "# Phase 2.5.2 MQTT acceptance\n\n- Status: **BLOCKED**\n"
        "- The protected runner did not start; no workload evidence was accepted.\n",
        encoding="utf-8")
    path.with_suffix(".md").chmod(0o600)


def _write_blocked_soak_report() -> None:
    if "--require-gateway-soak" not in sys.argv:
        return
    path_value = os.getenv("ERPSON_CLOUD_GATEWAY_SOAK_REPORT", "")
    if not path_value:
        return
    report = {"test": "phase242_gateway_soak", "profile": "long", "status": "blocked",
        "passed": False, "failure_category": "cloud_preparation_blocked",
        "failed_conditions": ["cloud_preparation_blocked"], "workload_started": False,
        "generation_target_seconds": 3600, "generation_measured_seconds": None,
        "resource_report": None, "secret_free": True}
    path = Path(path_value); path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    path.chmod(0o600)
    path.with_suffix(".md").write_text("# Phase 2.4.2 Gateway soak\n\n- Status: **BLOCKED**\n- Cloud preparation did not pass; the workload did not start.\n", encoding="utf-8")
    path.with_suffix(".md").chmod(0o600)


def stop(message: str) -> None:
    _write_blocked_recovery_report()
    _write_blocked_soak_report()
    _write_blocked_gateway_mqtt_report()
    print(f"Configuration blocked: {message}", file=sys.stderr)
    raise SystemExit(2)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--require-benchmark", action="store_true")
    parser.add_argument("--require-burst-diagnostic", action="store_true")
    parser.add_argument("--require-opcua-e2e", action="store_true")
    parser.add_argument("--require-gateway-backlog", action="store_true")
    parser.add_argument("--require-gateway-offline-recovery", action="store_true")
    parser.add_argument("--require-gateway-soak", action="store_true")
    parser.add_argument("--require-gateway-mqtt", action="store_true")
    required_args = parser.parse_args()
    root = Path(os.environ.get("RUNNER_TEMP", "/tmp")).resolve()
    expected_host = os.environ.get("ERPSON_EXPECTED_DB_HOST", "").strip()
    ca_b64 = os.environ.get("ERPSON_SUPABASE_CA_B64", "").strip()
    runtime_raw = os.environ.get("ERPSON_CLOUD_RUNTIME_DATABASE_URL", "")
    cleanup_raw = os.environ.get("ERPSON_CLOUD_CLEANUP_DATABASE_URL", "")
    gateway_token = os.environ.get("ERPSON_CLOUD_TEST_GATEWAY_TOKEN", "")
    run_opcua_e2e = os.environ.get("RUN_OPCUA_E2E", "false").lower() == "true"
    run_gateway_backlog = os.environ.get("RUN_GATEWAY_BACKLOG", "false").lower() == "true"
    run_gateway_offline_recovery = os.environ.get("RUN_GATEWAY_OFFLINE_RECOVERY", "false").lower() == "true"
    run_gateway_soak = os.environ.get("RUN_GATEWAY_SOAK", "false").lower() == "true"
    run_gateway_mqtt = os.environ.get("RUN_GATEWAY_MQTT", "false").lower() == "true"
    run_burst_diagnostic = os.environ.get("RUN_BURST_DIAGNOSTIC", "false").lower() == "true"
    if required_args.require_gateway_offline_recovery and not run_gateway_offline_recovery:
        stop("offline recovery authorization input must be enabled for the selected protected profile")
    if required_args.require_gateway_soak and not run_gateway_soak:
        stop("Gateway soak authorization input must be enabled for the selected protected profile")
    if required_args.require_gateway_mqtt and not run_gateway_mqtt:
        stop("Gateway MQTT authorization input must be enabled for the selected protected profile")
    connection_budget_report = os.environ.get("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", "").strip()
    runtime_connections_file = os.environ.get("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", "").strip()
    if os.environ.get("ERPSON_CLOUD_TEST_ENABLED") != "true":
        stop("environment variable ERPSON_CLOUD_TEST_ENABLED must equal true")
    if os.environ.get("ERPSON_SUPABASE_PROJECT_REF") != EXPECTED_REF:
        stop("configured Supabase project ref does not match the authorized project")
    if not expected_host or not ca_b64 or not runtime_raw:
        stop("runtime DSN, expected host, or CA bundle is missing")
    if (required_args.require_benchmark or required_args.require_burst_diagnostic or required_args.require_opcua_e2e or required_args.require_gateway_backlog or required_args.require_gateway_offline_recovery or required_args.require_gateway_soak or required_args.require_gateway_mqtt) and (not cleanup_raw or not gateway_token):
        stop("cloud write test requires the dedicated scoped cleanup DSN and CI Gateway token")
    if (required_args.require_opcua_e2e or required_args.require_gateway_backlog or required_args.require_gateway_offline_recovery or required_args.require_gateway_soak or required_args.require_gateway_mqtt) and os.environ.get("ERPSON_CLOUD_OPCUA_E2E_ENABLED") != "true":
        stop("Gateway/OPC UA cloud E2E additionally requires ERPSON_CLOUD_OPCUA_E2E_ENABLED=true")
    if gateway_token and (len(gateway_token) < 32 or "\n" in gateway_token or "\r" in gateway_token):
        stop("test gateway token must be a single-line random value of at least 32 characters")

    try:
        ca_bytes = base64.b64decode(ca_b64, validate=True)
        if len(ca_bytes) > 64 * 1024:
            stop("CA bundle exceeds the 64 KiB limit")
        ca_path = root / "erp-son-supabase-ca.pem"
        ca_path.write_bytes(ca_bytes)
        ca_path.chmod(0o600)
        ssl.create_default_context(cafile=str(ca_path))
    except SystemExit:
        raise
    except Exception:
        stop("CA value is not valid base64 PEM certificate data")

    def normalize(raw: str, required_user: str) -> str:
        try:
            url = make_url(raw)
        except Exception:
            stop("a database URL could not be parsed; the value was not displayed")
        if not url.drivername.startswith("postgresql") or not url.password or not url.username:
            stop("database URLs must be PostgreSQL DSNs with an explicit restricted login")
        if url.host != expected_host:
            stop("a database URL host does not match ERPSON_EXPECTED_DB_HOST")
        if url.username.split(".", 1)[0] != required_user:
            stop(f"database login must be the dedicated {required_user} role")
        query = dict(url.query)
        query["sslmode"] = "verify-full"
        query["sslrootcert"] = str(ca_path)
        return url.set(drivername="postgresql+psycopg", query=query).render_as_string(hide_password=False)

    runtime = normalize(runtime_raw, "erp_cloud_ci_runtime")
    cleanup = normalize(cleanup_raw, "erp_cloud_ci_cleanup") if cleanup_raw else ""
    instance_suffix = uuid.uuid4().hex[:12]
    api_application_name = f"erp-son-ci-api-{instance_suffix}"
    opcua_application_name = f"erp-son-ci-opcua-{instance_suffix}"
    env_file = root / "phase231-cloud-env.sh"
    lines = {
        "ERPSON_CLOUD_TEST_ENABLE": "1",
        "ERPSON_SUPABASE_PROJECT_REF": EXPECTED_REF,
        "ERPSON_EXPECTED_DB_HOST": expected_host,
        "SUPABASE_URL": f"https://{EXPECTED_REF}.supabase.co",
        "SUPABASE_JWT_ISSUER": f"https://{EXPECTED_REF}.supabase.co/auth/v1",
        "SUPABASE_JWT_AUDIENCE": "authenticated",
        "DATABASE_URL": runtime,
        "ERPSON_EXPECTED_RUNTIME_ROLE": "erp_cloud_ci_runtime",
        "ERPSON_CLOUD_CI_CA_PATH": str(ca_path),
        "APP_ENV": "cloud_test",
        "ERPSON_API_URL": "http://127.0.0.1:8000",
        "ERPSON_CLOUD_GATEWAY_BACKLOG_E2E_ENABLED": "1" if run_gateway_backlog else "0",
        "ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_E2E_ENABLED": "1" if run_gateway_offline_recovery else "0",
        "ERPSON_CLOUD_GATEWAY_SOAK_E2E_ENABLED": "1" if run_gateway_soak else "0",
        "ERPSON_GATEWAY_SOAK_PROFILE": "long" if run_gateway_soak else "",
        "ERPSON_CLOUD_GATEWAY_MQTT_E2E_ENABLED": "1" if run_gateway_mqtt else "0",
        # Preserve the validated owner authorization exactly; protected Gateway profiles above
        # require the value to be literal "true" before an env file can be materialized.
        "ERPSON_CLOUD_OPCUA_E2E_ENABLED": os.environ.get("ERPSON_CLOUD_OPCUA_E2E_ENABLED", ""),
        "PYTHONUNBUFFERED": "1",
        # Runtime role limit stays 4 with one slot reserved. The short burst and the
        # existing OPC UA E2E retain their prior API=2 profiles. The Gateway backlog sends
        # only through HTTP and reuses the shared API engine, so it uses the approved API=3
        # full-benchmark budget with no additional runtime-role client.
        "ERPSON_DB_POOL_SIZE": "2" if (run_opcua_e2e or run_burst_diagnostic) else "3",
        "ERPSON_DB_MAX_OVERFLOW": "0",
        "ERPSON_DB_APPLICATION_NAME": api_application_name,
        "ERPSON_DB_API_APPLICATION_NAME": api_application_name,
        "ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME": opcua_application_name,
        "ERPSON_DB_POOL_TIMEOUT_SECONDS": "30",
        "ERPSON_DB_CONNECT_TIMEOUT_SECONDS": "10",
        "ERPSON_DB_API_PROCESS_COUNT": "1",
        "ERPSON_DB_RESERVED_CONNECTIONS": "1",
        "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "1" if run_opcua_e2e else "0",
        "ERPSON_DB_OPCUA_POOL_SIZE": "1",
        "ERPSON_DB_OPCUA_MAX_OVERFLOW": "0",
        "ERPSON_CLOUD_STARTUP_PREFLIGHT": "1",
    }
    if connection_budget_report:
        lines["ERPSON_CLOUD_CONNECTION_BUDGET_REPORT"] = connection_budget_report
    if runtime_connections_file:
        lines["ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"] = runtime_connections_file
    if cleanup:
        lines["ERPSON_FIXTURE_DATABASE_URL"] = cleanup
        lines["ERPSON_FIXTURE_DB_ROLE"] = "erp_cloud_ci_cleanup"
    if gateway_token:
        lines["GATEWAY_TOKEN"] = gateway_token
    if any("\n" in value or "\r" in value for value in lines.values()):
        stop("configuration contains an unsupported newline")
    with env_file.open("w", encoding="utf-8") as handle:
        for key, value in lines.items():
            handle.write(f"export {key}={shlex.quote(value)}\n")
    env_file.chmod(0o600)
    # Only status is emitted. No URL, user, cert contents or credential is printed.
    print("Cloud CI inputs validated; restricted temporary environment and verify-full CA prepared.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
