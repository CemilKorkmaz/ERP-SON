from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/cloud-integration.yml"


def _job(workflow: str, name: str, next_name: str) -> str:
    match = re.search(
        rf"(?ms)^  {re.escape(name)}:\n(?P<body>.*?)(?=^  {re.escape(next_name)}:)",
        workflow,
    )
    assert match, f"job {name!r} not found"
    return match["body"]


def test_phase252_input_is_opt_in_and_cloud_dispatch_is_main_only_and_environment_gated():
    workflow = WORKFLOW.read_text(encoding="utf-8")
    input_section = workflow[workflow.index("run_gateway_cloud_mqtt_e2e:"):]
    assert re.search(r"(?m)^\s+type: boolean\s*$", input_section)
    assert re.search(r"(?m)^\s+default: false\s*$", input_section)

    cloud = _job(workflow, "cloud-integration", "gateway-soak-blocked-report")
    condition = re.search(r"(?m)^    if: \$\{\{ (.*) \}\}$", cloud)
    assert condition
    assert "inputs.run_gateway_cloud_mqtt_e2e" in condition[1]
    assert "!inputs.run_gateway_cloud_mqtt_e2e || github.ref == 'refs/heads/main'" in condition[1]
    assert "environment: supabase-integration-test" in cloud
    assert "needs: local-regression" in cloud
    assert "needs.local-regression.result == 'success'" in condition[1]
    assert "vars.ERPSON_CLOUD_TEST_ENABLED == 'true'" in condition[1]
    assert "concurrency:" in workflow
    assert "group: supabase-integration-phase231-ci-fixture" in workflow
    assert "cancel-in-progress: false" in workflow


def test_phase252_is_mutually_exclusive_with_all_other_fixture_writers_and_uses_existing_budget():
    workflow = WORKFLOW.read_text(encoding="utf-8")
    cloud = _job(workflow, "cloud-integration", "gateway-soak-blocked-report")
    overlap = re.search(
        r"(?ms)^      - name: Reject concurrent fixture-writing profiles\n(?P<step>.*?)(?=^      - name:|\Z)",
        cloud,
    )
    assert overlap
    condition = re.search(r"(?m)^        if: \$\{\{ (.*) \}\}$", overlap["step"])
    assert condition and "inputs.run_gateway_cloud_mqtt_e2e" in condition[1]
    for profile in (
        "run_600s_http_benchmark", "run_http_burst_diagnostic",
        "run_opcua_gateway_supabase_e2e", "run_gateway_cloud_backlog_e2e",
        "run_gateway_cloud_offline_recovery_e2e", "run_gateway_cloud_soak_e2e",
    ):
        assert profile in condition[1]

    prepared = re.search(
        r"(?ms)^      - name: Validate secrets and write temporary TLS CA\n(?P<step>.*?)(?=^      - name:|\Z)",
        cloud,
    )
    assert prepared
    step = prepared["step"]
    assert "ERPSON_CLOUD_CLEANUP_DATABASE_URL" in step
    assert "ERPSON_CLOUD_TEST_GATEWAY_TOKEN" in step
    assert "inputs.run_gateway_cloud_mqtt_e2e" in step
    assert "--require-gateway-mqtt" in step

    assert "ERPSON_DB_POOL_SIZE=3" in workflow
    assert "ERPSON_DB_MAX_OVERFLOW=0" in workflow
    assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in workflow
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=0" in workflow
    assert "ERPSON_DB_PROCESS_LABEL=cloud_api" in workflow
    assert "MQTT_INGESTION_ENABLED=true" in workflow
    assert "MQTT_ACK_SECRETS" in workflow
    assert "AUTHORIZED_GATEWAYS" in workflow
    assert "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED=true" in workflow


def test_phase252_workflow_uses_ephemeral_tls_broker_and_uploads_failure_safe_reports():
    workflow = WORKFLOW.read_text(encoding="utf-8")
    cloud = _job(workflow, "cloud-integration", "gateway-soak-blocked-report")
    assert "scripts/start_phase252_tls_mosquitto.sh" in cloud
    assert "docker start" in cloud or "docker stop" in cloud
    assert "run_gateway_cloud_mqtt_e2e" in cloud
    assert "scripts/cloud_gateway_mqtt_e2e.py" in cloud
    assert "cloud-gateway-mqtt" in cloud
    assert "gateway-mqtt-e2e-report-${{ github.run_id }}" in cloud
    assert "cloud-gateway-mqtt-e2e-report.json" in cloud
    assert "cloud-gateway-mqtt-e2e-report.md" in cloud
    assert "cloud-mqtt-env.sh" in cloud
    assert "MQTT_ACK_SECRET" in cloud
    assert "cloud_integration_report.py" in cloud
    assert "--gateway-mqtt-requested" in cloud
    assert "--gateway-mqtt" in cloud
    assert "if: always()" in cloud


def test_phase252_real_broker_tests_are_opted_in_only_by_the_disposable_workflow():
    integration_path = ROOT / "tests/integration/test_gateway_cloud_backlog.py"
    integration_source = integration_path.read_text(encoding="utf-8")
    integration_tree = ast.parse(integration_source)
    gated_tests = {
        node.name: ast.get_source_segment(integration_source, node)
        for node in ast.walk(integration_tree)
        if isinstance(node, ast.FunctionDef)
        and node.name in {
            "test_phase252_mqtt_postgres_transport_contract",
            "test_phase252_disposable_postgres_mqtt_acceptance",
        }
    }
    assert set(gated_tests) == {
        "test_phase252_mqtt_postgres_transport_contract",
        "test_phase252_disposable_postgres_mqtt_acceptance",
    }
    assert all("ERPSON_DISPOSABLE_PG_E2E" in body for body in gated_tests.values())
    disposable_acceptance = gated_tests["test_phase252_disposable_postgres_mqtt_acceptance"]
    assert "scripts/cloud_gateway_mqtt_e2e.py" in disposable_acceptance
    assert "subprocess.run" in disposable_acceptance

    broad_ci = (ROOT / ".github/workflows/blank.yml").read_text(encoding="utf-8")
    assert "ERPSON_DISPOSABLE_PG_E2E" not in broad_ci


def test_focused_workflow_keeps_cloud_mqtt_opt_in_and_adds_secret_free_disposable_profile():
    phase251 = (ROOT / ".github/workflows/phase251-focused.yml").read_text(encoding="utf-8")
    assert "run_gateway_cloud_mqtt_e2e" not in phase251
    focused = ROOT / ".github/workflows/phase252-focused.yml"
    assert focused.is_file()
    workflow = focused.read_text(encoding="utf-8")
    push_trigger = workflow.split("  workflow_dispatch:", 1)[0]
    assert "- 'arena/85998ca4-erp-son'" in push_trigger
    assert "tests/test_phase252_runner_contract.py" in workflow
    assert "tests/test_mqtt_worker.py" in workflow
    assert "PHASE252_INITIAL_DRAIN_DELAY_TEST: '1'" in workflow
    assert "ERPSON_PHASE252_SUSTAINED_DELAY_TEST: '1'" in workflow
    assert "ERPSON_PHASE252_REMOTE_TXN_LATENCY_TEST: '1'" in workflow
    assert "phase252-remote-transaction-latency.json" in workflow
    assert "remote_latency_workload_did_not_produce_evidence" in workflow
    assert "Remote transaction latency evidence missing" in workflow
    assert '"initial_readiness_recovery_capture"' in workflow
    assert "exit 1" in workflow
    assert '"remote_latency_passed"' in workflow
    assert "test_phase252_sustained_mqtt_persistence_delay_exposes_backlog_and_preserves_commit_ack_order" in workflow
    delay_step = re.search(
        r"(?ms)^      - name: Verify sustained MQTT persistence delay over TLS and disposable PostgreSQL\n(?P<step>.*?)(?=^      - name:|\Z)",
        workflow,
    )
    assert delay_step and "if: always()" in delay_step["step"]
    assert "Publish sanitized Phase 2.5.2 execution evidence" in workflow
    assert "::notice title={title}::" in workflow
    assert 'emit_notice("Phase 2.5.2 sanitized outcome"' in workflow
    assert 'emit_notice("Phase 2.5.2 sanitized delivery metrics"' in workflow
    assert 'emit_notice("Phase 2.5.2 sanitized persistence delay"' in workflow
    assert 'emit_notice("Phase 2.5.2 sanitized remote transaction latency"' in workflow
    assert '"api_health_sampling"' in workflow
    assert '"forged_ack_probe": report.get("forged_ack_probe_diagnostic")' in workflow
    assert '"precommit_probe": report.get("precommit_probe_diagnostic")' in workflow
    assert "source_ack_measurements" in workflow
    assert "sender_health_evidence" in workflow
    assert "phase252-sustained-delay.json" in workflow
    assert "tests/test_cloud_ci_setup.py" in workflow
    assert "postgres:17-alpine" in workflow
    assert "scripts/start_phase252_tls_mosquitto.sh" in workflow
    broker_setup = (ROOT / "scripts/start_phase252_tls_mosquitto.sh").read_text(encoding="utf-8")
    assert 'chmod 711 "$WORK"' in broker_setup
    assert "test_phase252_disposable_postgres_mqtt_acceptance" in workflow
    assert "pytest -q -s --tb=short \\\n" in workflow
    assert "ERPSON_CI_ROLE_SETUP_E2E: '1'" in workflow
    assert "Ensure a bounded sanitized Phase 2.5.2 report exists" in workflow
    assert "Upload sanitized Phase 2.5.2 disposable PostgreSQL diagnostics" in workflow
    assert "actions/upload-artifact@v7" in workflow
    assert "phase252-disposable-database-diagnostics.jsonl" in workflow
    assert "ERPSON_DISPOSABLE_PG_E2E=1" in workflow or "ERPSON_DISPOSABLE_PG_E2E: '1'" in workflow
    assert "run_gateway_cloud_mqtt_e2e" not in workflow
    assert "ERPSON_CLOUD_RUNTIME_DATABASE_URL" not in workflow
    assert "ERPSON_CLOUD_CLEANUP_DATABASE_URL" not in workflow
    assert "tests/test_phase252_api_routes.py" in workflow
    for step_name in (
            "Verify same-machine persistence overlaps the disposable insert delay safely",
            "Verify concurrent multi-machine batches preserve ordered PostgreSQL snapshots",
            "Run the protected MQTT CLI contract with real Gateway, OPC UA, TLS MQTT, SQLite, FastAPI, and disposable PostgreSQL"):
        step = re.search(r"(?ms)^      - name: " + re.escape(step_name)
            + r"\n(?P<step>.*?)(?=^      - name:|\Z)", workflow)
        assert step and "if: always()" in step["step"], step_name
    assert "advisory_lock_wait_timing_ms" in workflow
    assert "snapshot_lock_wait_timing_ms" in workflow
    assert "synthetic_ack_trace_reset" in workflow
    assert "consumer_stage_id_counts" in workflow
    assert "::notice title=Phase 2.5.2 multi-machine PostgreSQL::" in (
        ROOT / "tests/integration/test_gateway_cloud_backlog.py").read_text(encoding="utf-8")
    integration_source = (ROOT / "tests/integration/test_gateway_cloud_backlog.py").read_text(encoding="utf-8")
    assert 'message_id=str(uuid4())' in integration_source
    assert "phase_delay_ranges_ms" in integration_source
    assert "PHASE252_INITIAL_DRAIN_DELAY_TEST" in integration_source
    runner_source = (ROOT / "scripts/phase252_gateway_mqtt_acceptance.py").read_text(encoding="utf-8")
    assert "/health/mqtt-ingestion/synthetic-ack-trace/reset" in runner_source
    assert "reset_synthetic_ack_stage_trace" in runner_source
    assert "tests/test_disposable_pg_preflight.py" in workflow
    assert "scripts/cloud_integration_report.py" in workflow
    assert "tests/integration/api_fixture_lifecycle.py" in workflow


def test_sustained_delay_reports_failures_to_the_workflow_temp_and_uses_real_queue_health():
    integration_path = ROOT / "tests/integration/test_gateway_cloud_backlog.py"
    source = integration_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    node = next(item for item in ast.walk(tree)
        if isinstance(item, ast.FunctionDef)
        and item.name == "test_phase252_sustained_mqtt_persistence_delay_exposes_backlog_and_preserves_commit_ack_order")
    body = ast.get_source_segment(source, node)
    assert body is not None
    assert "runner_temp_for_evidence = Path(os.getenv" in body
    assert "runner_temp = runner_temp_for_evidence" in body
    assert '"queue_size": consumer._queue.qsize()' in body
    assert '"connected": consumer.connected.is_set()' in body
    assert '"network_loop_alive": bool(consumer.network.thread and consumer.network.thread.is_alive())' in body
    assert "evidence[\"failure_code\"]" in body
    assert "evidence[\"cleanup_succeeded\"]" in body
    assert "::notice title=Phase 2.5.2 sustained-delay evidence::" in body
    assert "phase252-sustained-delay.json" in body
