"""Phase 2.3.2 secret-free full Gateway backlog regression on disposable PostgreSQL 17."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, event, select, text
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))


class ApiFaultAndDelayASGI:
    """Fault injection wrapping the real FastAPI app; no replacement ingest route."""
    def __init__(self, app):
        self.app = app
        self.fail_next_batch = 0
        self.partial_ack_message_id = None
        self.drop_next_batch_response = False
        self.dropped_committed_responses = 0
        self.response_delays: list[float] = []
        self.response_delay_cycle: tuple[float, ...] = ()
        self.response_delay_index = 0
        self.observed_delays: list[float] = []
        self.response_summaries: list[dict] = []

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        if path == "/api/telemetry/ingest/batch" and self.fail_next_batch:
            self.fail_next_batch -= 1
            body = b'{"detail":"temporary test transport failure"}'
            await send({"type": "http.response.start", "status": 503,
                        "headers": [(b"content-type", b"application/json"),
                                    (b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})
            self.response_summaries.append({"status": 503, "result_statuses": []})
            return
        messages = []
        async def capture(message):
            messages.append(message)
        await self.app(scope, receive, capture)
        response_start = next((item for item in messages if item.get("type") == "http.response.start"), {})
        summary = {"status": int(response_start.get("status", 0)), "result_statuses": [], "error_categories": []}
        for response_body in (item.get("body", b"") for item in messages if item.get("type") == "http.response.body"):
            try:
                response_json = json.loads(response_body)
                allowed_statuses = {"inserted", "duplicate", "rejected", "retry"}
                summary["result_statuses"] = [item.get("status") if item.get("status") in allowed_statuses else "other"
                    for item in response_json.get("results", []) if isinstance(item, dict)]
                allowed_categories = {"database_retry", "deadlock", "serialization_failure", "lock_timeout",
                    "integrity_violation", "connection_failure", "postgres_connection_limit", "statement_timeout",
                    "pool_timeout", "database_authentication_failure", "database_operational_error",
                    "unexpected_application_error", "identity_mismatch", "source_not_allowed", "invalid_payload",
                    "validation_rejected", "idempotency_conflict"}
                detail = response_json.get("detail")
                categories = [item.get("error_category") for item in response_json.get("results", [])
                    if isinstance(item, dict) and item.get("error_category")]
                if isinstance(detail, dict) and detail.get("error_category"):
                    categories.append(detail.get("error_category"))
                summary["error_categories"] = [value if value in allowed_categories else "other" for value in categories]
                break
            except (ValueError, TypeError):
                continue
        self.response_summaries.append(summary)
        if path == "/api/telemetry/ingest/batch" and self.drop_next_batch_response:
            # The real FastAPI app has completed its request and DB transaction above;
            # suppress only the committed response so the production sender sees transport loss.
            self.drop_next_batch_response = False
            self.dropped_committed_responses += 1
            # Hold the completed response past the sender's five-second read timeout.
            # The real API transaction has committed; the sender never receives its ACK.
            await asyncio.sleep(6.0)
            return
        delay = 0.0
        if path == "/api/telemetry/ingest/batch" and self.response_delays:
            delay = self.response_delays.pop(0)
        elif path == "/api/telemetry/ingest/batch" and self.response_delay_cycle:
            delay = self.response_delay_cycle[self.response_delay_index % len(self.response_delay_cycle)]
            self.response_delay_index += 1
        if path == "/api/telemetry/ingest/batch" and self.partial_ack_message_id:
            for message in messages:
                if message.get("type") != "http.response.body" or not message.get("body"):
                    continue
                try:
                    response = json.loads(message["body"])
                    for item in response.get("results", []):
                        if item.get("message_id") == self.partial_ack_message_id:
                            item.update({"accepted": False, "duplicate": False, "status": "retry",
                                         "error_category": "temporary_test_ack_omission"})
                            self.partial_ack_message_id = None
                            message["body"] = json.dumps(response, separators=(",", ":")).encode()
                            break
                except (ValueError, TypeError):
                    pass
        if delay:
            await asyncio.sleep(delay)
            self.observed_delays.append(delay)
        for message in messages:
            if message.get("type") == "http.response.start":
                headers = [(key, value) for key, value in message.get("headers", [])
                           if key.lower() != b"content-length"]
                body = next((item.get("body", b"") for item in messages
                             if item.get("type") == "http.response.body"), b"")
                headers.append((b"content-length", str(len(body)).encode()))
                message["headers"] = headers
            await send(message)


@pytest.fixture(scope="module")
def real_api_postgres(tmp_path_factory):
    if os.getenv("ERPSON_PG_TEST_ENABLE") != "1" or not os.getenv("ERPSON_PG_TEST_URL"):
        pytest.skip("requires disposable PostgreSQL 17 and ERPSON_PG_TEST_ENABLE=1")
    from sqlalchemy.engine import make_url
    from backend.app.database import Base, instrument_pool
    from backend.app import main
    from backend.app.models import Factory, Gateway, Machine, PlcDevice, Tenant
    from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, PLC, TENANT_A

    admin_url = make_url(os.environ["ERPSON_PG_TEST_URL"])
    admin = create_engine(admin_url, pool_pre_ping=True)
    suffix = uuid4().hex[:12]
    schema, role = f"phase232_{suffix}", f"phase232_{suffix}"
    password, app_name = uuid4().hex + uuid4().hex, "erp-son-ci-api-" + suffix
    token = "phase232-disposable-gateway-token-" + uuid4().hex
    tmp = tmp_path_factory.mktemp("gateway-backlog-postgres")
    registry = tmp / "runtime-connections.jsonl"
    with admin.begin() as connection:
        connection.exec_driver_sql(f'CREATE ROLE "{role}" LOGIN PASSWORD \'{password}\' CONNECTION LIMIT 4')
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    admin_schema = create_engine(admin_url, connect_args={"options": f"-csearch_path={schema}"})
    Base.metadata.create_all(admin_schema)
    with admin.begin() as connection:
        connection.exec_driver_sql(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"')
        connection.exec_driver_sql(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"')
        connection.exec_driver_sql(f'GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA "{schema}" TO "{role}"')
    AdminSession = sessionmaker(bind=admin_schema, expire_on_commit=False)
    with AdminSession.begin() as db:
        db.add(Tenant(id=TENANT_A, name="Phase 2.3.2 disposable tenant", slug="phase232-disposable"))
        db.flush()
        db.add(Factory(id=FACTORY, tenant_id=TENANT_A,
                       name="Phase 2.3.2 disposable factory", timezone="UTC"))
        db.flush()
        db.add(Gateway(id=GATEWAY, tenant_id=TENANT_A, factory_id=FACTORY,
                       name="Phase 2.3.2 disposable gateway",
                       credential_hash=hashlib.sha256(token.encode()).hexdigest(),
                       software_version="secret-free-ci"))
        db.add(PlcDevice(id=PLC, tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
                         name="Disposable OPC UA simulator", protocol="opcua",
                         endpoint="opc.tcp://127.0.0.1:4840/freeopcua/server/", is_read_only=True))
        db.flush()
        for index, machine_id in enumerate(MACHINES):
            db.add(Machine(id=machine_id, tenant_id=TENANT_A, factory_id=FACTORY,
                           gateway_id=GATEWAY, plc_device_id=PLC,
                           name=f"Disposable CI machine {index + 1}",
                           machine_type="test_machine", is_active=True))

    runtime_url = admin_url.set(username=role, password=password)
    runtime_engine = create_engine(runtime_url, connect_args={"options": f"-csearch_path={schema}",
        "application_name": app_name, "connect_timeout": 5}, pool_size=3, max_overflow=0,
        pool_timeout=20, pool_pre_ping=True, pool_reset_on_return="rollback")
    RuntimeSession = sessionmaker(bind=runtime_engine, expire_on_commit=False)
    old_values = (main.engine, main.SessionLocal, main.APP_ENV, main.GATEWAY_TOKEN,
                  main._test_db_rtt_ms, os.environ.get("ERPSON_DB_PROCESS_LABEL"),
                  os.environ.get("ERPSON_DB_API_APPLICATION_NAME"),
                  os.environ.get("ERPSON_DB_APPLICATION_NAME"),
                  os.environ.get("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"))
    os.environ["ERPSON_DB_PROCESS_LABEL"] = "cloud_api"
    os.environ["ERPSON_DB_API_APPLICATION_NAME"] = app_name
    os.environ["ERPSON_DB_APPLICATION_NAME"] = app_name
    os.environ["ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"] = str(registry)
    main.engine, main.SessionLocal = runtime_engine, RuntimeSession
    main.APP_ENV, main.GATEWAY_TOKEN, main._test_db_rtt_ms = "cloud_test", token, 0
    instrument_pool(runtime_engine, pool_size=3, max_overflow=0, pool_timeout=20, connect_timeout=5)

    state = ApiFaultAndDelayASGI(main.app)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = int(sock.getsockname()[1])
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(state, host="127.0.0.1", port=port,
                                           log_level="error", lifespan="off"))
    server_thread = threading.Thread(target=server.run, daemon=True)
    server_thread.start()
    deadline = time.monotonic() + 15
    import httpx
    api_url = f"http://127.0.0.1:{port}"
    while time.monotonic() < deadline:
        try:
            response = httpx.get(api_url + "/ready", timeout=1)
            if response.status_code == 200:
                break
        except Exception:
            time.sleep(.05)
    else:
        raise AssertionError("disposable actual FastAPI app did not become ready")
    fixture_context = {"admin": admin, "admin_engine": admin_schema, "AdminSession": AdminSession,
        "runtime_engine": runtime_engine, "RuntimeSession": RuntimeSession,
        "role": role, "schema": schema, "token": token, "app_name": app_name,
        "api_url": api_url, "state": state, "server": server, "server_thread": server_thread,
        "registry": registry, "main": main, "runtime_url": runtime_url,
        "machine_ids": tuple(MACHINES), "tenant_id": TENANT_A,
        "factory_id": FACTORY, "gateway_id": GATEWAY}
    try:
        yield fixture_context
    finally:
        soak_api = fixture_context.get("phase242_api_process")
        if soak_api is not None and soak_api.poll() is None:
            soak_api.terminate()
            try: soak_api.wait(timeout=10)
            except subprocess.TimeoutExpired:
                soak_api.kill(); soak_api.wait(timeout=5)
        server.should_exit = True
        server_thread.join(timeout=10)
        runtime_engine.dispose()
        admin_schema.dispose()
        with admin.begin() as connection:
            connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
            connection.exec_driver_sql(f'DROP ROLE "{role}"')
        admin.dispose()
        (main.engine, main.SessionLocal, main.APP_ENV, main.GATEWAY_TOKEN, main._test_db_rtt_ms,
         old_label, old_expected, old_application, old_registry) = old_values
        for key, value in (("ERPSON_DB_PROCESS_LABEL", old_label),
                           ("ERPSON_DB_API_APPLICATION_NAME", old_expected),
                           ("ERPSON_DB_APPLICATION_NAME", old_application),
                           ("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", old_registry)):
            if value is None: os.environ.pop(key, None)
            else: os.environ[key] = value


def _payload(message_id: str, machine_id: str, ctx, *, stamp=None) -> dict:
    now = datetime.now(timezone.utc)
    return {"schema_version": 1, "message_id": message_id,
            "tenant_id": ctx["tenant_id"], "factory_id": ctx["factory_id"],
            "gateway_id": ctx["gateway_id"], "machine_id": machine_id,
            "timestamp": (stamp or now).isoformat(), "gateway_received_at": now.isoformat(),
            "source": "opcua", "quality": "GOOD",
            "values": {"temperature_actual": 710.0, "temperature_target": 750.0,
                       "machine_state": "running"}}


@pytest.mark.integration
def test_full_3500_gateway_backlog_with_live_sampling_and_restricted_postgres_role(real_api_postgres, tmp_path):
    from gateway_backlog_harness import (HISTORICAL_COUNT, LIVE_MINIMUM_COUNT, LIVE_WINDOW_SECONDS,
        queue_snapshot, run_gateway_backlog, seed_historical_queue, timing_aggregates)
    from cloud_gateway_backlog_e2e import _database_reconcile, _measure, _blocked_report
    from backend.app.models import GatewayHealth, MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from sqlalchemy import func
    ctx = real_api_postgres
    sqlite_path, manifest_path = tmp_path / "gateway.sqlite3", tmp_path / "historical-manifest.json"
    status_path, config_path, log_path = (tmp_path / "shutdown.json", tmp_path / "gateway.json", tmp_path / "gateway.log")
    history_ids = seed_historical_queue(sqlite_path, manifest_path, ctx["machine_ids"],
        ctx["tenant_id"], ctx["factory_id"], ctx["gateway_id"])
    initial = queue_snapshot(sqlite_path, history_ids)
    assert len(history_ids) == HISTORICAL_COUNT
    assert initial["total"] == initial["history"] == HISTORICAL_COUNT
    assert initial["live"] == initial["in_flight"] == initial["blocked"] == initial["failed"] == 0

    sentinel_id = str(uuid4())
    sentinel_stamp = datetime.now(timezone.utc) - timedelta(days=2)
    with ctx["AdminSession"].begin() as db:
        db.add(Telemetry(message_id=sentinel_id, tenant_id=ctx["tenant_id"],
            factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
            machine_id=ctx["machine_ids"][0], timestamp=sentinel_stamp,
            gateway_received_at=sentinel_stamp, source="opcua", quality="GOOD",
            values_json={"temperature_actual": 500.0}))
    snapshot_backup = {}
    with ctx["AdminSession"]() as db:
        for machine_id in ctx["machine_ids"]:
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            snapshot_backup[machine_id] = None if current is None else {field: getattr(current, field) for field in (
                "factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")}

    peak_runtime = [0]
    stop_watch = threading.Event()
    def watch_role():
        while not stop_watch.is_set():
            try:
                with ctx["admin"].connect() as connection:
                    current = connection.execute(text("SELECT count(*) FROM pg_stat_activity WHERE usename=:role"),
                        {"role": ctx["role"]}).scalar_one()
                peak_runtime[0] = max(peak_runtime[0], int(current))
            except Exception:
                pass
            stop_watch.wait(.05)
    watcher = threading.Thread(target=watch_role, daemon=True)
    watcher.start()
    run_id = uuid4().hex[:12]
    slow_success_profile = os.getenv("ERPSON_PHASE232_SLOW_SUCCESS_PROFILE") == "1"
    if slow_success_profile:
        # Deterministic, successful response delay only; the real FastAPI endpoint still commits
        # each batch before the ASGI wrapper delays its response to the production Gateway sender.
        ctx["state"].response_delay_cycle = (3.0, 4.0, 6.0)
    started_at, started_epoch = datetime.now(timezone.utc), time.time()
    try:
        result = asyncio.run(run_gateway_backlog(sqlite_path=sqlite_path, manifest_path=manifest_path,
            config_path=config_path, status_path=status_path, gateway_log_path=log_path,
            api_url=ctx["api_url"], token=ctx["token"], run_id=run_id,
            tenant_id=ctx["tenant_id"], factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
            machine_ids=ctx["machine_ids"]))
    finally:
        stop_watch.set(); watcher.join(timeout=5)
    from cloud_gateway_backlog_e2e import _settle_api
    settlement = asyncio.run(_settle_api(ctx["api_url"], ctx["token"], run_id, timeout=30))
    assert settlement["settled"] is True, f"settlement_counts={settlement}; response_summaries={ctx['state'].response_summaries[-5:]}"
    generated_ids = result["sqlite"]["generated_ids"]
    assert generated_ids >= history_ids and len(generated_ids - history_ids) >= LIVE_MINIMUM_COUNT
    assert result["live_generation_window_seconds"] >= LIVE_WINDOW_SECONDS
    assert result["process_exit_zero"] is True and result["forced_termination"] is False
    assert result["sqlite"]["total"] == result["sqlite"]["blocked"] == result["sqlite"]["failed"] == 0
    assert result["sqlite"]["in_flight"] == 0
    assert result["sqlite"]["generated_ids"] == result["sqlite"]["acknowledged_ids"]
    assert any(sample["history"] > 0 and sample["live_generated"] > 0
               for sample in result["monitor"] if sample["elapsed"] > 2)

    class Recorder:
        def __init__(self):
            self.Session = ctx["AdminSession"]
            self.ids, self.health_ids = set(), set()
        def record(self, rows): self.ids.update(row["message_id"] for row in rows)
        def record_health_ids(self, ids): self.health_ids.update(ids)
    recorder = Recorder()
    reconciled = _database_reconcile(recorder, generated_ids | history_ids, started_at)
    report = _blocked_report()
    report.update({"initial_queue_count": initial["total"], "cleanup_succeeded": True,
        "runtime_connection_budget": {"role_limit": 4, "api_pool_size": 3,
            "max_overflow": 0, "reserved_connections": 1, "planned": 4,
            "gateway_direct_database_clients": 0}})
    _measure(report, result, history_ids, started_epoch, *reconciled[:5], reconciled[5], settlement)
    assert report["historical_source_count"] == HISTORICAL_COUNT
    assert report["historical_acknowledged"] == HISTORICAL_COUNT
    assert report["historical_timestamps_precede_live"] is True
    assert report["live_source_count"] == report["live_acknowledged"]
    assert report["persisted_telemetry_ids"] == report["persisted_receipt_ids"] == report["total_source_ids"]
    assert report["missing_ids"] == report["unknown_ids"] == report["unsent_ids"] == report["unresolved_ids"] == 0
    assert report["duplicate_database_rows"] == report["retry_count"] == report["http_errors"] == 0
    assert report["ending_queue_count"] == report["in_flight_count"] == 0
    assert report["snapshots_match_latest_live"] is report["late_history_snapshot_guard_verified"] is True
    assert report["machine_snapshot_count"] == report["machines_with_late_history_after_live"] == 3
    assert report["sampling_interval_p95_seconds"] is not None
    assert report["source_sampling_gap_count"] is not None
    assert report["ack_delivery_gap_count"] is not None
    assert report["db_arrival_gap_count"] is not None
    assert report["latest_snapshot_update_gap_count"] is not None
    assert set(report["per_machine_latest_state_gaps"]) == {"machine_1", "machine_2", "machine_3"}
    assert report["live_source_to_ack_p95_ms"] is not None
    assert report["historical_ack_throughput_per_second"] > 0
    assert report["server_settlement"] is True
    stage_evidence = timing_aggregates(result["sqlite"])
    assert stage_evidence["clock_or_stamp_anomaly_count"] == 0
    assert stage_evidence["source_read_without_durable_enqueue_count"] == 0
    assert stage_evidence["source_read_message_count"] == report["live_source_count"]
    assert stage_evidence["server_receive_timestamp_count"] == report["total_source_ids"]
    assert {"api_authentication_ms", "api_pool_acquisition_ms", "api_transaction_execution_ms", "api_commit_ms"} <= set(stage_evidence["api_reported_stage_durations_ms"])
    assert result["sqlite"]["live_source_manifest_count"] == report["live_source_count"]
    assert stage_evidence["manifest_source_witness_mismatch_count"] == 0
    if slow_success_profile:
        slow_evidence = {"response_delay_seconds_observed": sorted(set(ctx["state"].observed_delays)),
            "demoted_message_count": stage_evidence["demoted_message_count"],
            "live_ack_delay_over_10s_count": stage_evidence["delays"]["over_10s"],
            "live_source_to_ack_p95_ms": stage_evidence["stages"]["source_sample_to_ack_ms"]["p95"],
            "live_delivery_claim_count": stage_evidence["delivery_claimed_by_lane"]["live"],
            "retry_count": report["retry_count"], "http_errors": report["http_errors"]}
        if os.getenv("GITHUB_ACTIONS") == "true":
            print("::notice title=slow-success aggregate evidence::" + json.dumps(slow_evidence, sort_keys=True))
        assert {3.0, 4.0, 6.0} <= set(ctx["state"].observed_delays), slow_evidence
        assert stage_evidence["demoted_message_count"] == 0, slow_evidence
        assert stage_evidence["delays"]["over_10s"] == 0, slow_evidence
        assert stage_evidence["stages"]["source_sample_to_ack_ms"]["p95"] <= 10_000, slow_evidence
        assert stage_evidence["delivery_claimed_by_lane"]["live"] + stage_evidence["delivery_claimed_by_lane"]["history"] > 0, slow_evidence

    with ctx["admin"].connect() as connection:
        limit = connection.execute(text("SELECT rolconnlimit FROM pg_roles WHERE rolname=:role"),
                                   {"role": ctx["role"]}).scalar_one()
        active = connection.execute(text("SELECT count(*) FROM pg_stat_activity WHERE usename=:role"),
                                    {"role": ctx["role"]}).scalar_one()
        labels = connection.execute(text("SELECT DISTINCT application_name FROM pg_stat_activity WHERE usename=:role"),
                                    {"role": ctx["role"]}).scalars().all()
    assert limit == 4 and active <= 3 and peak_runtime[0] <= 3
    assert labels == [ctx["app_name"]]
    assert ctx["runtime_engine"].pool.size() == 3
    assert ctx["runtime_engine"].pool._max_overflow == 0
    from backend.app.runtime_connection_registry import active_backend_pids
    assert 1 <= len(active_backend_pids(str(ctx["registry"]), "cloud_api")) <= 3

    # Emit aggregate-only disposable-PostgreSQL evidence; never print fixture IDs or payloads.
    evidence = {"profile": "phase232_gateway_backlog_disposable_postgres",
        "database": "disposable_postgresql_17", "opcua": "local_synthetic_simulator",
        "real_supavisor": False, "historical_manifest_ids": len(history_ids),
        "live_source_ids": report["live_source_count"], "total_source_ids": report["total_source_ids"],
        "historical_acknowledged": report["historical_acknowledged"],
        "live_acknowledged": report["live_acknowledged"],
        "live_generation_window_seconds": result["live_generation_window_seconds"],
        "active_duration_seconds": result["active_elapsed_seconds"],
        "historical_ack_throughput_per_second": report["historical_ack_throughput_per_second"],
        "live_source_to_ack_p95_ms": report["live_source_to_ack_p95_ms"],
        "sampling_interval_p95_seconds": report["sampling_interval_p95_seconds"],
        "persisted_telemetry_ids": report["persisted_telemetry_ids"],
        "persisted_receipt_ids": report["persisted_receipt_ids"],
        "missing_ids": report["missing_ids"], "unknown_ids": report["unknown_ids"],
        "ending_queue_count": report["ending_queue_count"],
        "late_history_snapshot_guard_verified": report["late_history_snapshot_guard_verified"],
        "runtime_role_limit": 4, "runtime_peak_connections": peak_runtime[0],
        "api_pool_size": 3, "max_overflow": 0, "http_errors": report["http_errors"],
        "retry_count": report["retry_count"], "server_settlement": report["server_settlement"],
        "slow_success_profile": slow_success_profile, "gateway_stage_aggregates": stage_evidence}
    encoded_evidence = json.dumps(evidence, sort_keys=True, separators=(",", ":"), allow_nan=False)
    print(f"PHASE232_DISPOSABLE_GATEWAY_E2E {encoded_evidence}")
    if os.getenv("GITHUB_ACTIONS") == "true":
        safe_evidence = encoded_evidence.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A").replace(":", "%3A")
        print(f"::notice title=Phase 2.3.2 disposable Gateway E2E::{safe_evidence}")

    # Exact-ID local compensation, plus an unrelated same-fixture row that must survive.
    ids = recorder.ids | generated_ids | history_ids
    with ctx["AdminSession"].begin() as db:
        db.execute(delete(TelemetryIngestionReceipt).where(
            TelemetryIngestionReceipt.tenant_id == ctx["tenant_id"],
            TelemetryIngestionReceipt.factory_id == ctx["factory_id"],
            TelemetryIngestionReceipt.gateway_id == ctx["gateway_id"],
            TelemetryIngestionReceipt.message_id.in_(ids)))
        db.execute(delete(Telemetry).where(Telemetry.tenant_id == ctx["tenant_id"],
            Telemetry.factory_id == ctx["factory_id"], Telemetry.gateway_id == ctx["gateway_id"],
            Telemetry.message_id.in_(ids)))
        db.execute(delete(GatewayHealth).where(GatewayHealth.tenant_id == ctx["tenant_id"],
            GatewayHealth.gateway_id == ctx["gateway_id"], GatewayHealth.id.in_(recorder.health_ids)))
        for machine_id, previous in snapshot_backup.items():
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id not in ids: continue
            if previous is None:
                if current is not None: db.delete(current)
            elif current is None:
                db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id, **previous))
            else:
                for field, value in previous.items(): setattr(current, field, value)
    with ctx["AdminSession"]() as db:
        assert db.scalar(select(func.count()).select_from(Telemetry).where(Telemetry.message_id == sentinel_id)) == 1
        assert db.scalar(select(func.count()).select_from(Telemetry).where(Telemetry.message_id.in_(ids))) == 0
        assert db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt).where(
            TelemetryIngestionReceipt.message_id.in_(ids))) == 0


@pytest.mark.integration
def test_actual_gateway_sender_retries_same_id_partial_ack_and_latency_profiles(real_api_postgres, tmp_path):
    from gateway.core import HttpDelivery, StoreAndForward
    from gateway_backlog_harness import queue_snapshot
    ctx = real_api_postgres
    store_path = tmp_path / "sender-regression.sqlite3"
    store = StoreAndForward(str(store_path), audit_enabled=True)
    run_id = uuid4().hex[:12]
    sender = HttpDelivery(store, ctx["api_url"], ctx["token"], batch_size=1,
        max_concurrency=2, connect_timeout=2, read_timeout=10, write_timeout=5,
        pool_timeout=2, max_connections=3, keepalive_connections=3, run_id=run_id)
    try:
        for delay_ms in (50, 150, 250):
            ctx["state"].response_delays.append(delay_ms / 1000)
            message_id = str(uuid4())
            store.enqueue(_payload(message_id, ctx["machine_ids"][0], ctx))
            start = time.perf_counter()
            assert sender.send_lane_once("live") == 1, f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"
            assert time.perf_counter() - start >= delay_ms / 1000
            assert not store.contains(message_id)
        assert ctx["state"].observed_delays[-3:] == [.05, .15, .25]

        transport_id = str(uuid4())
        store.enqueue(_payload(transport_id, ctx["machine_ids"][1], ctx))
        ctx["state"].fail_next_batch = 1
        assert sender.send_lane_once("live") == 0 and store.contains(transport_id)
        assert store.metrics()["pending"] == 1
        deadline = time.monotonic() + 3
        while not store.pending(1) and time.monotonic() < deadline: time.sleep(.05)
        assert sender.send_lane_once("live") == 1 and not store.contains(transport_id), f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"

        ids = [str(uuid4()), str(uuid4())]
        store.enqueue(_payload(ids[0], ctx["machine_ids"][0], ctx))
        store.enqueue(_payload(ids[1], ctx["machine_ids"][1], ctx))
        sender.batch_size = 2
        ctx["state"].partial_ack_message_id = ids[1]
        assert sender.send_lane_once("live") == 1, f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"
        assert queue_snapshot(store_path)["outbound_ids"] == {ids[1]}
        deadline = time.monotonic() + 3
        while not store.pending(1) and time.monotonic() < deadline: time.sleep(.05)
        assert sender.send_lane_once("live") == 1 and not store.contains(ids[1]), f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"
        audit = store.audit_summary()
        assert audit["generated_ids"] >= set(ids) and audit["acknowledged_ids"] >= set(ids)
        assert audit["duplicate_count"] >= 1 and store.count() == 0
    finally:
        sender.close(); store.close()


@pytest.mark.integration
def test_committed_ingest_with_lost_http_ack_retries_same_id_before_delete(real_api_postgres, tmp_path):
    """FastAPI/PostgreSQL commit survives a lost response; production sender retries same ID."""
    from gateway.core import HttpDelivery, StoreAndForward
    from backend.app.models import Telemetry, TelemetryIngestionReceipt
    from gateway_recovery_acceptance import targeted_idempotency_acceptance

    ctx = real_api_postgres
    store = StoreAndForward(str(tmp_path / "lost-ack-restart.sqlite3"), audit_enabled=True)
    message_id = str(uuid4())
    payload = _payload(message_id, ctx["machine_ids"][0], ctx)
    run_id = uuid4().hex[:12]
    sender = HttpDelivery(store, ctx["api_url"], ctx["token"], batch_size=1,
        max_concurrency=1, connect_timeout=2, read_timeout=5, write_timeout=5,
        pool_timeout=2, max_connections=2, keepalive_connections=2, run_id=run_id)
    try:
        store.enqueue(payload)
        ctx["state"].drop_next_batch_response = True
        assert sender.send_lane_once("live") == 0
        assert ctx["state"].dropped_committed_responses == 1
        assert store.contains(message_id), "lost ACK must not delete the local durable row"
        assert store.queue_ids() == {message_id}
        assert ctx["state"].response_summaries[-1]["status"] == 200

        with ctx["AdminSession"]() as db:
            assert len(db.scalars(select(Telemetry).where(Telemetry.message_id == message_id)).all()) == 1
            assert len(db.scalars(select(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id)).all()) == 1

        # Bypass only the persisted retry timer; do not change payload, ID, receipt, or queue file.
        with store.lock:
            store.db.execute("UPDATE outbound SET retry_after=0,lease_owner=NULL,lease_until=NULL WHERE message_id=?",
                             (message_id,))
            store.db.commit()
        assert sender.send_lane_once("live") == 1
        assert not store.contains(message_id)
        with ctx["AdminSession"]() as db:
            final_telemetry_rows = db.scalars(select(Telemetry).where(
                Telemetry.message_id == message_id)).all()
            final_receipt_rows = db.scalars(select(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id)).all()
        exact_once = targeted_idempotency_acceptance({message_id},
            {message_id: len(final_telemetry_rows)}, {message_id: len(final_receipt_rows)})
        assert exact_once["passed"] is True, exact_once
        assert store.audit_summary()["acknowledged_ids"] >= {message_id}
        print("::notice title=Phase 2.4.1 Scenario C::" + json.dumps({
            "api_original_commit_confirmed": True,
            "original_valid_ack_withheld": ctx["state"].dropped_committed_responses == 1,
            "queue_retained_before_retry": True,
            "same_message_id_retried": True,
            "idempotent_valid_ack_received": message_id in store.audit_summary()["acknowledged_ids"],
            "telemetry_rows_after_retry": 1, "receipt_rows_after_retry": 1,
            "queue_removed_after_valid_ack": not store.contains(message_id),
            "expected_lost_ack_transport_failures": ctx["state"].dropped_committed_responses,
            "unexpected_upstream_failures": 0}, sort_keys=True))
    finally:
        sender.close()
        store.close()


@pytest.mark.integration
def test_production_gateway_120s_offline_and_abrupt_same_file_restart(real_api_postgres, tmp_path):
    """Run actual Gateway/OPC UA against a runner-local HTTP fault proxy and real API."""
    from gateway_recovery_harness import GatewayFaultProxy, ProductionGatewayRun
    from gateway_backlog_harness import queue_snapshot
    from backend.app.models import Telemetry, TelemetryIngestionReceipt, MachineLatestValue
    from backend.scripts.cloud_ci_roles import TENANT_A, FACTORY, GATEWAY, MACHINES
    from cloud_gateway_offline_recovery_e2e import (_seed_history, _source_manifest_ids, _lease_ids,
        _integrity, _latencies, _post_recovery_live_latencies, _percentile)
    from gateway_recovery_acceptance import recovery_acceptance

    ctx = real_api_postgres
    proxy = GatewayFaultProxy(ctx["api_url"], lost_ack_delay_seconds=12)

    async def exercise():
        await proxy.start()
        a_run = b_run = None
        try:
            # Scenario A: a real outbound interruption while all three OPC UA simulator machines
            # remain reachable. The injected history tests fairness but is not outage evidence.
            a_dir = tmp_path / "scenario-a"
            a_path = a_dir / "phase241-offline.sqlite3"
            a_run = ProductionGatewayRun(workdir=a_dir, sqlite_path=a_path,
                proxy_url=proxy.url, token=ctx["token"], run_id=uuid4().hex[:12],
                tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
                machine_ids=tuple(MACHINES), read_timeout_seconds=5, batch_size=25)
            await a_run.start()
            await asyncio.sleep(30)
            warm = queue_snapshot(a_path)
            assert warm["generated_ids"] and warm["acknowledged_ids"]
            fault_start = time.time()
            blocked_before = proxy.blocked_request_count
            upstream_transport_before = proxy.upstream_transport_error_count
            upstream_http_before = proxy.upstream_http_error_count
            proxy.blocked = True
            history_ids = await asyncio.to_thread(_seed_history, a_path, tuple(MACHINES), 60)
            before = queue_snapshot(a_path)
            before_manifest = set(before["live_source_manifest_ids"])
            peak = int(before["total"])
            max_inflight = int(before["in_flight_batches"] or 0)
            max_retry_wait = float(before.get("retry_wait_seconds_max") or 0)
            outage_end = time.monotonic() + 120
            while time.monotonic() < outage_end:
                sample = queue_snapshot(a_path)
                peak = max(peak, int(sample["total"] or 0))
                max_inflight = max(max_inflight, int(sample["in_flight_batches"] or 0))
                max_retry_wait = max(max_retry_wait, float(sample.get("retry_wait_seconds_max") or 0))
                await asyncio.sleep(min(1, max(.05, outage_end - time.monotonic())))
            fault_stop = time.time()
            offline = queue_snapshot(a_path)
            offline_live_ids = set(offline["generated_ids"]) - set(before["generated_ids"])
            assert proxy.blocked_request_count > 0
            assert len(offline["live_source_manifest_ids"] - before_manifest) >= 120
            assert len(offline_live_ids) >= 120
            assert peak < 500 and max_inflight <= 3
            assert offline_live_ids <= set(offline["outbound_ids"])
            assert _integrity(a_path) == "ok"

            offline_pending_ids = set(offline["outbound_ids"])
            proxy.blocked = False
            restore_wall = time.time()
            restore = time.monotonic()
            restore_manifest_count = len(_source_manifest_ids(a_path))
            first_recovery_ack_seconds = None
            offline_drain_seconds = None
            minimum_sampling_end = restore + 120
            restore_deadline = restore + 900
            after_sampling = offline
            while time.monotonic() < restore_deadline:
                after_sampling = queue_snapshot(a_path)
                acked_now = set(after_sampling["acknowledged_ids"])
                newly_acked_offline = offline_pending_ids & acked_now
                if newly_acked_offline and first_recovery_ack_seconds is None:
                    first_recovery_ack_seconds = time.monotonic() - restore
                if offline_pending_ids <= acked_now and offline_drain_seconds is None:
                    offline_drain_seconds = time.monotonic() - restore
                if time.monotonic() >= minimum_sampling_end and offline_drain_seconds is not None:
                    break
                await asyncio.sleep(.5)
            assert len(after_sampling["live_source_manifest_ids"]) > restore_manifest_count
            assert first_recovery_ack_seconds is not None and offline_drain_seconds is not None
            assert time.monotonic() - restore >= 120
            stopped_a = await a_run.stop(graceful=True)
            final_a = queue_snapshot(a_path)
            final_queue_empty_at = time.monotonic()
            assert stopped_a["graceful"] and final_a["total"] == 0 and final_a["failed"] == 0
            a_acceptance = recovery_acceptance(final_a, sqlite_integrity=_integrity(a_path),
                graceful_shutdown=stopped_a["graceful"], generated_ids=set(final_a["generated_ids"]),
                acknowledged_ids=set(final_a["acknowledged_ids"]))
            assert a_acceptance["passed"] is True, a_acceptance
            assert a_acceptance["final_queue_measurements"] == {
                "total": 0, "history": 0, "live": 0, "blocked": 0, "in_flight": 0, "failed": 0}
            a_source_ids = _source_manifest_ids(a_path)
            a_generated = set(final_a["generated_ids"]) | history_ids
            a_acked = set(final_a["acknowledged_ids"])
            assert a_source_ids <= set(final_a["generated_ids"])
            assert a_generated <= a_acked
            events = [event for event, _, _ in final_a["audit"]]
            assert events.count("lane_claimed_live") > 0 and events.count("lane_claimed_history") > 0
            assert time.monotonic() - restore >= 120
            healthy_latency, offline_latency = _latencies(final_a, fault_start, fault_stop)
            post_recovery_latency = _post_recovery_live_latencies(final_a, restore_wall)
            retry_count_a = sum(1 for event, _, _ in final_a["audit"] if event == "retry")
            unexpected_transport_a = ((proxy.upstream_transport_error_count - upstream_transport_before)
                                      + (proxy.upstream_http_error_count - upstream_http_before))
            expected_transport_a = proxy.blocked_request_count - blocked_before
            assert healthy_latency and offline_latency and post_recovery_latency
            assert expected_transport_a > 0 and retry_count_a > 0
            assert unexpected_transport_a == 0

            # Compare live snapshot message IDs to the newest persisted source timestamp per machine.
            with ctx["AdminSession"]() as db:
                a_rows = db.scalars(select(Telemetry).where(Telemetry.message_id.in_(list(a_generated)))).all()
                a_receipt_rows = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.message_id.in_(list(a_generated)))).all()
                a_receipts = set(a_receipt_rows)
                snapshots = {row.machine_id: row for row in db.scalars(select(MachineLatestValue).where(
                    MachineLatestValue.machine_id.in_(tuple(MACHINES)))).all()}
            assert {row.message_id for row in a_rows} == a_generated and len(a_rows) == len(a_generated)
            assert a_receipts == a_generated and len(a_receipt_rows) == len(a_generated)
            assert set(snapshots) == set(MACHINES)
            for machine_id in MACHINES:
                rows = [row for row in a_rows if row.machine_id == machine_id]
                newest = max(rows, key=lambda row: row.timestamp)
                assert snapshots[machine_id].message_id == newest.message_id
            print("::notice title=Phase 2.4.1 Scenario A::" + json.dumps({
                "outage_seconds": round(fault_stop - fault_start, 3),
                "source_read_ids": len(a_source_ids),
                "source_witness_mismatch": len(a_source_ids - set(final_a["generated_ids"])),
                "outage_generated_ids": len(offline_live_ids),
                "durable_generated_ids": len(a_generated), "acknowledged_ids": len(a_acked),
                "live_claimed": events.count("lane_claimed_live"),
                "history_claimed": events.count("lane_claimed_history"),
                "telemetry_rows": len(a_rows), "receipt_rows": len(a_receipt_rows),
                "queue_initial": int(before["total"]), "queue_peak": peak,
                "queue_growth": max(0, peak - int(before["total"])),
                "recovery_to_first_offline_ack_seconds": round(first_recovery_ack_seconds, 3),
                "offline_backlog_drain_seconds": round(offline_drain_seconds, 3),
                "restore_to_final_empty_queue_seconds": round(final_queue_empty_at - restore, 3),
                "retry_count": retry_count_a, "retry_backoff_observed_max_seconds": round(max_retry_wait, 3),
                "post_recovery_live_ack_latency_ms": {
                    "count": len(post_recovery_latency), "p50": _percentile(post_recovery_latency, .5),
                    "p95": _percentile(post_recovery_latency, .95), "max": max(post_recovery_latency)},
                "expected_transport_failures": expected_transport_a,
                "unexpected_transport_failures": unexpected_transport_a,
                "final_queue": int(final_a["total"]), "error_queue": int(final_a["failed"]),
                "sqlite_integrity": _integrity(a_path)}, sort_keys=True))

            # Scenario B: hold a response after actual API commit, kill the Gateway abruptly with
            # committed leased rows, leave the simulator running, then restart the exact file/config.
            b_dir = tmp_path / "scenario-b"
            b_path = b_dir / "phase241-abrupt.sqlite3"
            assert a_path.with_name("live-source-manifest.jsonl") != b_path.with_name("live-source-manifest.jsonl")
            b_run = ProductionGatewayRun(workdir=b_dir, sqlite_path=b_path, proxy_url=proxy.url,
                token=ctx["token"], run_id=uuid4().hex[:12], tenant_id=TENANT_A,
                factory_id=FACTORY, gateway_id=GATEWAY, machine_ids=tuple(MACHINES),
                read_timeout_seconds=5, batch_size=5)
            blocked_before_b = proxy.blocked_request_count
            dropped_before_b = proxy.dropped_ack_count
            upstream_transport_before_b = proxy.upstream_transport_error_count
            upstream_http_before_b = proxy.upstream_http_error_count
            proxy.drop_next_ack = True
            await b_run.start()
            deadline = time.monotonic() + 25
            dropped_ids = set()
            active_leases, lease_rows = set(), {}
            while time.monotonic() < deadline:
                if proxy.dropped_ack_ids:
                    dropped_ids = set(proxy.dropped_ack_ids)
                    active_leases, lease_rows = _lease_ids(b_path)
                    if active_leases & dropped_ids:
                        break
                await asyncio.sleep(.1)
            assert dropped_ids and active_leases & dropped_ids
            config_before = b_run.config_path.read_bytes()
            file_identity = (b_path.resolve(), b_path.stat().st_ino)
            committed_pending = set(queue_snapshot(b_path)["outbound_ids"])
            assert committed_pending and set(dropped_ids) <= committed_pending
            assert ctx["state"].response_summaries[-1]["status"] == 200
            with ctx["AdminSession"]() as db:
                committed_rows = db.scalars(select(Telemetry).where(
                    Telemetry.message_id.in_(list(dropped_ids)))).all()
                committed_receipts = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.message_id.in_(list(dropped_ids)))).all()
            assert {row.message_id for row in committed_rows} == dropped_ids and len(committed_rows) == len(dropped_ids)
            assert set(committed_receipts) == dropped_ids and len(committed_receipts) == len(dropped_ids)
            assert set(queue_snapshot(b_path)["outbound_ids"]) >= set(dropped_ids)
            await b_run.terminate_abruptly()
            kill_finished = time.monotonic()
            proxy.blocked = True
            down_manifest = _source_manifest_ids(b_path)
            await asyncio.sleep(5)
            assert _source_manifest_ids(b_path) == down_manifest
            restart_process_started = time.monotonic()
            await b_run.start()
            restart_started = time.monotonic()
            assert b_run.startup_duration_seconds is not None
            assert b_run.config_path.read_bytes() == config_before
            assert (b_path.resolve(), b_path.stat().st_ino) == file_identity
            after_restart = queue_snapshot(b_path)
            survived_after_restart = set(after_restart["outbound_ids"])
            assert survived_after_restart >= committed_pending
            leases_after_restart, _ = _lease_ids(b_path)
            assert leases_after_restart & dropped_ids, "restart must not prematurely reclaim a live lease"
            restart_epoch = time.monotonic()
            latest_lease = max(lease_rows.values(), default=time.time())
            expected_lease_wait = max(0.0, latest_lease + 1 - time.time())
            while time.time() < latest_lease + 1:
                await asyncio.sleep(min(1, max(.05, latest_lease + 1 - time.time())))
            lease_recovered_at = time.monotonic()
            proxy.blocked = False
            acked_originals = set()
            restart_to_first_ack_seconds = None
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                restarted = queue_snapshot(b_path)
                acked_originals = committed_pending & set(restarted["acknowledged_ids"])
                if acked_originals and restart_to_first_ack_seconds is None:
                    restart_to_first_ack_seconds = time.monotonic() - restart_started
                if acked_originals == committed_pending:
                    break
                await asyncio.sleep(.5)
            assert acked_originals == committed_pending
            await asyncio.sleep(10)
            stopped_b = await b_run.stop(graceful=True)
            final_b = queue_snapshot(b_path)
            assert stopped_b["graceful"] and final_b["total"] == 0 and final_b["failed"] == 0
            b_acceptance = recovery_acceptance(final_b, sqlite_integrity=_integrity(b_path),
                graceful_shutdown=stopped_b["graceful"], generated_ids=set(final_b["generated_ids"]),
                acknowledged_ids=set(final_b["acknowledged_ids"]))
            assert b_acceptance["passed"] is True, b_acceptance
            assert b_acceptance["final_queue_measurements"]["total"] == 0
            assert _integrity(b_path) == "ok"
            b_source_ids = _source_manifest_ids(b_path)
            b_generated = set(final_b["generated_ids"])
            b_acked = set(final_b["acknowledged_ids"])
            assert b_generated <= b_acked and b_source_ids >= b_generated
            with ctx["AdminSession"]() as db:
                b_rows = db.scalars(select(Telemetry).where(Telemetry.message_id.in_(list(b_generated)))).all()
                b_receipt_rows = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.message_id.in_(list(b_generated)))).all()
            assert {row.message_id for row in b_rows} == b_generated and len(b_rows) == len(b_generated)
            assert set(b_receipt_rows) == b_generated and len(b_receipt_rows) == len(b_generated)
            assert len(_source_manifest_ids(b_path)) > len(down_manifest)
            assert time.time() >= latest_lease + 1
            assert lease_recovered_at - restart_epoch >= expected_lease_wait - .25
            unexpected_transport_b = ((proxy.upstream_transport_error_count - upstream_transport_before_b)
                                      + (proxy.upstream_http_error_count - upstream_http_before_b))
            expected_transport_b = (proxy.blocked_request_count - blocked_before_b
                                    + proxy.dropped_ack_count - dropped_before_b)
            assert unexpected_transport_b == 0 and expected_transport_b > 0
            print("::notice title=Phase 2.4.1 Scenario B::" + json.dumps({
                "committed_pending_before_kill": len(committed_pending),
                "committed_inflight_at_kill": len(active_leases & set(dropped_ids)),
                "committed_ids_survived_after_restart": len(committed_pending & survived_after_restart),
                "gateway_process_downtime_seconds": round(restart_process_started - kill_finished, 3),
                "restart_initialization_seconds": round(b_run.startup_duration_seconds or 0, 3),
                "restart_ready_seconds": round(restart_started - restart_process_started, 3),
                "restart_to_first_ack_seconds": (None if restart_to_first_ack_seconds is None
                                                   else round(restart_to_first_ack_seconds, 3)),
                "lease_recovery_seconds": round(lease_recovered_at - restart_epoch, 3),
                "expected_lease_wait_seconds": round(expected_lease_wait, 3),
                "recovered_lease_count": len((active_leases & set(dropped_ids)) & b_acked),
                "source_read_ids": len(b_source_ids), "durable_generated_ids": len(b_generated),
                "acknowledged_ids": len(b_acked), "telemetry_rows": len(b_rows),
                "receipt_rows": len(b_receipt_rows), "read_to_enqueue_gap": len(b_source_ids - b_generated),
                "sqlite_integrity": _integrity(b_path), "final_queue": int(final_b["total"]),
                "error_queue": int(final_b["failed"]), "expected_transport_failures": expected_transport_b,
                "unexpected_transport_failures": unexpected_transport_b}, sort_keys=True))
        finally:
            for gateway_run in (a_run, b_run):
                if gateway_run is not None and gateway_run.process is not None and gateway_run.process.poll() is None:
                    await gateway_run.stop(graceful=False)
            await proxy.close()

    asyncio.run(exercise())


@pytest.mark.integration
def test_shared_recovery_acceptance_all_a_b_c_on_disposable_postgres17(
        real_api_postgres, tmp_path, monkeypatch):
    """Exercise the actual cloud A/B/C harness and report writer on disposable PostgreSQL 17."""
    from cloud_gateway_offline_recovery_e2e import (
        _scenario_a, _scenario_b, _scenario_c, _write_report,
    )
    from gateway_recovery_harness import GatewayFaultProxy
    from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, TENANT_A

    ctx = real_api_postgres
    proxy = GatewayFaultProxy(ctx["api_url"], lost_ack_delay_seconds=35)

    class RunEvidence:
        Session = ctx["RuntimeSession"]

        def __init__(self):
            self.recorded_ids = set()

        def record(self, rows):
            self.recorded_ids.update(str(row["message_id"]) for row in rows)

    recorder = RunEvidence()

    async def execute_all():
        await proxy.start()
        results, run_ids = {}, []
        try:
            for name, scenario in (("scenario_a", _scenario_a),
                                   ("scenario_b", _scenario_b),
                                   ("scenario_c", _scenario_c)):
                case_dir = tmp_path / name
                case_dir.mkdir()
                outcome, _ids, _committed, run_id = await scenario(
                    case_dir, proxy, ctx["token"], recorder)
                results[name] = outcome
                run_ids.append(run_id)
                assert outcome["status"] == "passed", outcome.get("acceptance_failed_conditions")
                assert outcome["queue_measurement_available"] is True
                assert outcome["acceptance_failed_conditions"] == []
                assert outcome["final_queue_measurements"] == {
                    "total": 0, "history": 0, "live": 0, "blocked": 0,
                    "in_flight": 0, "failed": 0}
            assert results["scenario_b"]["source_observed_while_transport_blocked"] is True
            assert results["scenario_c"]["targeted_telemetry_exactly_one"] == 1
            assert results["scenario_c"]["targeted_receipt_exactly_one"] == 1
            from cloud_gateway_backlog_e2e import _settle_api
            for run_id in run_ids:
                settlement = await _settle_api(ctx["api_url"], ctx["token"], run_id, timeout=30)
                assert settlement["settled"] is True, settlement
            return results
        finally:
            await proxy.close()

    results = asyncio.run(execute_all())
    report_path = tmp_path / "phase241-postgres-report.json"
    monkeypatch.setenv("ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT", str(report_path))
    report = {
        "status": "passed", "queue_empty": True,
        "scenario_a": results["scenario_a"],
        "scenario_b": results["scenario_b"],
        "scenario_c": results["scenario_c"],
        "scenario_final_queue_measurements": {
            name: results[name]["final_queue_measurements"]
            for name in ("scenario_a", "scenario_b", "scenario_c")},
        "scenario_acceptance_failed_conditions": {
            name: results[name]["acceptance_failed_conditions"]
            for name in ("scenario_a", "scenario_b", "scenario_c")},
        "blocked_proxy_http_response_count": proxy.blocked_request_count,
        "lost_ack_request_count": proxy.dropped_ack_count,
    }
    _write_report(report)
    saved = json.loads(report_path.read_text(encoding="utf-8"))
    for name in ("scenario_a", "scenario_b", "scenario_c"):
        details = results[name]
        report_evidence = {"accepted": details["status"] == "passed",
                           "final_queue_measurements": details["final_queue_measurements"],
                           "acceptance_failed_conditions": details["acceptance_failed_conditions"],
                           "retry_audit_events": details.get("retry_count"),
                           "expected_transport_failure_requests": details.get("expected_transport_failure_count"),
                           "lost_ack_requests": details.get("committed_ack_lost_count")}
        if name == "scenario_a":
            report_evidence.update(outage_seconds=details["outage_seconds"],
                                   offline_queue_peak=details.get("offline_queue_peak"),
                                   retry_attempts_max=details.get("retry_attempts_max"))
        elif name == "scenario_b":
            report_evidence.update(restart_to_first_source_seconds=details.get("restart_to_first_source_seconds"),
                                   source_observed_while_transport_blocked=details.get("source_observed_while_transport_blocked"),
                                   gateway_restart_startup_seconds=details.get("gateway_restart_startup_seconds"),
                                   lease_recovery_seconds=details.get("lease_recovery_seconds"))
        else:
            report_evidence.update(targeted_telemetry_exactly_one=details.get("targeted_telemetry_exactly_one"),
                                   targeted_receipt_exactly_one=details.get("targeted_receipt_exactly_one"))
        letter = name[-1].upper()
        print(f"::notice title=Phase 2.4.1 shared harness Scenario {letter}::"
              + json.dumps(report_evidence, sort_keys=True))
    assert saved["scenario_final_queue_measurements"] == report["scenario_final_queue_measurements"]
    assert all(saved["scenario_acceptance_failed_conditions"][name] == []
               for name in ("scenario_a", "scenario_b", "scenario_c"))
    assert results["scenario_a"]["outage_seconds"] >= 120
    assert results["scenario_a"]["retry_count"] > 0
    assert results["scenario_b"]["source_observed_while_transport_blocked"] is True
    assert results["scenario_c"]["targeted_idempotency"]["passed"] is True
    assert recorder.recorded_ids


@pytest.mark.integration
def test_late_older_gateway_history_keeps_newer_machine_snapshot(real_api_postgres, tmp_path):
    from gateway.core import HttpDelivery, StoreAndForward
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from cloud_gateway_backlog_e2e import _settle_api
    ctx = real_api_postgres
    machine_id = ctx["machine_ids"][0]
    with ctx["AdminSession"]() as db:
        original = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
        backup = None if original is None else {field: getattr(original, field) for field in (
            "factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")}
    store = StoreAndForward(str(tmp_path / "snapshot-order.sqlite3"), audit_enabled=True)
    run_id = uuid4().hex[:12]
    sender = HttpDelivery(store, ctx["api_url"], ctx["token"], batch_size=1,
        max_concurrency=2, connect_timeout=2, read_timeout=10, write_timeout=5,
        pool_timeout=2, max_connections=3, keepalive_connections=3, run_id=run_id)
    live_id, old_id = str(uuid4()), str(uuid4())
    live_payload = _payload(live_id, machine_id, ctx, stamp=datetime.now(timezone.utc))
    old_payload = _payload(old_id, machine_id, ctx, stamp=datetime.now(timezone.utc) - timedelta(days=1))
    try:
        store.enqueue(live_payload)
        assert sender.send_lane_once("live") == 1
        with ctx["AdminSession"]() as db:
            snapshot = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            assert snapshot is not None and snapshot.message_id == live_id
        store.enqueue(old_payload)
        assert sender.send_lane_once("history") == 1
        with ctx["AdminSession"]() as db:
            snapshot = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            assert snapshot is not None and snapshot.message_id == live_id
            assert db.get(TelemetryIngestionReceipt, old_id) is not None
        assert store.count() == 0
        settlement = asyncio.run(_settle_api(ctx["api_url"], ctx["token"], run_id, timeout=10))
        assert settlement["settled"], f"settlement_counts={settlement}; response_summaries={ctx['state'].response_summaries[-5:]}"
    finally:
        sender.close(); store.close()
        ids = {live_id, old_id}
        with ctx["AdminSession"].begin() as db:
            db.execute(delete(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.tenant_id == ctx["tenant_id"],
                TelemetryIngestionReceipt.factory_id == ctx["factory_id"],
                TelemetryIngestionReceipt.gateway_id == ctx["gateway_id"],
                TelemetryIngestionReceipt.message_id.in_(ids)))
            db.execute(delete(Telemetry).where(Telemetry.tenant_id == ctx["tenant_id"],
                Telemetry.factory_id == ctx["factory_id"], Telemetry.gateway_id == ctx["gateway_id"],
                Telemetry.message_id.in_(ids)))
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id in ids:
                if backup is None: db.delete(current)
                else:
                    for field, value in backup.items(): setattr(current, field, value)


@pytest.mark.integration
def test_phase242_short_real_gateway_soak_on_disposable_postgres(real_api_postgres, tmp_path):
    """180-second shared-acceptance regression; deliberately not a one-hour soak."""
    from gateway_soak_harness import evaluate_acceptance, run_profile
    from cloud_gateway_backlog_e2e import _database_reconcile, _settle_api
    from backend.app.models import GatewayHealth, MachineLatestValue, Telemetry, TelemetryIngestionReceipt

    ctx = real_api_postgres
    run_id = "242" + uuid4().hex[:9]
    started_at = datetime.now(timezone.utc)
    with ctx["AdminSession"]() as db:
        snapshot_backup = {}
        for machine_id in ctx["machine_ids"]:
            row = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            snapshot_backup[machine_id] = None if row is None else {
                key: getattr(row, key) for key in ("factory_id", "gateway_id", "timestamp",
                    "message_id", "quality", "source", "values_json")}
    # The fixture normally serves FastAPI in a thread for faster regressions. For the soak
    # resource profile, run the same real app in a distinct subprocess so API RSS/threads/Fds
    # are not conflated with pytest's process.
    ctx["server"].should_exit = True
    ctx["server_thread"].join(timeout=10)
    ctx["runtime_engine"].dispose()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        api_port = int(sock.getsockname()[1])
    api_script = tmp_path / "phase242_disposable_api.py"
    api_script.write_text("""import os, uvicorn
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from backend.app import main
engine=create_engine(os.environ['PHASE242_RUNTIME_DSN'],
    connect_args={'options': '-csearch_path=' + os.environ['PHASE242_SCHEMA'],
                  'application_name': os.environ['PHASE242_APP_NAME'], 'connect_timeout': 5},
    pool_size=3, max_overflow=0, pool_timeout=20, pool_pre_ping=True,
    pool_reset_on_return='rollback')
main.engine=engine
main.SessionLocal=sessionmaker(bind=engine, expire_on_commit=False)
main.APP_ENV='cloud_test'
main.GATEWAY_TOKEN=os.environ['PHASE242_GATEWAY_TOKEN']
main._test_db_rtt_ms=0
uvicorn.run(main.app, host='127.0.0.1', port=int(os.environ['PHASE242_API_PORT']),
            log_level='error', access_log=False, lifespan='off')
""", encoding="utf-8")
    api_env = {**os.environ, "PYTHONPATH": str(ROOT), "APP_ENV": "cloud_test",
        "PHASE242_RUNTIME_DSN": ctx["runtime_url"].render_as_string(hide_password=False),
        "PHASE242_SCHEMA": ctx["schema"], "PHASE242_APP_NAME": ctx["app_name"],
        "PHASE242_GATEWAY_TOKEN": ctx["token"], "PHASE242_API_PORT": str(api_port)}
    api_log = (tmp_path / "phase242_api.log").open("wb")
    api_process = subprocess.Popen([sys.executable, str(api_script)], cwd=ROOT,
        env=api_env, stdin=subprocess.DEVNULL, stdout=api_log, stderr=subprocess.STDOUT)
    api_log.close()
    ctx["phase242_api_process"] = api_process
    api_url = f"http://127.0.0.1:{api_port}"
    import httpx
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if api_process.poll() is not None:
            raise AssertionError("disposable soak API subprocess exited during startup")
        try:
            if httpx.get(api_url + "/ready", timeout=1).status_code == 200: break
        except httpx.HTTPError:
            time.sleep(.1)
    else:
        raise AssertionError("disposable soak API subprocess did not become ready")
    run = asyncio.run(run_profile(profile="short", workdir=tmp_path / "phase242-short",
        api_url=api_url, token=ctx["token"], run_id=run_id,
        tenant_id=ctx["tenant_id"], factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
        machine_ids=ctx["machine_ids"], api_pid=api_process.pid, generation_seconds=180,
        fault_plan=((45, 30),), recovery_window_seconds=30))
    settlement = asyncio.run(_settle_api(api_url, ctx["token"], run_id, timeout=60))
    assert settlement["settled"] is True, settlement

    class Recorder:
        def __init__(self):
            self.Session = ctx["AdminSession"]
            self.ids, self.health_ids = set(), set()
        def record(self, rows): self.ids.update(row["message_id"] for row in rows)
        def record_health_ids(self, ids): self.health_ids.update(ids)

    recorder = Recorder()
    queue = run["final_queue"]
    generated = set(queue["generated_ids"])
    reconciled = _database_reconcile(recorder, generated, started_at)
    telemetry_rows, receipt_ids, persisted_ids, run_window_ids, duplicate_rows, snapshots, health_ids = reconciled
    latest_ids = {}
    for machine_id in ctx["machine_ids"]:
        rows = [row for row in telemetry_rows if row.machine_id == machine_id]
        if rows:
            latest = max(rows, key=lambda row: row.timestamp.replace(tzinfo=timezone.utc)
                         if row.timestamp.tzinfo is None else row.timestamp.astimezone(timezone.utc))
            latest_ids[machine_id] = str(latest.message_id)
    snapshot_ok = (set(snapshots) == set(ctx["machine_ids"]) and set(latest_ids) == set(ctx["machine_ids"])
        and all(str(snapshots[mid].message_id) == latest_ids[mid] for mid in ctx["machine_ids"]))
    persisted, receipts = set(persisted_ids), set(receipt_ids)
    unknown, missing = set(run_window_ids) - generated, generated - persisted
    resources_available = (run["resource_report"]["gateway"]["availability"]
        and run["resource_report"]["api"]["availability"]
        and run["resource_report"]["queue"]["backlog_growth_during_generation"] is not None
        and run["resource_report"]["queue"]["post_drain_growth"] is not None
        and run["opcua_metrics"]["available"] and run["scheduling_metrics"]["available"]
        and run["sampling_metrics"]["available"] and run["sampling_metrics"]["machine_count"] == 3
        and run["sampling_metrics"]["interval_seconds"]["p95"] is not None
        and run["http_metrics"]["response_latency_ms"]["count"] > 0
        and run["gateway_timing_aggregates"]["clock_or_stamp_anomaly_count"] == 0
        and run["live_latency_populations_ms"]["populations_are_disjoint"]
        and run["live_latency_populations_ms"]["healthy_source_read_to_ack"]["count"] > 0
        and run["live_latency_populations_ms"]["interruption_origin_source_read_to_ack"]["count"] > 0)
    failures = evaluate_acceptance(run, generated_ids=generated,
        source_ids=set(queue["source_read_ids"]), manifest_ids=set(queue["manifest_ids"]),
        attempted_ids=set(queue["attempted_ids"]), acknowledged_ids=set(queue["acknowledged_ids"]),
        persisted_ids=persisted, receipt_ids=receipts, unknown_ids=unknown, missing_ids=missing,
        duplicate_rows=duplicate_rows, snapshot_ordering_verified=snapshot_ok,
        settlement_confirmed=settlement["settled"], resource_measurements_available=resources_available)
    assert not failures, {"failures": failures, "run": {k:v for k,v in run.items() if k != "observations"}}
    assert run["generation_measured_seconds"] >= 176.4
    assert run["source_reads_continue_during_fault"] is True
    assert run["interruptions"][0]["measured_duration_seconds"] >= 30
    assert run["recovery_proofs"][0]["healthy_window_observed_seconds"] >= 30
    assert run["resource_report"]["queue"]["backlog_growth_during_generation"] is not None
    assert run["resource_report"]["queue"]["drain_growth_after_generation_end"] is not None
    assert run["resource_report"]["queue"]["post_drain_growth"] == 0
    assert queue["sqlite_integrity"] == "ok"
    assert queue["pending"] == queue["in_flight"] == queue["blocked_pending"] == queue["failed"] == 0

    # Restricted fixture cleanup: delete only this run's telemetry/receipts/health and restore
    # the exact pre-run latest snapshot values; the surrounding schema remains disposable.
    from sqlalchemy import delete
    recorder.record([{"message_id": value} for value in generated | set(run_window_ids)])
    recorder.record_health_ids(health_ids)
    with ctx["AdminSession"].begin() as db:
        db.execute(delete(TelemetryIngestionReceipt).where(TelemetryIngestionReceipt.message_id.in_(recorder.ids)))
        db.execute(delete(Telemetry).where(Telemetry.message_id.in_(recorder.ids)))
        db.execute(delete(GatewayHealth).where(GatewayHealth.id.in_(recorder.health_ids),
            GatewayHealth.tenant_id == ctx["tenant_id"], GatewayHealth.gateway_id == ctx["gateway_id"]))
        for machine_id, prior in snapshot_backup.items():
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id not in generated:
                continue
            if prior is None:
                if current is not None: db.delete(current)
            elif current is None:
                db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id, **prior))
            else:
                for key, value in prior.items(): setattr(current, key, value)
    resource_report = run["resource_report"]
    process_resource_fields = ("rss_bytes", "cpu_percent", "thread_count", "fd_count")
    evidence = {
        "profile": "short", "generation_target_seconds": run["generation_target_seconds"],
        "generation_measured_seconds": run["generation_measured_seconds"],
        "machine_count": 3, "poll_interval_seconds": 2,
        "generated_ids": len(generated), "durably_queued_ids": len(generated),
        "independent_source_read_manifest_ids": len(set(queue["manifest_ids"])),
        "source_read_ids": len(set(queue["source_read_ids"])),
        "attempted_ids": len(set(queue["attempted_ids"])),
        "acknowledged_ids": len(set(queue["acknowledged_ids"])),
        "persisted_telemetry_ids": len(persisted), "persisted_receipt_ids": len(receipts),
        "missing_ids": len(missing), "unknown_ids": len(unknown), "duplicate_telemetry_rows": duplicate_rows,
        "id_reconciliation": {"generated_equals_source": generated == set(queue["source_read_ids"]),
            "source_manifest_matches": set(queue["source_read_ids"]) == set(queue["manifest_ids"]),
            "attempted_equals_acknowledged": set(queue["attempted_ids"]) == set(queue["acknowledged_ids"]),
            "acknowledged_equals_persisted": set(queue["acknowledged_ids"]) == persisted,
            "telemetry_equals_receipts": persisted == receipts},
        "outages": [{key: fault.get(key) for key in (
            "requested_duration_seconds", "measured_duration_seconds", "blocked_requests",
            "blocked_batches", "blocked_messages", "blocked_heartbeat_requests",
            "blocked_http_requests_per_second", "blocked_batch_requests_per_second",
            "blocked_heartbeat_requests_per_second", "queue_depth_at_start",
            "queue_depth_before_recovery", "queue_growth_during_fault",
            "gateway_cpu_percent_during_fault", "api_cpu_percent_during_fault")}
            for fault in run["interruptions"]],
        "retry_populations": run["retry_populations"],
        "unexpected_upstream_transport_errors": run["proxy"]["upstream_transport_error_count"],
        "unexpected_upstream_http_errors": run["proxy"]["upstream_http_error_count"],
        "queue_peak": run["queue_peak"], "generation_backlog_growth": resource_report["queue"]["backlog_growth_during_generation"],
        "drain_growth": resource_report["queue"]["drain_growth_after_generation_end"],
        "drain_seconds": run["drain_measured_seconds"],
        "healthy_live_ack_latency_ms": run["live_latency_populations_ms"]["healthy_source_read_to_ack"],
        "sampling_interval_seconds": run["sampling_metrics"]["interval_seconds"],
        "sampling_delay_ms": run["sampling_metrics"]["delay_ms"],
        "process_resources_full_run": {name: {metric: resource_report[name].get(metric)
            for metric in process_resource_fields} for name in ("gateway", "api")},
        "sqlite_bytes": queue["sqlite_bytes"], "sqlite_wal_bytes": queue["wal_bytes"],
        "final_queue": {"pending": queue["pending"], "history": queue["history_pending"],
            "live": queue["live_pending"], "in_flight": queue["in_flight"],
            "blocked": queue["blocked_pending"], "failed": queue["failed"]},
        "sqlite_integrity": queue["sqlite_integrity"],
        "connection_budget": {"role_limit": 4, "api_pool_size": 3,
            "max_overflow": 0, "reserved_connections": 1, "planned": 4},
        "scoped_database_cleanup_transaction_succeeded": True,
    }
    print("PHASE242_SHORT_SOAK_EVIDENCE " + json.dumps(evidence, sort_keys=True, allow_nan=False))
