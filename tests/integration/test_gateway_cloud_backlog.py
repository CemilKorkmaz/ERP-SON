"""Phase 2.3.2 secret-free full Gateway backlog regression on disposable PostgreSQL 17."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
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
        self.request_starts: list[tuple[str, float]] = []

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        if path == "/api/telemetry/ingest/batch":
            self.request_starts.append((path, time.monotonic()))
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
    from gateway_soak_harness import validate_required_resource_measurements
    resource_validation = validate_required_resource_measurements(run)
    failures = evaluate_acceptance(run, generated_ids=generated,
        source_ids=set(queue["source_read_ids"]), manifest_ids=set(queue["manifest_ids"]),
        attempted_ids=set(queue["attempted_ids"]), acknowledged_ids=set(queue["acknowledged_ids"]),
        persisted_ids=persisted, receipt_ids=receipts, unknown_ids=unknown, missing_ids=missing,
        duplicate_rows=duplicate_rows, snapshot_ordering_verified=snapshot_ok,
        settlement_confirmed=settlement["settled"], resource_validation=resource_validation)
    assert not failures, {"failures": failures, "run": {k:v for k,v in run.items() if k != "observations"}}
    assert run["generation_measured_seconds"] >= 176.4
    assert run["source_reads_continue_during_fault"] is True
    assert run["interruptions"][0]["measured_duration_seconds"] >= 30
    assert run["recovery_proofs"][0]["healthy_window_observed_seconds"] >= 30
    assert run["resource_report"]["queue"]["backlog_growth_during_generation"] is not None
    assert run["resource_report"]["queue"]["drain_growth_after_generation_end"] is not None
    assert run["resource_report"]["queue"]["post_drain_growth"] == 0
    assert resource_validation["available"] is True, resource_validation
    assert resource_validation["performance_criteria"]["post_drain_growth_zero"]["passed"] is True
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
        "resource_measurement_validation": resource_validation,
        "connection_budget": {"role_limit": 4, "api_pool_size": 3,
            "max_overflow": 0, "reserved_connections": 1, "planned": 4},
        "scoped_database_cleanup_transaction_succeeded": True,
    }
    print("PHASE242_SHORT_SOAK_EVIDENCE " + json.dumps(evidence, sort_keys=True, allow_nan=False))


def _mqtt_audit_rows(path: Path):
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3) as db:
        return db.execute("SELECT event,message_id,recorded_at,monotonic_ns,duration_ms,remote_utc "
                          "FROM gateway_audit ORDER BY event_id").fetchall()


def _mqtt_queue_state(path: Path):
    from gateway.core import StoreAndForward
    store = StoreAndForward(str(path), audit_enabled=True)
    result = {"metrics": store.metrics(), "ids": store.queue_ids(), "audit": store.audit_summary()}
    store.close()
    return result


def _mqtt_acknowledged_ids(path: Path, message_ids: set[str]) -> set[str]:
    if not message_ids:
        return set()
    placeholders = ",".join("?" for _ in message_ids)
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3) as db:
        rows = db.execute("SELECT DISTINCT message_id FROM gateway_audit "
            "WHERE event IN ('acknowledged','duplicate_ack') AND message_id IN (" + placeholders + ")",
            tuple(message_ids)).fetchall()
    return {row[0] for row in rows}


def _wait_until(predicate, timeout: float, interval: float = .05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate(): return True
        time.sleep(interval)
    return bool(predicate())


def _window_resource_samples(pid: int, start: float, duration: float, store_path: Path):
    rss_values, cpu_values, inflight_values = [], [], []
    previous, previous_at = _proc_resource_sample(pid), time.monotonic()
    if previous: rss_values.append(previous["rss_bytes"])
    deadline = start + duration
    while time.monotonic() < deadline:
        current = _proc_resource_sample(pid); now = time.monotonic()
        if current:
            rss_values.append(current["rss_bytes"])
            if previous:
                elapsed = max(.001, now - previous_at)
                cpu = (current["cpu_seconds"] - previous["cpu_seconds"]) / elapsed * 100
                if cpu >= 0: cpu_values.append(cpu)
            previous, previous_at = current, now
        try: inflight_values.append(_mqtt_queue_state(store_path)["metrics"]["in_flight"])
        except Exception: pass
        time.sleep(min(.5, max(.01, deadline - time.monotonic())))
    return rss_values, cpu_values, inflight_values


def _proc_resource_sample(pid: int):
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        stat = Path(f"/proc/{pid}/stat").read_text().split()
        rss = next(int(line.split()[1]) * 1024 for line in status.splitlines() if line.startswith("VmRSS:"))
        cpu = (int(stat[13]) + int(stat[14])) / os.sysconf("SC_CLK_TCK")
        return {"rss_bytes": rss, "cpu_seconds": cpu}
    except (OSError, StopIteration, ValueError, IndexError):
        return None


def _percentile(values, quantile):
    if not values: return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered)-1, max(0, int((len(ordered)-1)*quantile)))], 3)


def _summary(values):
    return {"count":len(values),"p50":_percentile(values,.5),"p95":_percentile(values,.95),
            "max":max(values,default=None)}


def _window_latency_summary(audit_rows, start, end, ack_events):
    sources, acknowledgements = {}, {}
    for event, message_id, _recorded, monotonic_ns, _duration, _remote in audit_rows:
        if event == "source_read": sources.setdefault(message_id, monotonic_ns)
        if event in ack_events: acknowledgements.setdefault(message_id, monotonic_ns)
    values = [(acknowledgements[mid]-source_ns)/1_000_000 for mid,source_ns in sources.items()
        if start*1_000_000_000 <= source_ns <= end*1_000_000_000
        and mid in acknowledgements and source_ns <= acknowledgements[mid] <= end*1_000_000_000]
    return {"count":len(values),"p50":_percentile(values,.5),"p95":_percentile(values,.95),
            "max":max(values,default=None)}


@pytest.mark.integration
def test_phase251_real_mqtt_postgres_transport_contract(real_api_postgres, tmp_path):
    """Actual OPC UA Gateway + SQLite + TLS Mosquitto + API ingestion + disposable PostgreSQL."""
    if os.getenv("ERPSON_MQTT_TEST_ENABLE") != "1":
        pytest.skip("requires real disposable TLS Mosquitto broker from CI")
    from simulator.server import FactorySimulator
    from backend.app.main import TelemetryIn
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from backend.app.mqtt_ingestion import MqttIngestionConsumer
    from backend.scripts.cloud_ci_roles import MACHINES
    from mqtt_protocol import topic_for
    from mqtt_acceptance import evaluate_mqtt_acceptance
    sys.path.insert(0, str(ROOT / "tests" / "integration"))
    from mqtt_security_helpers import probe as _mqtt_acl_security_probe
    import paho.mqtt.client as mqtt

    ctx = real_api_postgres
    identity = (ctx["tenant_id"], ctx["factory_id"], ctx["gateway_id"])
    identity_key = "/".join(identity)
    ack_secret = os.environ["ERPSON_MQTT_ACK_SECRET"]
    ca_file = os.environ["MQTT_TLS_CA"]
    host, port = os.environ["MQTT_HOST"], int(os.environ["MQTT_PORT"])
    user, password = os.environ["MQTT_USERNAME"], os.environ["MQTT_PASSWORD"]
    consumer_user = os.environ["ERPSON_MQTT_CONSUMER_USERNAME"]
    consumer_password = os.environ["ERPSON_MQTT_CONSUMER_PASSWORD"]
    control_lock = threading.Lock()
    control = {"pause_persist": False, "pause_ack": False, "persist_entered": threading.Event(),
        "persist_release": threading.Event(), "ack_entered": threading.Event(), "ack_release": threading.Event(),
        "persist_target": None, "persist_batch_target": None, "ack_target": None}

    def before_persist(message_id, batch_id):
        with control_lock:
            should_pause = control["pause_persist"]
            if should_pause:
                control["pause_persist"] = False
                control["persist_target"] = message_id
                control["persist_batch_target"] = batch_id
        if should_pause:
            control["persist_entered"].set()
            control["persist_release"].wait(15)

    def before_ack(message_id):
        with control_lock:
            target = control["ack_target"]
            should_pause = control["pause_ack"] and (target is None or target == message_id)
            if should_pause and target is None:
                control["ack_target"] = message_id
        if should_pause:
            control["ack_entered"].set()
            control["ack_release"].wait(20)

    consumer = MqttIngestionConsumer(persist=ctx["main"].persist_sync,
        persist_batch=ctx["main"].persist_batch_sync, telemetry_model=TelemetryIn,
        allowed_gateways={identity_key: user}, ack_secrets={identity_key: ack_secret},
        host=host, port=port, username=consumer_user, password=consumer_password,
        tls_ca_file=ca_file, app_env="cloud_test", queue_size=32, max_inflight=16,
        before_persist=before_persist, before_ack_publish=before_ack)
    consumer.start()
    sim = FactorySimulator(seed=251)
    for machine, machine_id in zip(sim.machines, MACHINES): machine.machine_id = machine_id
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0)); opcua_port = int(sock.getsockname()[1])
    endpoint = f"opc.tcp://127.0.0.1:{opcua_port}/freeopcua/server/"
    sim_stop = threading.Event()
    sim_loop_ready = threading.Event()
    sim_error = []

    def simulator_thread_main():
        async def serve():
            await sim.start(endpoint)
            sim_loop_ready.set()
            try:
                while not sim_stop.is_set():
                    await sim.step()
                    await asyncio.sleep(.05)
            finally:
                await sim.stop()
        try: asyncio.run(serve())
        except Exception as exc: sim_error.append(type(exc).__name__)

    sim_thread = threading.Thread(target=simulator_thread_main, name="phase251-opcua-simulator", daemon=True)
    sim_thread.start()
    assert sim_loop_ready.wait(15), "OPC UA simulator did not start"

    sqlite_path = tmp_path / "phase251-gateway.sqlite3"
    manifest_path = tmp_path / "independent-source-manifest.jsonl"
    config_path = tmp_path / "gateway-mqtt.json"
    status_path = tmp_path / "gateway-mqtt-shutdown.json"
    log_path = tmp_path / "gateway-mqtt.log"
    machines = [{"machine_id": mid, "tags": [
        {"name": "temperature_actual", "node_id": f"ns=2;s={mid}.temperature_actual"},
        {"name": "temperature_target", "node_id": f"ns=2;s={mid}.temperature_target"},
        {"name": "burner_active", "node_id": f"ns=2;s={mid}.burner_active"},
        {"name": "gas_total_nm3", "node_id": f"ns=2;s={mid}.gas_total_nm3"},
        {"name": "energy_total_kwh", "node_id": f"ns=2;s={mid}.energy_total_kwh"},
        {"name": "machine_state", "node_id": f"ns=2;s={mid}.machine_state"},
        {"name": "alarm_active", "node_id": f"ns=2;s={mid}.alarm_active"},
        {"name": "sensor_quality", "node_id": f"ns=2;s={mid}.sensor_quality"},
    ]} for mid in MACHINES]
    config = {"tenant_id": identity[0], "factory_id": identity[1], "gateway_id": identity[2],
        "source": "simulation", "transport": "mqtt", "mqtt_host": host, "mqtt_port": port,
        "mqtt_username": user, "mqtt_password": password, "mqtt_tls_ca_file": ca_file,
        "ack_secret": ack_secret, "mqtt_max_inflight": 32, "mqtt_max_queued": 64,
        "mqtt_puback_timeout_seconds": 1.0, "mqtt_application_ack_timeout_seconds": 2.0,
        "mqtt_lease_seconds": 8.0, "mqtt_reconnect_min_seconds": .1,
        "mqtt_reconnect_max_seconds": 2.0, "mqtt_session_expiry_seconds": 3600,
        "mqtt_keepalive_seconds": 10, "endpoint": endpoint, "poll_interval_seconds": .2,
        "timeout_seconds": 2, "reconnect_delay_seconds": .1, "reconnect_max_seconds": 2,
        "sqlite_path": str(sqlite_path), "e2e_audit_enabled": True,
        "e2e_live_manifest_path": str(manifest_path), "shutdown_status_path": str(status_path),
        "shutdown_drain_timeout_seconds": 90, "shutdown_collector_timeout_seconds": 6,
        "opcua_disconnect_timeout_seconds": 2, "flush_interval_seconds": .1,
        "heartbeat_interval_seconds": 5, "metrics_interval_seconds": 10, "machines": machines}
    config_path.write_text(json.dumps(config), encoding="utf-8"); config_path.chmod(0o600)
    proc = None
    peak_runtime_sessions = [0]
    watcher_stop = threading.Event()

    def watch_connections():
        while not watcher_stop.is_set():
            try:
                with ctx["admin"].connect() as connection:
                    count = int(connection.execute(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE usename=:role"),
                        {"role": ctx["role"]}).scalar_one())
                peak_runtime_sessions[0] = max(peak_runtime_sessions[0], count)
            except Exception: pass
            watcher_stop.wait(.1)

    watcher = threading.Thread(target=watch_connections, daemon=True)
    watcher.start()
    inflight_samples = []
    gateway_env = os.environ.copy()
    gateway_env.update({"PYTHONPATH": str(ROOT), "APP_ENV": "cloud_test", "PYTHONUNBUFFERED": "1",
        "GATEWAY_LOG_LEVEL": "WARNING"})

    def start_gateway(path=config_path):
        return subprocess.Popen([sys.executable, str(ROOT / "gateway/core.py"), "--config", str(path)],
            cwd=ROOT, env=gateway_env, stdin=subprocess.DEVNULL,
            stdout=log_path.open("ab"), stderr=subprocess.STDOUT)

    def query_db(ids):
        from sqlalchemy import func
        from backend.app.models import Telemetry, TelemetryIngestionReceipt
        if not ids: return set(), set(), {}
        with ctx["AdminSession"]() as db:
            telemetry = set(db.scalars(select(Telemetry.message_id).where(Telemetry.message_id.in_(ids))).all())
            receipts = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                TelemetryIngestionReceipt.message_id.in_(ids))).all())
            rows = db.execute(select(Telemetry.message_id, func.count()).where(
                Telemetry.message_id.in_(ids)).group_by(Telemetry.message_id)).all()
        return telemetry, receipts, {mid: int(count) for mid, count in rows}

    def read_source_ids():
        if not manifest_path.is_file(): return set()
        out = set()
        for line in manifest_path.read_text().splitlines():
            try: out.add(json.loads(line)["message_id"])
            except (ValueError, KeyError, TypeError): continue
        return out

    def event_count(event, message_id=None):
        return sum(1 for row in _mqtt_audit_rows(sqlite_path)
                   if row[0] == event and (message_id is None or row[1] == message_id))

    try:
        assert consumer.connected.wait(10), (
            "MQTT ingestion consumer failed to subscribe over verified TLS: "
            f"network={consumer.network.last_error_category}, connect_reason={consumer._connect_reason_code}, "
            f"subscribe_reasons={consumer._subscribe_reason_codes}, "
            f"subscribe_error={consumer._subscribe_error_category}, metrics={consumer.metrics}"
        )
        proc = start_gateway()
        assert _wait_until(lambda: len(read_source_ids()) >= 18, 25), "actual Gateway did not collect OPC UA samples"
        assert _wait_until(lambda: len(_mqtt_queue_state(sqlite_path)["audit"]["acknowledged_ids"]) >= 12, 25), \
            "normal MQTT telemetry was not database-committed and application-ACKed"

        mqtt_steady_start = time.monotonic()
        mqtt_steady_rss, mqtt_steady_cpu, mqtt_steady_inflight = _window_resource_samples(
            proc.pid, mqtt_steady_start, 20.0, sqlite_path)
        mqtt_steady_end = time.monotonic()
        inflight_samples.extend(mqtt_steady_inflight)
        # Drain and restart the same Gateway file so the first post-restart message is
        # deterministically held at the API pre-commit hook.
        steady_queue_drained = _wait_until(
            lambda: (lambda m: m["pending"] == 0 and m["in_flight"] == 0)(
                _mqtt_queue_state(sqlite_path)["metrics"]), 60)
        if not steady_queue_drained:
            current_state = _mqtt_queue_state(sqlite_path)
            audit_rows = _mqtt_audit_rows(sqlite_path)
            watched_events = ("mqtt_publish_started", "mqtt_broker_puback",
                "mqtt_application_ack_received", "sqlite_ack_commit_complete", "retry")
            event_counts = {name: sum(1 for row in audit_rows if row[0] == name)
                for name in watched_events}
            raise AssertionError("MQTT steady-state outbox did not drain before fault injection within 60 seconds: "
                f"queue={current_state['metrics']}, consumer={consumer.metrics}, "
                f"acked={len(current_state['audit']['acknowledged_ids'])}, "
                f"retries={current_state['audit']['retry_count']}, gateway_events={event_counts}")
        proc.terminate()
        try:
            proc.wait(timeout=105)
        except subprocess.TimeoutExpired as exc:
            shutdown_state = json.loads(status_path.read_text()) if status_path.exists() else None
            raise AssertionError(f"Gateway graceful shutdown exceeded its 90-second drain budget: {shutdown_state}") from exc
        proc = None
        control["pause_persist"] = True
        proc = start_gateway()
        # D: broker PUBACK succeeds while the API consumer is deliberately paused before DB commit.
        assert control["persist_entered"].wait(10), (
            "MQTT message did not reach the real ingestion consumer: "
            f"consumer_metrics={consumer.metrics}, queue={_mqtt_queue_state(sqlite_path)['metrics']}"
        )
        d_id = control["persist_target"]
        assert _wait_until(lambda: event_count("mqtt_broker_puback", d_id) > 0, 5)
        d_state = _mqtt_queue_state(sqlite_path)
        inflight_samples.append(d_state["metrics"]["in_flight"])
        d_puback_without_commit_pending = d_id in d_state["ids"]
        assert d_puback_without_commit_pending
        d_rows, d_receipts, _ = query_db({d_id})
        assert not d_rows and not d_receipts
        from mqtt_protocol import make_application_ack
        forged_ack = make_application_ack(secret="attacker-key-that-is-not-the-gateway-secret",
            identity=identity, message_id=d_id, batch_id=control["persist_batch_target"], duplicate=False)
        forged_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="phase251-forged-ack-probe",
                                    protocol=mqtt.MQTTv5)
        forged_client.username_pw_set(consumer_user, consumer_password)
        forged_client.tls_set(ca_certs=ca_file); forged_client.tls_insecure_set(False)
        forged_connected = threading.Event()
        forged_client.on_connect = lambda _c, _u, _f, reason, _p: forged_connected.set() if reason == 0 else None
        forged_client.connect(host, port, keepalive=10, clean_start=True); forged_client.loop_start()
        assert forged_connected.wait(5)
        forged_info = forged_client.publish(topic_for(*identity,"ingestion-ack"),
            json.dumps(forged_ack), qos=1, retain=False)
        forged_info.wait_for_publish(timeout=5)
        forged_client.loop_stop(); forged_client.disconnect()
        d_forged_ack_left_pending = d_id in _mqtt_queue_state(sqlite_path)["ids"]
        assert d_forged_ack_left_pending
        control["persist_release"].set()
        assert _wait_until(lambda: d_id not in _mqtt_queue_state(sqlite_path)["ids"], 12)
        assert query_db({d_id})[0] == query_db({d_id})[1] == {d_id}

        # E: DB commit succeeds, but its application ACK is withheld. Gateway must retry the same ID.
        control["pause_ack"] = True
        assert control["ack_entered"].wait(10), "post-commit application ACK hold was not reached"
        e_id = control["ack_target"]
        e_rows, e_receipts, e_counts = query_db({e_id})
        assert e_rows == e_receipts == {e_id} and e_counts[e_id] == 1
        e_state = _mqtt_queue_state(sqlite_path)
        inflight_samples.append(e_state["metrics"]["in_flight"])
        e_commit_without_app_ack_pending = e_id in e_state["ids"]
        assert e_commit_without_app_ack_pending
        assert _wait_until(lambda: event_count("mqtt_publish_started", e_id) >= 2, 12), \
            "withheld application ACK did not cause same-ID retransmission"
        assert e_id in _mqtt_queue_state(sqlite_path)["ids"]
        control["ack_release"].set()
        assert _wait_until(lambda: e_id not in _mqtt_queue_state(sqlite_path)["ids"], 18)
        e_rows, e_receipts, e_counts = query_db({e_id})
        assert e_rows == e_receipts == {e_id} and e_counts[e_id] == 1

        # B/C/G: stop the actual TLS broker for 120s; sampling/SQLite continue; kill the Gateway,
        # restore the broker, and restart a new Gateway process on the exact same SQLite file.
        docker_name = os.environ["ERPSON_MQTT_TEST_CONTAINER"]
        before_outage = read_source_ids()
        subprocess.run(["docker", "stop", docker_name], check=True, capture_output=True, text=True)
        outage_start = time.monotonic()
        outage_deadline = outage_start + 120.0
        proc_samples = []
        cpu_samples = []
        pending_samples = []
        last_proc, last_at = _proc_resource_sample(proc.pid), time.monotonic()
        if last_proc: proc_samples.append(last_proc["rss_bytes"])
        while time.monotonic() < outage_deadline:
            current = _proc_resource_sample(proc.pid)
            now = time.monotonic()
            if current:
                proc_samples.append(current["rss_bytes"])
                if last_proc:
                    elapsed = max(.001, now-last_at)
                    proc_samples_cpu = (current["cpu_seconds"]-last_proc["cpu_seconds"])/elapsed*100
                    if proc_samples_cpu >= 0: cpu_samples.append(proc_samples_cpu)
                last_proc, last_at = current, now
            try:
                outage_metrics = _mqtt_queue_state(sqlite_path)["metrics"]
                inflight_samples.append(outage_metrics["in_flight"])
                pending_samples.append(outage_metrics["pending"])
            except Exception: pass
            time.sleep(min(.75, max(.01, outage_deadline-time.monotonic())))
        outage_seconds = time.monotonic()-outage_start
        outage_end = outage_start + outage_seconds
        offline_sources = read_source_ids()-before_outage
        offline_state = _mqtt_queue_state(sqlite_path)
        offline_ids = set(offline_state["ids"])
        assert outage_seconds >= 119
        assert len(offline_sources) >= 100, f"sampling stopped during broker outage: {len(offline_sources)}"
        assert offline_ids and offline_sources.intersection(offline_ids)
        assert offline_state["metrics"]["pending"] > 0
        assert proc.poll() is None
        proc.kill(); proc.wait(timeout=10); proc = None
        # Abrupt process death must leave queued and formerly leased records intact in WAL/FULL SQLite.
        crashed_state = _mqtt_queue_state(sqlite_path)
        assert offline_ids <= crashed_state["ids"]
        integrity = sqlite3.connect(sqlite_path).execute("PRAGMA quick_check").fetchone()[0]
        assert integrity == "ok"
        # Erase only the disposable broker's persisted sessions while it is stopped. This proves
        # SQLite, not broker session state, is the source of truth after restart.
        broker_data = Path(os.environ["MQTT_DATA_DIR"])
        for persistence_file in broker_data.glob("mosquitto.db*"):
            persistence_file.unlink()
        subprocess.run(["docker", "start", docker_name], check=True, capture_output=True, text=True)
        assert _wait_until(lambda: consumer.connected.is_set(), 20), "consumer did not reconnect after broker restart"
        restart_started = time.monotonic()
        proc = start_gateway()
        # Read only the witness IDs at a low cadence; full queue/audit snapshots here repeatedly
        # scan every SQLite row and can become an artificial bottleneck during recovery.
        recovered = _wait_until(lambda: offline_ids <= _mqtt_acknowledged_ids(sqlite_path, offline_ids),
                                180, interval=1.0)
        if not recovered:
            acked_offline = _mqtt_acknowledged_ids(sqlite_path, offline_ids)
            current_state = _mqtt_queue_state(sqlite_path)
            raise AssertionError("SQLite source-of-truth backlog was not recovered after broker and Gateway restart: "
                f"offline={len(offline_ids)}, acked={len(acked_offline)}, "
                f"queue={current_state['metrics']}, consumer={consumer.metrics}, "
                f"connected={consumer.connected.is_set()}, gateway_exit={proc.poll()}")
        backlog_recovery_seconds = time.monotonic()-restart_started
        assert _wait_until(lambda: len(read_source_ids()) > len(before_outage)+len(offline_sources), 15), (
            "OPC UA polling did not resume after Gateway restart")

        # Stop the source before F so no new snapshot can overtake the deliberate ordering test.
        # The post-outage outbox can be larger than the bounded recovery witness; allow the
        # configured 90-second final drain rather than conflating recovery with shutdown timeout.
        proc.terminate(); proc.wait(timeout=105); proc = None
        graceful_status = json.loads(status_path.read_text())
        assert graceful_status.get("drain_timed_out") is False, graceful_status
        final_gateway_queue = _mqtt_queue_state(sqlite_path)
        assert final_gateway_queue["metrics"]["pending"] == 0

        # Equivalent 20-second backlog-free HTTP comparator: same simulator, machines, sample rate,
        # API/PostgreSQL role, Gateway binary, SQLite audit and stop/drain contract.
        http_sqlite_path = tmp_path / "phase251-http-gateway.sqlite3"
        http_manifest_path = tmp_path / "phase251-http-source-manifest.jsonl"
        http_status_path = tmp_path / "phase251-http-shutdown.json"
        http_config_path = tmp_path / "gateway-http.json"
        http_config = dict(config)
        http_config.update({"transport":"http", "backend_url":ctx["api_url"],
            "sqlite_path":str(http_sqlite_path), "e2e_live_manifest_path":str(http_manifest_path),
            "shutdown_status_path":str(http_status_path), "batch_size":100, "max_concurrency":2,
            "live_flush_interval_seconds":.1})
        http_config_path.write_text(json.dumps(http_config), encoding="utf-8")
        http_config_path.chmod(0o600)
        gateway_env["GATEWAY_TOKEN"] = ctx["token"]
        proc = start_gateway(http_config_path)
        def http_source_ids():
            if not http_manifest_path.is_file(): return set()
            result=set()
            for line in http_manifest_path.read_text().splitlines():
                try: result.add(json.loads(line)["message_id"])
                except (ValueError, KeyError, TypeError): continue
            return result
        assert _wait_until(lambda: len(http_source_ids()) >= 18, 25), "HTTP comparator failed to sample OPC UA"
        assert _wait_until(lambda: len(_mqtt_queue_state(http_sqlite_path)["audit"]["acknowledged_ids"]) >= 12, 25), \
            "HTTP comparator failed to reach healthy backlog-free commits"
        http_steady_start=time.monotonic()
        http_steady_rss,http_steady_cpu,http_steady_inflight=_window_resource_samples(
            proc.pid,http_steady_start,20.0,http_sqlite_path)
        http_steady_end=time.monotonic()
        http_requests=sum(1 for path,stamp in ctx["state"].request_starts
                          if path=="/api/telemetry/ingest/batch" and http_steady_start<=stamp<=http_steady_end)
        proc.terminate(); proc.wait(timeout=30); proc=None
        http_shutdown=json.loads(http_status_path.read_text())
        http_final_queue=_mqtt_queue_state(http_sqlite_path)
        assert http_final_queue["metrics"]["pending"] == http_final_queue["metrics"]["in_flight"] == 0
        assert http_shutdown.get("drain_timed_out") is False
        http_ids=http_source_ids()
        http_telemetry,http_receipts,http_counts=query_db(http_ids)
        assert http_ids == http_telemetry == http_receipts and all(v==1 for v in http_counts.values())
        http_event_rows=_mqtt_audit_rows(http_sqlite_path)
        http_latency=_window_latency_summary(http_event_rows,http_steady_start,http_steady_end,{"acknowledged","duplicate_ack"})
        assert http_latency["count"] > 0 and http_requests > 0

        # F: replay the same ID twice, then publish newer and older timestamps for one machine.
        publisher = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="phase251-test-publisher", protocol=mqtt.MQTTv5)
        publisher.username_pw_set(user, password)
        publisher.tls_set(ca_certs=ca_file); publisher.tls_insecure_set(False)
        connected = threading.Event(); connect_result = []
        publisher.on_connect = lambda _c, _u, _f, reason, _p: (connect_result.append(int(getattr(reason, "value", reason))), connected.set())
        publisher.connect(host, port, keepalive=10, clean_start=True)
        publisher.loop_start()
        assert connected.wait(5) and connect_result[-1] == 0
        duplicate_id = str(uuid4()); batch_a, batch_b = str(uuid4()), str(uuid4())
        now_utc = datetime.now(timezone.utc)
        def envelope(mid, batch_id, timestamp, value):
            payload = {"schema_version":1,"message_id":mid,"tenant_id":identity[0],"factory_id":identity[1],
                "gateway_id":identity[2],"machine_id":MACHINES[0],"timestamp":timestamp.isoformat(),
                "source":"simulation","quality":"GOOD","values":{"temperature_actual":value}}
            return {"schema_version":1,"batch_id":batch_id,"message_id":mid,"telemetry":payload}
        def publish_envelope(body):
            info=publisher.publish(topic_for(*identity,"telemetry"),json.dumps(body),qos=1,retain=False)
            info.wait_for_publish(timeout=5)
            assert info.is_published()
        rejects_before=consumer.metrics["rejected"]
        wrong_identity=envelope(str(uuid4()),str(uuid4()),now_utc,702.0)
        wrong_identity["telemetry"]["tenant_id"]="other-tenant"
        publish_envelope(wrong_identity)
        payload_identity_mismatch_rejected=_wait_until(
            lambda: consumer.metrics["rejected"] > rejects_before, 5)
        assert payload_identity_mismatch_rejected
        duplicate_body=envelope(duplicate_id,batch_a,now_utc,711.0)
        publish_envelope(duplicate_body)
        publish_envelope({**duplicate_body,"batch_id":batch_b})
        older_id,newer_id=str(uuid4()),str(uuid4())
        publish_envelope(envelope(newer_id,str(uuid4()),now_utc+timedelta(seconds=10),733.0))
        publish_envelope(envelope(older_id,str(uuid4()),now_utc-timedelta(seconds=10),699.0))
        publisher.loop_stop(); publisher.disconnect()
        assert _wait_until(lambda: len(query_db({duplicate_id,older_id,newer_id})[0]) == 3, 10)
        dup_rows, dup_receipts, dup_counts=query_db({duplicate_id,older_id,newer_id})
        assert dup_rows == dup_receipts == {duplicate_id,older_id,newer_id}
        assert dup_counts[duplicate_id] == dup_counts[older_id] == dup_counts[newer_id] == 1
        with ctx["AdminSession"]() as db:
            snapshot=db.get(MachineLatestValue,(identity[0],MACHINES[0]))
        assert snapshot and str(snapshot.message_id) == newer_id

        # H: real Mosquitto ACLs reject cross-scope writes and retained telemetry; certificate and
        # password failures are tested against this same broker, not an in-memory fake.
        acl_results = _mqtt_acl_security_probe(host, port, ca_file, user, password,
        consumer_user, consumer_password, tmp_path)
        assert acl_results["cross_tenant_publish_denied"] is True
        assert acl_results["cross_tenant_subscribe_denied"] is True
        assert acl_results["retained_publish_denied"] is True
        assert acl_results["retained_ack_publish_denied"] is True
        assert acl_results["invalid_credentials_rejected"] is True
        assert acl_results["invalid_tls_ca_rejected"] is True
        assert acl_results["gateway_ack_publish_denied"] is True
        assert consumer.metrics["rejected"] >= 1

        # Final reconciliation uses the actual OPC UA manifest, SQLite audit/outbox, app ACKs and PG rows.
        gateway_ids=set(final_gateway_queue["audit"]["generated_ids"])
        source_ids=read_source_ids()
        acked_ids=set(final_gateway_queue["audit"]["acknowledged_ids"])
        telemetry_rows,receipt_rows,counts=query_db(gateway_ids)
        event_rows=_mqtt_audit_rows(sqlite_path)
        event_ids={row[0] for row in event_rows}
        def valid_ack_preceded_deletion(message_id):
            events=[row[0] for row in event_rows if row[1] == message_id]
            return ("mqtt_application_ack_received" in events and "sqlite_ack_commit_complete" in events
                    and events.index("mqtt_application_ack_received") < events.index("sqlite_ack_commit_complete"))
        assert source_ids <= gateway_ids
        assert gateway_ids <= acked_ids and gateway_ids == telemetry_rows == receipt_rows
        source_times={}; ack_times={}; transport_ms=[]; app_ack_ms=[]
        for event,mid,_recorded,mono,duration,_remote in event_rows:
            if event=="source_read": source_times.setdefault(mid,mono)
            if event=="mqtt_application_ack_received": ack_times.setdefault(mid,mono)
            if event=="mqtt_broker_puback" and isinstance(duration,(int,float)): transport_ms.append(float(duration))
            if event=="mqtt_application_ack_received":
                # Source-to-application-ACK uses the Gateway's monotonic clock and avoids host clock assumptions.
                pass
        source_to_ack=[(ack_times[mid]-source_times[mid])/1_000_000 for mid in source_ids
                       if mid in ack_times and mid in source_times and ack_times[mid]>=source_times[mid]]
        latency_populations={"backlog_free_source_to_application_ack_ms":[],
            "recovery_period_new_source_to_application_ack_ms":[],
            "offline_origin_recovery_to_application_ack_ms":[],
            "pre_outage_origin_recovery_to_application_ack_ms":[]}
        for mid in source_ids:
            if mid not in source_times or mid not in ack_times or ack_times[mid] < source_times[mid]: continue
            source_seconds=source_times[mid]/1_000_000_000
            ack_seconds=ack_times[mid]/1_000_000_000
            value=(ack_times[mid]-source_times[mid])/1_000_000
            if source_seconds < outage_start and ack_seconds < outage_start:
                latency_populations["backlog_free_source_to_application_ack_ms"].append(value)
            elif source_seconds < outage_start and ack_seconds >= outage_end:
                latency_populations["pre_outage_origin_recovery_to_application_ack_ms"].append(value)
            elif outage_start <= source_seconds <= outage_end:
                latency_populations["offline_origin_recovery_to_application_ack_ms"].append(value)
            elif source_seconds > outage_end:
                latency_populations["recovery_period_new_source_to_application_ack_ms"].append(value)
        latency_population_summaries={name:{"count":len(values),"p50":_percentile(values,.5),
            "p95":_percentile(values,.95),"max":max(values,default=None)}
            for name,values in latency_populations.items()}
        source_machines={}
        for line in manifest_path.read_text().splitlines():
            try:
                item=json.loads(line); source_machines[item["message_id"]]=item["machine_id"]
            except (ValueError,KeyError,TypeError): continue
        machine_samples={}
        for mid,mono in source_times.items():
            machine=source_machines.get(mid)
            if machine: machine_samples.setdefault(machine,[]).append(mono)
        sample_intervals_ms=[]
        for observations in machine_samples.values():
            ordered=sorted(observations)
            sample_intervals_ms.extend((right-left)/1_000_000 for left,right in zip(ordered,ordered[1:]) if right>=left)
        sampling_cadence={"configured_poll_interval_seconds":.2,"machine_count":len(machine_samples),
            "sample_count":len(sample_intervals_ms)+len(machine_samples),
            "inter_sample_interval_ms":_summary(sample_intervals_ms)}
        proc_samples_final=[]
        if proc_samples: proc_samples_final=proc_samples
        cpu_values=cpu_samples
        publish_events=sum(1 for row in event_rows if row[0]=="mqtt_publish_started")
        elapsed_total=max(1.0,time.monotonic()-outage_start)
        retry_count=sum(1 for row in event_rows if row[0]=="retry")
        peak_sessions=peak_runtime_sessions[0]
        mqtt_steady_latency=_window_latency_summary(event_rows,mqtt_steady_start,mqtt_steady_end,
            {"mqtt_application_ack_received"})
        mqtt_steady_duration=max(.001,mqtt_steady_end-mqtt_steady_start)
        mqtt_steady_publishes=sum(1 for event,mid,_r,mono,_d,_remote in event_rows
            if event=="mqtt_publish_started" and mqtt_steady_start*1e9<=mono<=mqtt_steady_end*1e9)
        mqtt_steady_retries=sum(1 for event,mid,_r,mono,_d,_remote in event_rows
            if event=="retry" and mqtt_steady_start*1e9<=mono<=mqtt_steady_end*1e9)
        assert mqtt_steady_latency["count"] > 0 and mqtt_steady_publishes > 0
        http_steady_duration=max(.001,http_steady_end-http_steady_start)
        http_steady_retries=sum(1 for event,mid,_r,mono,_d,_remote in http_event_rows
            if event=="retry" and http_steady_start*1e9<=mono<=http_steady_end*1e9)
        comparison={"equivalent_workload":{"machine_count":len(MACHINES),"poll_interval_seconds":.2,
            "steady_state_window_seconds":{"mqtt":round(mqtt_steady_duration,3),"http":round(http_steady_duration,3)},
            "same_opcua_simulator":True,"same_api_postgresql_pool":True,
            "same_gateway_build_and_sqlite_audit":True},
            "mqtt":{"source_to_application_ack_ms":mqtt_steady_latency,
                "publish_messages_per_second":round(mqtt_steady_publishes/mqtt_steady_duration,3),
                "publish_message_count":mqtt_steady_publishes,"retry_events":mqtt_steady_retries,
                "cpu_percent":_summary(mqtt_steady_cpu),"rss_bytes":_summary(mqtt_steady_rss),
                "max_sqlite_inflight":max(mqtt_steady_inflight,default=None)},
            "http":{"source_to_http_ack_ms":http_latency,
                "http_requests_per_second":round(http_requests/http_steady_duration,3),
                "http_request_count":http_requests,"retry_events":http_steady_retries,
                "cpu_percent":_summary(http_steady_cpu),"rss_bytes":_summary(http_steady_rss),
                "max_sqlite_inflight":max(http_steady_inflight,default=None)},
            "conclusion":"descriptive equivalent steady-state measurements only; no transport speed winner asserted"}
        report={"independent_source_count":len(source_ids),"durable_enqueue_count":len(gateway_ids),
            "attempted_count":len({row[1] for row in event_rows if row[0]=="mqtt_publish_started"}),
            "application_ack_count":len(acked_ids),"telemetry_count":len(telemetry_rows),
            "receipt_count":len(receipt_rows),"missing_ids":len(gateway_ids-telemetry_rows),
            "unknown_ids":len(telemetry_rows-gateway_ids),
            "duplicate_telemetry_rows":sum(1 for count in counts.values() if count != 1),
            "queue_pending_end":final_gateway_queue["metrics"]["pending"],
            "queue_inflight_end":final_gateway_queue["metrics"]["in_flight"],
            "sqlite_integrity":integrity,"outage_sampling_continued":len(offline_sources)>=100,
            "broker_restart_reconnected":consumer.connected.is_set(),
            "broker_session_loss_recovered":offline_ids <= acked_ids,
            "same_file_gateway_restart_recovered":offline_ids <= acked_ids,
            "puback_without_commit_kept_sqlite_pending":d_puback_without_commit_pending,
            "commit_without_application_ack_kept_sqlite_pending":e_commit_without_app_ack_pending,
            "same_id_retry_after_withheld_ack":event_count("mqtt_publish_started",e_id)>=2,
            "delete_only_after_valid_application_ack":(d_puback_without_commit_pending
                and e_commit_without_app_ack_pending and valid_ack_preceded_deletion(d_id)
                and valid_ack_preceded_deletion(e_id)),
            "duplicate_delivery_idempotent":dup_counts.get(duplicate_id)==1,
            "out_of_order_kept_latest_snapshot":str(snapshot.message_id)==newer_id,
            "security_acl_passed":all(acl_results.values()),
            "payload_identity_mismatch_rejected":payload_identity_mismatch_rejected,
            "invalid_credentials_rejected":acl_results["invalid_credentials_rejected"],
            "invalid_tls_ca_rejected":acl_results["invalid_tls_ca_rejected"],
            "forged_ack_rejected":d_forged_ack_left_pending,"graceful_shutdown":graceful_status.get("drain_timed_out") is False,
            "connection_budget":{"role_limit":4,"api_pool_size":3,"max_overflow":0,
                "reserved_connections":1,"planned_total_with_reserve":4,
                "peak_runtime_sessions":peak_sessions},
            "outage_seconds":round(outage_seconds,3),
            "offline_source_count":len(offline_sources),"offline_queue_peak":max(pending_samples,default=0),
            "backlog_recovery_seconds":round(backlog_recovery_seconds,3),
            "latency_populations_ms":latency_population_summaries,
            "sampling_cadence":sampling_cadence,
            "equivalent_steady_state_comparison":comparison,
            "consumer_metrics":consumer.metrics,"acl_results":acl_results,
            "measurements":{"source_to_application_ack_ms":{"count":len(source_to_ack),
                "p50":_percentile(source_to_ack,.5),"p95":_percentile(source_to_ack,.95),
                "max":max(source_to_ack,default=None)},
                "mqtt_transport_latency_ms":{"count":len(transport_ms),"p50":_percentile(transport_ms,.5),
                    "p95":_percentile(transport_ms,.95),"max":max(transport_ms,default=None)},
                "gateway_cpu_percent":{"count":len(cpu_values),"p50":_percentile(cpu_values,.5),
                    "p95":_percentile(cpu_values,.95),"max":max(cpu_values,default=None)},
                "gateway_rss_bytes":{"count":len(proc_samples_final),"p50":_percentile(proc_samples_final,.5),
                    "p95":_percentile(proc_samples_final,.95),"max":max(proc_samples_final,default=None)},
                "publish_frequency_per_second":{"count":1,"p50":round(publish_events/elapsed_total,3),
                    "p95":round(publish_events/elapsed_total,3),"max":round(publish_events/elapsed_total,3)},
                "retry_count":{"count":1,"p50":retry_count,"p95":retry_count,"max":retry_count},
                "max_inflight":{"count":len(inflight_samples),"p50":_percentile(inflight_samples,.5),
                    "p95":_percentile(inflight_samples,.95),"max":max(inflight_samples,default=None)}}}
        failures=evaluate_mqtt_acceptance(report)
        assert failures == [], {"failures":failures,"report":report}
        print("::notice title=Phase 2.5.1 MQTT PostgreSQL E2E::"+json.dumps(report,sort_keys=True,separators=(",",":")))
    finally:
        watcher_stop.set(); watcher.join(timeout=5)
        if proc is not None and proc.poll() is None:
            proc.kill(); proc.wait(timeout=10)
        control["persist_release"].set(); control["ack_release"].set()
        consumer.close(drain_timeout=5)
        sim_stop.set(); sim_thread.join(timeout=10)
        if sim_error: raise AssertionError(f"OPC UA simulator failed: {sim_error}")
