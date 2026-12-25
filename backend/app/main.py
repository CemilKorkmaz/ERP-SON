"""Small, auditable cloud API for telemetry, history and live updates.

SQLite is the local default; set DATABASE_URL to PostgreSQL for deployments.
This service is monitoring-only: it exposes no PLC write/control API.
"""
from __future__ import annotations

import json
import os
import re
import asyncio
import hashlib
import hmac
import contextvars
import logging
import threading
import time
from contextlib import asynccontextmanager, contextmanager, nullcontext
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select, text, tuple_, event, func, bindparam
from sqlalchemy.exc import IntegrityError, TimeoutError as SQLAlchemyTimeoutError

from .database import (Base, SessionLocal, engine, POOL_SIZE, MAX_OVERFLOW,
    POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)
from . import database_diagnostics as db_diagnostics
from .auth import UserContext, current_user, user_from_token, websocket_user
from .supabase_keys import supabase_admin_key
from .models import (AlarmAcknowledgement, AlarmEvent, AuditLog, Factory, FactoryAccess,
                     Gateway, Machine, MachineLatestValue, Permission, Profile, Role,
                     Telemetry, TelemetryIngestionReceipt, Tenant, TenantMembership, utcnow,
                     GatewayHealth, ProductionLine, PlcDevice, Tag, TagMapping, MaintenanceOrder, ProductionOrder)

_ingest_sql_stats: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar("ingest_sql_stats", default=None)
_ingest_logger = logging.getLogger("erp.telemetry.ingestion")
_BENCHMARK_RUN_ID_RE = re.compile(r"^[0-9a-f]{12}$")
_benchmark_run_lock = threading.Lock()
_benchmark_run_counts: dict[str, dict[str, int]] = {}
_INGESTION_STAGES = {"gateway_authorization", "auth_pool_checkout", "auth_connection_open", "auth_pre_ping",
    "auth_query", "auth_transaction_rollback", "auth_connection_return", "pool_checkout", "scope_validation", "machine_lookup",
    "receipt_lookup", "advisory_lock", "snapshot_lock", "telemetry_insert", "receipt_insert",
    "snapshot_upsert", "transaction_commit", "post_commit_fanout", "batch_persistence"}
_SAFE_EXCEPTION_CLASSES = {"IntegrityError", "OperationalError", "ProgrammingError", "DatabaseError",
    "TimeoutError", "PoolTimeout", "ConnectionError", "ConnectionResetError", "InterfaceError",
    "DataError", "SerializationFailure", "DeadlockDetected", "LockNotAvailable"}
MQTT_EVIDENCE_MAX_IDS = 1000


def _sqlstate_from_exception(exc: BaseException) -> str | None:
    seen: set[int] = set()
    current: BaseException | None = exc
    for _ in range(6):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        original = getattr(current, "orig", None)
        for candidate in (current, original, getattr(original, "diag", None)):
            if candidate is None:
                continue
            value = getattr(candidate, "sqlstate", None) or getattr(candidate, "pgcode", None)
            if isinstance(value, str):
                value = value.upper()
                if len(value) == 5 and value.isalnum():
                    return value
        current = original if isinstance(original, BaseException) else current.__cause__ or current.__context__
    return None


def classify_ingestion_error(exc: BaseException) -> tuple[str, str | None]:
    classification = db_diagnostics.classify_exception(exc)
    return classification["error_category"], classification["sqlstate"]


def record_ingestion_failure(exc: BaseException, stage: str, started_at: float,
                             run_id: str | None = None) -> dict[str, Any]:
    category, sqlstate = classify_ingestion_error(exc)
    safe_stage = stage if stage in _INGESTION_STAGES else "batch_persistence"
    class_name = type(exc).__name__
    details = db_diagnostics.classify_exception(exc)
    diagnostic = {"event": "telemetry_ingestion_failure", "stage": safe_stage,
        "category": category, "sqlstate": sqlstate,
        "exception_class": class_name if class_name in _SAFE_EXCEPTION_CLASSES else "Other",
        "driver_exception_class": details["driver_exception_class"],
        "failure_subtype": details["failure_subtype"],
        "connection_invalidated": details["connection_invalidated"],
        "retryable": details["retryable"],
        "duration_ms": round(max(0.0, (time.perf_counter() - started_at) * 1000), 3)}
    if isinstance(run_id, str) and _BENCHMARK_RUN_ID_RE.fullmatch(run_id):
        diagnostic["benchmark_run_id"] = run_id
    _ingest_logger.error(json.dumps(diagnostic, sort_keys=True, separators=(",", ":")))
    if not db_diagnostics.failure_already_recorded(exc):
        db_diagnostics.record_failure(safe_stage, exc, diagnostic["duration_ms"])
    return {"error_category": category, "failure_stage": safe_stage, "sqlstate": sqlstate,
        "exception_class": details["exception_class"], "driver_exception_class": details["driver_exception_class"],
        "failure_subtype": details["failure_subtype"],
        "connection_invalidated": details["connection_invalidated"], "retryable": details["retryable"]}


def _benchmark_run_enter(run_id: str | None) -> str | None:
    if APP_ENV != "cloud_test" or not isinstance(run_id, str) or not _BENCHMARK_RUN_ID_RE.fullmatch(run_id):
        return None
    with _benchmark_run_lock:
        counts = _benchmark_run_counts.setdefault(run_id, {"started": 0, "completed": 0, "active": 0})
        counts["started"] += 1
        counts["active"] += 1
    return run_id


def _benchmark_run_leave(run_id: str | None) -> None:
    if run_id is None:
        return
    with _benchmark_run_lock:
        counts = _benchmark_run_counts.get(run_id)
        if counts is not None:
            counts["completed"] += 1
            counts["active"] = max(0, counts["active"] - 1)


def benchmark_run_status(run_id: str) -> dict[str, int]:
    with _benchmark_run_lock:
        counts = _benchmark_run_counts.get(run_id, {"started": 0, "completed": 0, "active": 0})
        return dict(counts)


@event.listens_for(engine, "before_cursor_execute")
def _measure_ingest_sql_start(_conn, _cursor, _statement, _parameters, context, executemany):
    stats = _ingest_sql_stats.get()
    if stats is not None:
        stats["sql_statements"] += 1
        phase = stats.get("sql_phase", "ingestion")
        stats[f"{phase}_sql_statements"] = stats.get(f"{phase}_sql_statements", 0) + 1
        if executemany: stats["executemany_calls"] += 1
    context._erp_ingest_sql_start = time.perf_counter()
    artificial_ms = float(os.getenv("ERPSON_TEST_DB_RTT_MS", "0"))
    if artificial_ms and os.getenv("APP_ENV", "local").lower() == "benchmark":
        time.sleep(artificial_ms / 1000)

@event.listens_for(engine, "after_cursor_execute")
def _measure_ingest_sql_end(_conn, _cursor, _statement, _parameters, context, _executemany):
    stats = _ingest_sql_stats.get()
    start = getattr(context, "_erp_ingest_sql_start", None)
    if stats is not None and start is not None:
        stats["db_execute_ms"] += (time.perf_counter() - start) * 1000

class TelemetryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[1] = 1
    message_id: UUID
    tenant_id: str = Field(min_length=1, max_length=100)
    factory_id: str = Field(min_length=1, max_length=100)
    gateway_id: str = Field(min_length=1, max_length=100)
    machine_id: str = Field(min_length=1, max_length=100)
    timestamp: datetime
    gateway_received_at: datetime | None = None
    source: Literal["simulation", "opcua", "unknown"]
    values: dict[str, Any]
    quality: Literal["GOOD", "UNCERTAIN", "BAD"] = "GOOD"

    @field_validator("timestamp", "gateway_received_at")
    @classmethod
    def timestamps_are_utc_aware(cls, value: datetime | None) -> datetime | None:
        if value is None: return value
        if value.utcoffset() is None: raise ValueError("timestamp must include a timezone")
        return value.astimezone(timezone.utc)

# Optional display scope. This never changes write permissions or stored history.
def _pilot_display():
    raw = os.getenv("ERPSON_PILOT_DISPLAY")
    if not raw:
        return None
    tenant, factory, ids = json.loads(raw)
    if not (isinstance(ids, list) and ids and all(isinstance(v, str) and v for v in [tenant, factory, *ids])):
        raise RuntimeError("Invalid pilot display scope")
    return tenant, factory, frozenset(ids)


_pilot = _pilot_display()


# This retired synthetic unit belongs to the second factory of the pilot tenant.
_RETIRED_DEMO = "35490944-d755-4f84-a40c-4c5e337a870d"


def _display_query(query, model):
    if not _pilot:
        return query
    tenant, factory, ids = _pilot
    return query.where((model.tenant_id != tenant) | ((model.machine_id.is_(None) | (model.machine_id != _RETIRED_DEMO)) &
        ((model.factory_id != factory) | model.machine_id.in_(ids))))


def _display_sample(row):
    if _pilot and row.get("tenant_id") == _pilot[0] and row.get("machine_id") == _RETIRED_DEMO:
        return False
    return (not _pilot or row.get("tenant_id") != _pilot[0] or row.get("factory_id") != _pilot[1]
            or row.get("machine_id") in _pilot[2])


class Hub:
    """Bounded best-effort UI fanout; database ACK never waits on browser socket writes."""
    def __init__(self) -> None:
        self.clients: dict[WebSocket, UserContext] = {}
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=2048)
        self.dropped_events = 0
        self.worker: asyncio.Task | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
    def start(self) -> None:
        loop = asyncio.get_running_loop()
        if self.loop is not loop:
            # TestClient and embedded callers may create/close a loop per request. Production
            # normally has one lifespan loop; never reuse an asyncio.Queue across loop owners.
            self.worker = None
            self.queue = asyncio.Queue(maxsize=2048)
            self.clients.clear()
            self.loop = loop
        if self.worker is None or self.worker.done(): self.worker = asyncio.create_task(self._dispatch())
    async def stop(self) -> None:
        if self.worker:
            self.worker.cancel()
            try: await self.worker
            except asyncio.CancelledError: pass
            self.worker = None
    async def connect(self, ws: WebSocket, user: UserContext, *, accepted: bool = False) -> None:
        if not accepted:
            await ws.accept()
        if len(self.clients) >= 200:
            await ws.close(code=1013, reason="WebSocket client limit reached")
            return
        self.clients[ws] = user
    def disconnect(self, ws: WebSocket) -> None:
        self.clients.pop(ws, None)
    async def publish(self, payload: dict[str, Any]) -> None:
        self.start()
        try: self.queue.put_nowait(payload)
        except asyncio.QueueFull: self.dropped_events += 1
    async def _dispatch(self) -> None:
        while True:
            payload = await self.queue.get()
            data = payload.get("data", {})
            clients = []
            for ws, user in tuple(self.clients.items()):
                if isinstance(data, list):
                    scoped = [item for item in data if _display_sample(item) and user.can_access_factory(item.get("tenant_id", ""), item.get("factory_id", ""))]
                    if scoped: clients.append((ws, {**payload, "data": scoped}))
                elif _display_sample(data) and user.can_access_factory(data.get("tenant_id", ""), data.get("factory_id", "")):
                    clients.append((ws, payload))
            async def send(ws: WebSocket, message: dict[str, Any]):
                await asyncio.wait_for(ws.send_json(message), timeout=1.0)
            outcomes = await asyncio.gather(*(send(ws, message) for ws, message in clients), return_exceptions=True)
            for (ws, _), outcome in zip(clients, outcomes):
                if isinstance(outcome, BaseException): self.disconnect(ws)
            self.queue.task_done()

hub = Hub()
def _mqtt_gateway_config() -> tuple[dict[str, Any], dict[str, str]]:
    """Load a deployment allowlist and per-Gateway ACK keys; only local demo has fixtures."""
    app_env = os.getenv("APP_ENV", "local").lower()
    if app_env in {"local", "demo", "test"}:
        default_identity = "demo-tenant/demo-factory/demo-gateway"
        allowed_default = {default_identity: "local-demo"}
        secret_default = {default_identity: "local-demo-only-mqtt-ack-key-change-before-deployment"}
    else:
        allowed_default, secret_default = {}, {}
    try:
        allowed = json.loads(os.getenv("AUTHORIZED_GATEWAYS") or json.dumps(allowed_default))
        secrets = json.loads(os.getenv("MQTT_ACK_SECRETS") or json.dumps(secret_default))
    except json.JSONDecodeError as exc:
        raise RuntimeError("MQTT Gateway allowlist and ACK secrets must be valid JSON objects") from exc
    if not isinstance(allowed, dict) or not isinstance(secrets, dict):
        raise RuntimeError("MQTT Gateway allowlist and ACK secrets must be JSON objects")
    return allowed, secrets


mqtt_ingestion_consumer = None


@contextmanager
def _mqtt_ingestion_diagnostics_context():
    """Collect canonical batch transaction timings for the protected MQTT evidence route."""
    stats: dict[str, Any] = {
        "sql_statements": 0, "authentication_sql_statements": 0,
        "ingestion_sql_statements": 0, "executemany_calls": 0, "db_execute_ms": 0.0,
        "db_transaction_ms": 0.0, "authentication_ms": 0.0, "pool_acquisition_ms": 0.0,
        "transaction_execution_ms": 0.0, "commit_ms": 0.0, "advisory_lock_wait_ms": 0.0,
        "advisory_lock_query_ms": 0.0, "advisory_lock_round_trip_ms": 0.0,
        "snapshot_lock_wait_ms": 0.0, "transaction_started": False,
        "commit_observed": False, "sql_phase": "ingestion",
    }
    token = _ingest_sql_stats.set(stats)
    try:
        yield stats
    finally:
        _ingest_sql_stats.reset(token)


def _mqtt_ingestion_worker_count() -> int:
    max_workers = min(2, max(1, POOL_SIZE - 1))
    raw = os.getenv("MQTT_INGESTION_WORKERS", str(max_workers))
    try:
        count = int(raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("MQTT_INGESTION_WORKERS must fit the reserved API database pool budget") from exc
    if not 1 <= count <= max_workers:
        raise RuntimeError("MQTT_INGESTION_WORKERS must fit the reserved API database pool budget")
    return count

def ensure_local_demo_seed() -> None:
    """Seed two isolated demo tenants and the simulator registry only in local mode."""
    if APP_ENV not in {"local", "demo", "test"}: return
    tenants = [
        ("demo-tenant", "Alüminyum Demo A.Ş.", "demo-factory", "İstanbul Demo Tesisi", "demo-gateway", "demo-plc-device",
         [("furnace-melt-01","Eritme Fırını 01","aluminum_melting_furnace"),("furnace-hold-01","Bekletme Fırını 01","holding_furnace"),("furnace-homo-01","Homojenizasyon Fırını 01","homogenization_furnace")]),
        ("other-demo-tenant", "İkinci Demo Müşteri Ltd.", "other-demo-factory", "İkinci Demo Tesisi", "other-demo-gateway", "other-demo-plc",
         [("other-furnace-01","İkinci Müşteri Demo Fırını","aluminum_melting_furnace")]),
    ]
    with SessionLocal() as db:
        for tenant_id, tenant_name, factory_id, factory_name, gateway_id, plc_id, machine_rows in tenants:
            tenant=db.get(Tenant,tenant_id)
            if not tenant: db.add(Tenant(id=tenant_id,name=tenant_name,slug=tenant_id))
            if not db.get(Factory,factory_id): db.add(Factory(id=factory_id,tenant_id=tenant_id,name=factory_name,timezone="Europe/Istanbul"))
            db.flush()
            if not db.get(Gateway,gateway_id):
                db.add(Gateway(id=gateway_id,tenant_id=tenant_id,factory_id=factory_id,name="Local Demo Gateway",
                    credential_hash=hashlib.sha256(GATEWAY_TOKEN.encode()).hexdigest(),software_version="0.1.0"))
            if not db.get(PlcDevice,plc_id):
                db.add(PlcDevice(id=plc_id,tenant_id=tenant_id,factory_id=factory_id,gateway_id=gateway_id,
                    name="OPC UA Simulator PLC",protocol="opcua",endpoint="opc.tcp://127.0.0.1:4840/freeopcua/server/",is_read_only=True))
            db.flush()
            for machine_id,name,machine_type in machine_rows:
                if not db.get(Machine,machine_id):
                    db.add(Machine(id=machine_id,tenant_id=tenant_id,factory_id=factory_id,gateway_id=gateway_id,
                        plc_device_id=plc_id,name=name,machine_type=machine_type,is_active=True))
            for code,title in (("tenant_admin","Müşteri Yöneticisi"),("viewer","İzleyici"),("operator","Operatör"),("automation_engineer","Otomasyon Mühendisi")):
                if not db.scalar(select(Role).where(Role.tenant_id==tenant_id,Role.code==code)):
                    db.add(Role(tenant_id=tenant_id,code=code,name=title,is_system=True))
        db.flush()
        demo_accounts = [
            ("demo-user-viewer", "demo-tenant", "demo-factory", "viewer", "Demo İzleyici"),
            ("demo-user-operator", "demo-tenant", "demo-factory", "operator", "Demo Operatör"),
            ("demo-user-admin", "demo-tenant", "demo-factory", "tenant_admin", "Demo Yönetici"),
            ("other-demo-user", "other-demo-tenant", "other-demo-factory", "viewer", "İkinci Demo İzleyici"),
        ]
        for user_id, tenant_id, factory_id, role_code, display_name in demo_accounts:
            if not db.get(Profile, user_id):
                db.add(Profile(id=user_id, display_name=display_name, is_active=True))
            role=db.scalar(select(Role).where(Role.tenant_id==tenant_id,Role.code==role_code))
            if not db.get(TenantMembership,(tenant_id,user_id)):
                db.add(TenantMembership(tenant_id=tenant_id,user_id=user_id,role_id=role.id,status="active"))
                db.flush()
            if not db.get(FactoryAccess,(tenant_id,factory_id,user_id)):
                db.add(FactoryAccess(tenant_id=tenant_id,factory_id=factory_id,user_id=user_id,role_id=role.id))
        db.commit()

@asynccontextmanager
async def lifespan(_app):
    global mqtt_ingestion_consumer
    ensure_local_demo_seed()
    hub.start()
    consumer_enabled = os.getenv("MQTT_INGESTION_ENABLED", "false").lower() == "true"
    if consumer_enabled:
        from .mqtt_ingestion import MqttIngestionConsumer
        from .mqtt_test_faults import MqttTestFaults
        mqtt_test_faults = MqttTestFaults.from_environment()
        allowed, ack_secrets = _mqtt_gateway_config()
        loop = asyncio.get_running_loop()
        def committed_to_ui(payload, created):
            if created and not loop.is_closed():
                asyncio.run_coroutine_threadsafe(
                    hub.publish({"type": "telemetry", "data": payload.model_dump(mode="json")}), loop)
        mqtt_ingestion_consumer = MqttIngestionConsumer(persist=persist_sync, persist_batch=persist_batch_sync,
            telemetry_model=TelemetryIn, allowed_gateways=allowed, ack_secrets=ack_secrets,
            host=os.getenv("MQTT_HOST", "127.0.0.1"), port=int(os.getenv("MQTT_PORT", "1883")),
            username=os.getenv("MQTT_USERNAME"), password=os.getenv("MQTT_PASSWORD"),
            tls_ca_file=os.getenv("MQTT_TLS_CA"), tls_cert_file=os.getenv("MQTT_TLS_CERT"),
            tls_key_file=os.getenv("MQTT_TLS_KEY"), app_env=os.getenv("APP_ENV", "local"),
            worker_count=_mqtt_ingestion_worker_count(),
            on_committed=committed_to_ui,
            before_persist=(mqtt_test_faults.before_persist if mqtt_test_faults else None),
            before_ack_publish=(mqtt_test_faults.before_ack_publish if mqtt_test_faults else None),
            persist_metrics_context=_mqtt_ingestion_diagnostics_context)
        if mqtt_test_faults:
            def publish_forged_ack(message_id: str, batch_id: str) -> bool:
                from mqtt_protocol import make_application_ack, topic_for
                identity_key = next(iter(allowed), "")
                identity = tuple(identity_key.split("/"))
                if len(identity) != 3:
                    return False
                ack = make_application_ack(secret="phase252-intentionally-invalid-forged-ack-key",
                    identity=identity, message_id=message_id, batch_id=batch_id, duplicate=False)
                info = mqtt_ingestion_consumer.client.publish(
                    topic_for(*identity, "ingestion-ack"),
                    json.dumps(ack, separators=(",", ":"), allow_nan=False), qos=1, retain=False)
                if info.rc != 0:
                    return False
                info.wait_for_publish(timeout=5)
                return bool(info.is_published())
            mqtt_test_faults.set_forged_ack_publisher(publish_forged_ack)
        mqtt_ingestion_consumer.start()
    try: yield
    finally:
        await hub.stop()
        if mqtt_ingestion_consumer:
            mqtt_ingestion_consumer.close()
            mqtt_ingestion_consumer = None
        # Dispose idle QueuePool connections at graceful shutdown so session-mode pooler
        # backends are released rather than retained by a stopped API process.
        engine.dispose()
        db_diagnostics.write_pool_summary(engine, POOL_SIZE, MAX_OVERFLOW,
            POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)

app = FastAPI(title="Industrial ERP Telemetry API", version="0.1.0",
              description="Monitoring API; physical PLC writes are intentionally unsupported.", lifespan=lifespan)


@app.middleware("http")
async def telemetry_batch_receive_stamp(request: Request, call_next):
    if (request.url.path == "/api/telemetry/ingest/batch"
            and _BENCHMARK_RUN_ID_RE.fullmatch(request.headers.get("x-benchmark-run-id", ""))):
        request.state.telemetry_batch_received_at_utc = datetime.now(timezone.utc).isoformat()
    return await call_next(request)


APP_ENV = os.getenv("APP_ENV", "local").lower()
_latency_raw = os.getenv("ERPSON_TEST_DB_RTT_MS", "0")
try: _test_db_rtt_ms = float(_latency_raw)
except ValueError as exc: raise RuntimeError("ERPSON_TEST_DB_RTT_MS must be numeric") from exc
if _test_db_rtt_ms < 0 or _test_db_rtt_ms > 250:
    raise RuntimeError("ERPSON_TEST_DB_RTT_MS must be between 0 and 250")
if _test_db_rtt_ms and APP_ENV != "benchmark":
    raise RuntimeError("Artificial DB latency is permitted only with APP_ENV=benchmark")
GATEWAY_TOKEN = os.getenv("GATEWAY_TOKEN", "demo-gateway-token")
try:
    _gateway_allowlist = json.dumps({"demo-tenant/demo-factory/demo-gateway": GATEWAY_TOKEN})
    AUTHORIZED_GATEWAYS = json.loads(os.getenv("AUTHORIZED_GATEWAYS", _gateway_allowlist)) if APP_ENV in {"local", "demo", "test"} else {}
except json.JSONDecodeError as exc:
    raise RuntimeError("AUTHORIZED_GATEWAYS must be a JSON object") from exc

async def authorize_gateway_identity(tenant_id: str, factory_id: str, gateway_id: str, token: str | None,
                                     *, on_authorized=None) -> bool:
    if not token:
        db_diagnostics.emit_event("gateway_authorization", {"failure_stage": "gateway_authorization", "outcome": "missing_token"})
        return False
    identity = f"{tenant_id}/{factory_id}/{gateway_id}"
    if APP_ENV in {"local", "demo", "test"}:
        authorized = hmac.compare_digest(str(AUTHORIZED_GATEWAYS.get(identity, "")), token)
        db_diagnostics.emit_event("gateway_authorization", {"failure_stage": "gateway_authorization",
            "outcome": "authorized" if authorized else "invalid_credentials"})
        return authorized
    token_hash = hashlib.sha256(token.encode()).hexdigest()

    def annotate_and_record(exc: BaseException, failure_stage: str, elapsed_ms: float) -> None:
        db_diagnostics.record_failure(failure_stage, exc, elapsed_ms)
        try:
            setattr(exc, "_erp_db_diagnostic_recorded", True)
            setattr(exc, "_erp_db_failure_stage", failure_stage)
        except Exception:
            pass

    def lookup() -> bool:
        db = SessionLocal()
        active_failure: BaseException | None = None
        try:
            before = db_diagnostics.counter_snapshot()
            checkout_started = time.perf_counter()
            try:
                with db_diagnostics.stage("auth_pool_checkout"):
                    db.connection()
            except Exception as exc:
                after = db_diagnostics.counter_snapshot()
                stage_name = "auth_pool_checkout"
                if after.get("invalidated_connection_count", 0) > before.get("invalidated_connection_count", 0):
                    stage_name = "auth_pre_ping"
                elif after.get("connection_attempt_count", 0) > before.get("connection_attempt_count", 0):
                    stage_name = "auth_connection_open"
                checkout_elapsed_ms = (time.perf_counter() - checkout_started) * 1000
                db_diagnostics.record_timing("checkout_wait_ms", "auth_pool_checkout", checkout_elapsed_ms)
                if stage_name == "auth_connection_open":
                    db_diagnostics.record_timing("connection_establishment_ms", stage_name, checkout_elapsed_ms)
                annotate_and_record(exc, stage_name, checkout_elapsed_ms)
                raise
            db_diagnostics.record_timing("checkout_wait_ms", "auth_pool_checkout",
                (time.perf_counter() - checkout_started) * 1000)
            after_checkout = db_diagnostics.counter_snapshot()
            if after_checkout.get("invalidated_connection_count", 0) > before.get("invalidated_connection_count", 0):
                db_diagnostics.emit_event("database_connection_recovered", {
                    "failure_stage": "auth_pre_ping", "failure_subtype": "stale_connection_recovered",
                    "connection_invalidated": True, "outcome": "recovered"})

            query_started = time.perf_counter()
            try:
                with db_diagnostics.stage("auth_query"):
                    if on_authorized is not None and db.bind.dialect.name == "postgresql":
                        # Apply only in this ingestion transaction. A lost client
                        # must not leave a transaction holding message locks.
                        # Respect any tighter limits already set by the DBA.
                        db.execute(text("""
                            SELECT set_config(caps.key, caps.cap_ms::text || 'ms', true)
                            FROM (VALUES ('lock_timeout', 1200),
                                         ('idle_in_transaction_session_timeout', 5000),
                                         ('statement_timeout', 6000)) AS caps(key, cap_ms)
                            JOIN pg_catalog.pg_settings AS setting ON setting.name = caps.key
                            WHERE CASE WHEN setting.unit = 'ms'
                                  THEN setting.setting::bigint = 0 OR setting.setting::bigint > caps.cap_ms
                                  ELSE false END
                        """)).all()
                    scope = db.execute(select(Gateway, Tenant, Factory)
                        .join(Tenant, Tenant.id == Gateway.tenant_id)
                        .join(Factory, (Factory.id == Gateway.factory_id) & (Factory.tenant_id == Tenant.id))
                        .where(Gateway.id == gateway_id, Gateway.tenant_id == tenant_id,
                            Gateway.factory_id == factory_id, Gateway.revoked_at.is_(None))).first()
            except Exception as exc:
                annotate_and_record(exc, "auth_query", (time.perf_counter() - query_started) * 1000)
                raise
            finally:
                db_diagnostics.record_timing("auth_query_ms", "auth_query",
                    (time.perf_counter() - query_started) * 1000)

            if not scope:
                outcome = "gateway_out_of_scope"
                authorized = False
            else:
                gateway, tenant, factory = scope
                credential_matches = bool(gateway.credential_hash and
                    hmac.compare_digest(gateway.credential_hash, token_hash))
                authorized = bool(credential_matches and tenant.is_active and
                    factory.tenant_id == tenant_id and factory.is_active)
                outcome = "authorized" if authorized else (
                    "invalid_credentials" if not credential_matches else "gateway_out_of_scope")
            db_diagnostics.emit_event("gateway_authorization", {"failure_stage": "gateway_authorization", "outcome": outcome})

            # Keep the checked-out transaction on the same worker thread. Never
            # cache a credential decision or ACK before persistence commits.
            if authorized and on_authorized is not None:
                on_authorized(db)
                return True
            rollback_started = time.perf_counter()
            try:
                with db_diagnostics.stage("auth_transaction_rollback"):
                    db.rollback()
            except Exception as exc:
                annotate_and_record(exc, "auth_transaction_rollback", (time.perf_counter() - rollback_started) * 1000)
                raise
            finally:
                db_diagnostics.record_timing("auth_rollback_ms", "auth_transaction_rollback",
                    (time.perf_counter() - rollback_started) * 1000)
            return authorized
        except Exception as exc:
            active_failure = exc
            try:
                if db.in_transaction():
                    rollback_started = time.perf_counter()
                    try:
                        with db_diagnostics.stage("auth_transaction_rollback"):
                            db.rollback()
                    except Exception as rollback_exc:
                        annotate_and_record(rollback_exc, "auth_transaction_rollback",
                            (time.perf_counter() - rollback_started) * 1000)
                    finally:
                        db_diagnostics.record_timing("auth_rollback_ms", "auth_transaction_rollback",
                            (time.perf_counter() - rollback_started) * 1000)
            except Exception:
                pass
            raise
        finally:
            return_started = time.perf_counter()
            try:
                with db_diagnostics.stage("auth_connection_return"):
                    db.close()
            except Exception as exc:
                annotate_and_record(exc, "auth_connection_return", (time.perf_counter() - return_started) * 1000)
                if active_failure is None:
                    raise
            finally:
                db_diagnostics.record_timing("auth_return_ms", "auth_connection_return",
                    (time.perf_counter() - return_started) * 1000)
    return await asyncio.to_thread(lookup)

async def authorize_gateway(payload: TelemetryIn, token: str | None) -> bool:
    return await authorize_gateway_identity(payload.tenant_id, payload.factory_id, payload.gateway_id, token)

def require_aal2(user: UserContext) -> None:
    if APP_ENV not in {"local", "demo", "test"} and user.assurance_level != "aal2":
        raise HTTPException(403, "AAL2 multi-factor authentication is required for privileged actions")

def _utc_iso(value: datetime | None) -> str | None:
    if value is None: return None
    if value.tzinfo is None: value = value.replace(tzinfo=timezone.utc)  # SQLite drops tzinfo on storage.
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

def _serialize(row: Telemetry) -> dict[str, Any]:
    return {"message_id": row.message_id, "tenant_id": row.tenant_id, "factory_id": row.factory_id,
            "gateway_id": row.gateway_id, "machine_id": row.machine_id,
            "timestamp": _utc_iso(row.timestamp), "gateway_received_at": _utc_iso(row.gateway_received_at),
            "received_at": _utc_iso(row.received_at),
            "source": row.source, "quality": row.quality, "values": row.values_json}

def _aware(value: datetime | None) -> datetime | None:
    if value is None: return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

SIMULATION_ALARM_TITLES = {
    "gas_pressure_alarm": "Gaz basıncı",
    "motor_fault_alarm": "Motor arızası",
    "high_temperature_alarm": "Yüksek sıcaklık",
    "alarm_active": "Fırın alarmı",
}


def _alarm_field(key: str) -> bool:
    return key in {"alarm_active", "fault"} or key.endswith("_alarm")


def _update_alarm_lifecycle(db, payload: TelemetryIn, active_map: dict[tuple[str, str, str, str], AlarmEvent] | None = None) -> None:
    """Apply one ordered sample, optionally using a batch-prefetched active-alarm map."""
    flags = {key: bool(value) for key, value in payload.values.items()
             if _alarm_field(key)}
    titles = SIMULATION_ALARM_TITLES if payload.source == "simulation" else {}
    # alarm_active remains the aggregate wire flag. Do not record it twice.
    if any(flags.get(code) for code in titles if code != "alarm_active"):
        flags["alarm_active"] = payload.values.get("machine_state") == "FAULT"
    for alarm_code, active in flags.items():
        key = (payload.tenant_id, payload.factory_id, payload.machine_id, alarm_code)
        current = active_map.get(key) if active_map is not None else db.scalar(select(AlarmEvent).where(
            AlarmEvent.tenant_id == payload.tenant_id, AlarmEvent.factory_id == payload.factory_id,
            AlarmEvent.machine_id == payload.machine_id, AlarmEvent.alarm_code == alarm_code, AlarmEvent.status == "active"))
        if active and current:
            current.last_seen_at = payload.timestamp
        elif active:
            current = AlarmEvent(tenant_id=payload.tenant_id, factory_id=payload.factory_id,
                machine_id=payload.machine_id, alarm_code=alarm_code,
                title=titles.get(alarm_code, alarm_code.replace("_", " ").title()),
                source=payload.source, severity="warning", status="active", started_at=payload.timestamp,
                last_seen_at=payload.timestamp)
            db.add(current)
            if active_map is not None: active_map[key] = current
        elif current:
            current.status = "ended"; current.ended_at = payload.timestamp; current.last_seen_at = payload.timestamp
            if active_map is not None: active_map.pop(key, None)

def persist_sync(payload: TelemetryIn) -> bool:
    """Synchronous compatibility wrapper over the same atomic, race-safe batch path."""
    result = persist_batch_sync([payload])[0]
    if result["accepted"]: return not result["duplicate"]
    if result["status"] == "rejected": raise ValueError(result.get("error", "Telemetry rejected"))
    raise RuntimeError(result.get("error", "Telemetry persistence failed"))

async def persist(payload: TelemetryIn) -> bool:
    return await asyncio.to_thread(persist_sync, payload)


def persist_batch_sync(payloads: list[TelemetryIn], *, session=None) -> list[dict[str, Any]]:
    """Bulk-validate and persist one gateway batch with bounded SQL calls and conditional snapshot upserts."""
    results: list[dict[str, Any] | None] = [None] * len(payloads)
    hashes: list[str] = [""] * len(payloads)
    values: list[dict[str, Any] | None] = [None] * len(payloads)
    aliases: dict[int, int] = {}
    seen: dict[str, tuple[str, int]] = {}
    for i, payload in enumerate(payloads):
        try:
            canonical = json.dumps(payload.model_dump(mode="json"), sort_keys=True, separators=(",", ":"), allow_nan=False)
            values_text = json.dumps(payload.values, sort_keys=True, allow_nan=False, separators=(",", ":"))
            if len(values_text.encode("utf-8")) > 65536:
                raise ValueError("Telemetry values exceed 64 KiB limit")
            hashes[i] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            values[i] = json.loads(values_text)
        except (TypeError, ValueError) as exc:
            results[i] = {"message_id": str(payload.message_id), "accepted": False, "duplicate": False,
                          "status": "rejected", "error": str(exc)[:160]}
            continue
        mid = str(payload.message_id)
        if mid in seen:
            prior_hash, owner = seen[mid]
            if prior_hash == hashes[i]: aliases[i] = owner
            else: results[i] = {"message_id": mid, "accepted": False, "duplicate": False,
                                "status": "rejected", "error": "Message ID reused with different payload"}
        else:
            seen[mid] = (hashes[i], i)

    candidate_indexes = [i for i, result in enumerate(results) if result is None and i not in aliases]
    if not candidate_indexes:
        return [results[i] or {"message_id": str(p.message_id), "accepted": False, "duplicate": False,
                "status": "rejected", "error": "Message not processed"} for i, p in enumerate(payloads)]

    tx_start = time.perf_counter()
    transaction_work_start = tx_start
    sql_stats = _ingest_sql_stats.get()
    if sql_stats is not None:
        sql_stats["transaction_started"] = True
    stage = "pool_checkout"
    try:
        with (SessionLocal() if session is None else nullcontext(session)) as db:
            pool_started = time.perf_counter()
            db.connection()  # Force checkout here so pool wait is timed separately from SQL work.
            sql_stats = _ingest_sql_stats.get()
            if sql_stats is not None:
                sql_stats["pool_acquisition_ms"] = (time.perf_counter() - pool_started) * 1000
            transaction_work_start = time.perf_counter()
            # Batch API scope is one principal. One joined lookup replaces per-message Tenant/Factory/Gateway gets.
            first = payloads[candidate_indexes[0]]
            stage = "scope_validation"
            machine_ids = {payloads[i].machine_id for i in candidate_indexes}
            # One scoped query; a machine must match every component of the principal.
            machines = set(db.scalars(select(Machine.id)
                .join(Tenant, Tenant.id == Machine.tenant_id)
                .join(Factory, (Factory.tenant_id == Tenant.id) & (Factory.id == Machine.factory_id))
                .join(Gateway, (Gateway.tenant_id == Tenant.id) & (Gateway.factory_id == Factory.id)
                      & (Gateway.id == Machine.gateway_id))
                .where(Tenant.id == first.tenant_id, Tenant.is_active.is_(True),
                       Factory.id == first.factory_id, Factory.is_active.is_(True),
                       Gateway.id == first.gateway_id, Gateway.revoked_at.is_(None),
                       Machine.id.in_(machine_ids), Machine.is_active.is_(True))).all())
            scope_ok = bool(machines) and all(
                (p.tenant_id, p.factory_id, p.gateway_id) ==
                (first.tenant_id, first.factory_id, first.gateway_id) for p in payloads)
            message_ids = {str(payloads[i].message_id) for i in candidate_indexes}
            if db.bind.dialect.name == "postgresql" and scope_ok:
                # Serialize retries of the same ID before receipt lookup so concurrent
                # redeliveries cannot both miss the receipt. Machine snapshot serialization
                # happens after telemetry inserts below: acquiring a machine lock before INSERT
                # would make a slow BEFORE INSERT trigger hold that lock for the whole delay.
                valid_indexes = [i for i in candidate_indexes if payloads[i].machine_id in machines]
                lock_keys = sorted({f"message-id:{payloads[i].message_id}"
                    for i in valid_indexes})
                if lock_keys:
                    stage = "advisory_lock"
                    lock_started = time.perf_counter()
                    lock_metrics = db.execute(text("""
                        WITH RECURSIVE ordered_keys AS MATERIALIZED (
                            SELECT row_number() OVER (ORDER BY k)::bigint AS position, k
                            FROM unnest(CAST(:keys AS text[])) AS lock_keys(k)
                        ), started AS MATERIALIZED (
                            SELECT clock_timestamp() AS started_at
                        ), acquired(position, started_at) AS (
                            SELECT 0::bigint, started.started_at FROM started
                            UNION ALL
                            SELECT ordered_keys.position, acquired.started_at
                            FROM acquired
                            JOIN ordered_keys ON ordered_keys.position = acquired.position + 1
                            CROSS JOIN LATERAL (
                                SELECT pg_advisory_xact_lock(hashtextextended(ordered_keys.k, 0))
                            ) AS lock_call
                        )
                        SELECT extract(epoch FROM (clock_timestamp() - min(started_at))) * 1000 AS db_elapsed_ms,
                               count(*) - 1 AS lock_count
                        FROM acquired
                    """), {"keys": lock_keys}).one()
                    lock_query_ms = (time.perf_counter() - lock_started) * 1000
                    db_lock_elapsed_ms = float(lock_metrics.db_elapsed_ms or 0.0)
                    if sql_stats is not None:
                        sql_stats["advisory_lock_wait_ms"] = db_lock_elapsed_ms
                        sql_stats["advisory_lock_query_ms"] = lock_query_ms
                        sql_stats["advisory_lock_round_trip_ms"] = max(0.0, lock_query_ms-db_lock_elapsed_ms)
            stage = "receipt_lookup"
            receipt_rows = db.scalars(select(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id.in_(message_ids))).all()
            receipts = {row.message_id: row for row in receipt_rows}

            new_indexes: list[int] = []
            for i in candidate_indexes:
                p = payloads[i]; mid = str(p.message_id)
                if not scope_ok or p.machine_id not in machines:
                    results[i] = {"message_id": mid, "accepted": False, "duplicate": False, "status": "rejected",
                                  "error": "Gateway, tenant, factory and assigned machine are not active or do not match"}
                    continue
                if APP_ENV == "production" and p.source == "simulation":
                    results[i] = {"message_id": mid, "accepted": False, "duplicate": False, "status": "rejected",
                                  "error": "Simulation telemetry is disabled in production"}
                    continue
                receipt = receipts.get(mid)
                if receipt:
                    same = (receipt.tenant_id, receipt.factory_id, receipt.gateway_id, receipt.payload_hash) == (
                        p.tenant_id, p.factory_id, p.gateway_id, hashes[i])
                    results[i] = {"message_id": mid, "accepted": same, "duplicate": same,
                                  "status": "duplicate" if same else "rejected",
                                  **({} if same else {"error": "Message ID was previously accepted with a different identity or payload"})}
                    continue
                new_indexes.append(i)

            if new_indexes:
                machine_keys = sorted({(payloads[i].tenant_id, payloads[i].machine_id) for i in new_indexes})
                telemetry_rows = []
                receipt_bulk = []
                for i in new_indexes:
                    p = payloads[i]; mid = str(p.message_id)
                    telemetry_rows.append({"message_id": mid, "tenant_id": p.tenant_id, "factory_id": p.factory_id,
                        "gateway_id": p.gateway_id, "machine_id": p.machine_id, "timestamp": p.timestamp,
                        "gateway_received_at": p.gateway_received_at or datetime.now(timezone.utc),
                        "received_at": datetime.now(timezone.utc), "source": p.source, "quality": p.quality,
                        "values_json": values[i]})
                    receipt_bulk.append({"message_id": mid, "tenant_id": p.tenant_id, "factory_id": p.factory_id,
                        "gateway_id": p.gateway_id, "payload_hash": hashes[i], "accepted_at": datetime.now(timezone.utc),
                        "disposition": "inserted"})
                needs_lifecycle = any(_alarm_field(key) for i in new_indexes for key in payloads[i].values)
                combine = db.bind.dialect.name == "postgresql" and not needs_lifecycle and len(new_indexes) <= 64
                if not combine:
                    stage = "telemetry_insert"
                    db.execute(Telemetry.__table__.insert(), telemetry_rows)
                    stage = "receipt_insert"
                    db.execute(TelemetryIngestionReceipt.__table__.insert(), receipt_bulk)

                # Do machine-scoped locking only after the telemetry INSERT (and any trigger) has
                # completed. Existing snapshot rows are locked in key order here; when no row
                # exists, the ordered timestamp-guarded ON CONFLICT below is the safe first-row path.
                stage = "snapshot_lock"
                snapshot_lock_started = time.perf_counter()
                # PostgreSQL's timestamp-guarded UPSERT locks the row itself. Only
                # lifecycle processing needs the previous timestamp. A false alarm
                # flag still matters: it can close a previous alarm.
                need_previous = not combine
                snapshots = db.scalars(select(MachineLatestValue).where(
                    tuple_(MachineLatestValue.tenant_id, MachineLatestValue.machine_id).in_(machine_keys)
                ).order_by(MachineLatestValue.tenant_id, MachineLatestValue.machine_id)
                    .with_for_update()).all() if need_previous else []
                if sql_stats is not None:
                    sql_stats["snapshot_lock_wait_ms"] = (time.perf_counter() - snapshot_lock_started) * 1000
                snapshot_by_key = {(row.tenant_id, row.machine_id): row for row in snapshots}
                old_timestamps = {key: (_aware(row.timestamp) or datetime.min.replace(tzinfo=timezone.utc))
                                  for key, row in snapshot_by_key.items()}
                for key in machine_keys: old_timestamps.setdefault(key, datetime.min.replace(tzinfo=timezone.utc))

                # Only the newest candidate for each machine can become the snapshot. The database
                # predicate is the final concurrency guard, not a Python read/compare/write.
                newest_by_key: dict[tuple[str, str], int] = {}
                for i in new_indexes:
                    p = payloads[i]; key = (p.tenant_id, p.machine_id)
                    stamp = _aware(p.timestamp) or datetime.min.replace(tzinfo=timezone.utc)
                    if stamp > old_timestamps[key]:
                        previous = newest_by_key.get(key)
                        if previous is None or (stamp, str(p.message_id)) > (
                            _aware(payloads[previous].timestamp) or datetime.min.replace(tzinfo=timezone.utc),
                            str(payloads[previous].message_id)):
                            newest_by_key[key] = i
                snapshot_bulk = []
                for key, i in sorted(newest_by_key.items()):
                    p = payloads[i]
                    snapshot_bulk.append({"tenant_id": p.tenant_id, "machine_id": p.machine_id,
                        "factory_id": p.factory_id, "gateway_id": p.gateway_id, "timestamp": p.timestamp,
                        "message_id": str(p.message_id), "quality": p.quality, "source": p.source,
                        "values_json": values[i]})
                applied_keys: set[tuple[str, str]] = set()
                if snapshot_bulk:
                    stage = "snapshot_upsert"
                    if db.bind.dialect.name == "postgresql":
                        from sqlalchemy.dialects.postgresql import insert as dialect_insert
                    elif db.bind.dialect.name == "sqlite":
                        from sqlalchemy.dialects.sqlite import insert as dialect_insert
                    else:
                        dialect_insert = None
                    if dialect_insert is not None:
                        table = MachineLatestValue.__table__
                        statement = dialect_insert(table).values(snapshot_bulk)
                        excluded = statement.excluded
                        statement = statement.on_conflict_do_update(
                            index_elements=[table.c.tenant_id, table.c.machine_id],
                            set_={column: getattr(excluded, column) for column in
                                  ("factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")},
                            where=excluded.timestamp > table.c.timestamp
                        ).returning(table.c.tenant_id, table.c.machine_id)
                        if combine:
                            # PostgreSQL executes both DML CTEs even when a stale
                            # timestamp makes the snapshot UPSERT a no-op.
                            def bulk_cte(model, rows, name):
                                table = model.__table__
                                # Generated multi-VALUES placeholders otherwise collide
                                # across INSERTs that share column names.
                                params = [{key: bindparam(None, val, type_=table.c[key].type)
                                           for key, val in row.items()} for row in rows]
                                return table.insert().values(params).cte(name)
                            statement = statement.add_cte(
                                bulk_cte(Telemetry, telemetry_rows, "insert_samples"),
                                bulk_cte(TelemetryIngestionReceipt, receipt_bulk, "insert_receipts"))
                        applied_keys = {(row[0], row[1]) for row in db.execute(statement).all()}
                    else:
                        for row in snapshot_bulk:
                            key = (row["tenant_id"], row["machine_id"])
                            current = snapshot_by_key.get(key)
                            if current is None:
                                db.add(MachineLatestValue(**row)); applied_keys.add(key)
                            elif row["timestamp"] > current.timestamp:
                                for field, value in row.items(): setattr(current, field, value)
                                applied_keys.add(key)

                if applied_keys and needs_lifecycle:
                    active_rows = db.scalars(select(AlarmEvent).where(
                        tuple_(AlarmEvent.tenant_id, AlarmEvent.machine_id).in_(sorted(applied_keys)),
                        AlarmEvent.status == "active")).all()
                    active_map = {(row.tenant_id, row.factory_id, row.machine_id, row.alarm_code): row for row in active_rows}
                    for key in sorted(applied_keys):
                        eligible = [i for i in new_indexes if (payloads[i].tenant_id, payloads[i].machine_id) == key
                                    and (_aware(payloads[i].timestamp) or datetime.min.replace(tzinfo=timezone.utc)) > old_timestamps[key]]
                        eligible.sort(key=lambda i: (_aware(payloads[i].timestamp), str(payloads[i].message_id)))
                        for i in eligible: _update_alarm_lifecycle(db, payloads[i], active_map)
                for i in new_indexes:
                    results[i] = {"message_id": str(payloads[i].message_id), "accepted": True,
                                  "duplicate": False, "status": "inserted"}
                if sql_stats is not None:
                    sql_stats["transaction_execution_ms"] = (time.perf_counter() - transaction_work_start) * 1000
                stage = "transaction_commit"
                commit_started = time.perf_counter()
                if sql_stats is not None:
                    sql_stats["commit_observed"] = True
                try:
                    db.commit()
                finally:
                    if sql_stats is not None:
                        sql_stats["commit_ms"] = (time.perf_counter() - commit_started) * 1000

            for alias, owner in aliases.items():
                owner_result = results[owner]
                if owner_result and owner_result.get("accepted"):
                    results[alias] = {"message_id": str(payloads[alias].message_id), "accepted": True,
                                      "duplicate": True, "status": "duplicate"}
                else:
                    results[alias] = {"message_id": str(payloads[alias].message_id), "accepted": False,
                        "duplicate": False, "status": (owner_result or {}).get("status", "retry"),
                        "error": (owner_result or {}).get("error", "Owner message did not commit")}
            sql_stats = _ingest_sql_stats.get()
            if sql_stats is not None: sql_stats["db_transaction_ms"] = (time.perf_counter() - tx_start) * 1000
            return [r or {"message_id": str(p.message_id), "accepted": False, "duplicate": False,
                    "status": "retry", "error": "Batch outcome missing"} for p, r in zip(payloads, results)]
    except IntegrityError as exc:
        diagnostic = record_ingestion_failure(exc, stage, tx_start,
            sql_stats.get("benchmark_run_id") if sql_stats else None)
        if sql_stats is not None:
            sql_stats["db_transaction_ms"] = (time.perf_counter() - tx_start) * 1000
            sql_stats["transaction_execution_ms"] = max(0.0, (time.perf_counter() - transaction_work_start) * 1000
                - float(sql_stats.get("commit_ms", 0.0)))
        # The transaction rolled back. Do not optimistically ACK any candidate; the gateway's
        # stable IDs make a retry safe and the next batch will classify committed races as duplicate.
        for i in candidate_indexes:
            if results[i] is None or results[i].get("status") == "inserted":
                results[i] = {"message_id": str(payloads[i].message_id), "accepted": False,
                    "duplicate": False, "status": "retry", "error": "Batch transaction failed; bounded retry allowed",
                    **diagnostic}
        for alias, owner in aliases.items():
            if results[owner] and results[owner].get("accepted"):
                results[alias] = {"message_id": str(payloads[alias].message_id), "accepted": False,
                    "duplicate": False, "status": "retry", "error": "Owner transaction rolled back", **diagnostic}
        return [r or {"message_id": str(p.message_id), "accepted": False, "duplicate": False,
                "status": "retry", "error": "Batch transaction failed; bounded retry allowed", **diagnostic}
                for p, r in zip(payloads, results)]
    except Exception as exc:
        diagnostic = record_ingestion_failure(exc, stage, tx_start,
            sql_stats.get("benchmark_run_id") if sql_stats else None)
        if sql_stats is not None:
            sql_stats["db_transaction_ms"] = (time.perf_counter() - tx_start) * 1000
            sql_stats["transaction_execution_ms"] = max(0.0, (time.perf_counter() - transaction_work_start) * 1000
                - float(sql_stats.get("commit_ms", 0.0)))
        for i in candidate_indexes:
            if results[i] is None or results[i].get("status") == "inserted":
                results[i] = {"message_id": str(payloads[i].message_id), "accepted": False,
                    "duplicate": False, "status": "retry", "error": "Batch transaction failed; bounded retry allowed",
                    **diagnostic}
        for alias, owner in aliases.items():
            if results[owner] and results[owner].get("accepted"):
                results[alias] = {"message_id": str(payloads[alias].message_id), "accepted": False,
                    "duplicate": False, "status": "retry", "error": "Owner transaction rolled back", **diagnostic}
        return [r or {"message_id": str(p.message_id), "accepted": False, "duplicate": False,
                "status": "retry", "error": "Batch transaction failed; bounded retry allowed", **diagnostic}
                for p, r in zip(payloads, results)]

async def ingest(payload: TelemetryIn) -> dict[str, Any]:
    created = await persist(payload)
    if created: await hub.publish({"type": "telemetry", "data": payload.model_dump(mode="json")})
    return {"accepted": True, "duplicate": not created, "message_id": str(payload.message_id)}

@app.get("/live")
def liveness() -> dict[str, str]:
    return {"status": "ok"}

@app.get("/ready")
@app.get("/health")
def health() -> dict[str, str]:
    """Readiness probe: reports ready only after the configured database answers."""
    try:
        with engine.connect() as conn: conn.execute(text("SELECT 1"))
    except Exception as exc: raise HTTPException(503, "Database unavailable") from exc
    return {"status": "ok", "database": "connected"}

def _current_runtime_role_session_count(connection=None) -> int | None:
    """Count actual PostgreSQL sessions for the API's current restricted role.

    The value is deliberately unavailable on non-PostgreSQL development databases. The
    Phase 2.5.2 runner treats an unavailable count as missing evidence, not as zero.
    """
    if getattr(engine.dialect, "name", None) != "postgresql":
        return None
    try:
        if connection is not None:
            value = connection.execute(text(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = current_user"
            )).scalar_one()
        else:
            with engine.connect() as db:
                value = db.execute(text(
                    "SELECT count(*) FROM pg_stat_activity WHERE usename = current_user"
                )).scalar_one()
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            return None
        return value
    except Exception:
        return None


def _authorize_mqtt_test_evidence(token: str | None) -> bool:
    expected_token = os.getenv("ERPSON_MQTT_TEST_EVIDENCE_TOKEN", "")
    return bool(expected_token and token and hmac.compare_digest(expected_token, token))


@app.get("/health/mqtt-ingestion")
def mqtt_ingestion_health(
        x_erpson_mqtt_test_token: str | None = Header(default=None)) -> dict[str, Any]:
    """Return bounded consumer lifecycle and pool evidence only to the cloud-test runner."""
    if APP_ENV != "cloud_test" or not _authorize_mqtt_test_evidence(x_erpson_mqtt_test_token):
        raise HTTPException(404, "Not found")
    consumer = mqtt_ingestion_consumer
    pool = db_diagnostics.pool_snapshot(engine.pool, POOL_SIZE, MAX_OVERFLOW,
        POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)
    pool_evidence = {"api_process_id": os.getpid(), "pool_size": pool["configured_pool_size"],
        "max_overflow": pool["configured_max_overflow"],
        "pool_checked_out": pool["active_checked_out_connections"],
        "peak_checked_out_connections": pool["peak_checked_out_connections"],
        "peak_overflow": pool["peak_overflow"],
        "current_runtime_role_sessions": _current_runtime_role_session_count()}
    if consumer is None:
        return {**pool_evidence, "sampled_unix_seconds": time.time(),
                "enabled": False, "connected": False, "queue_size": 0,
                "unfinished_tasks": 0, "worker_count": 0, "workers_alive": 0,
                "network_loop_alive": False, "shared_api_mqtt_engine": False, "metrics": {},
                "worker_activity": None, "persistence_timing": None,
                "persistence_timing_window_batches": None,
                "synthetic_ack_stage_trace": {"enabled": False, "message_limit": 128,
                    "event_limit_per_message": 12, "captured_message_count": 0, "records": []}}
    diagnostics = consumer.diagnostic_snapshot()
    shared_engine = (SessionLocal.kw.get("bind") is engine
        and consumer.persist_batch is persist_batch_sync)
    return {**pool_evidence, "enabled": True, "connected": consumer.connected.is_set(),
            "queue_size": consumer._queue.qsize(),
            "unfinished_tasks": consumer._queue.unfinished_tasks,
            "worker_count": len(consumer._workers),
            "workers_alive": sum(worker.is_alive() for worker in consumer._workers),
            "network_loop_alive": bool(consumer.network.thread and consumer.network.thread.is_alive()),
            "shared_api_mqtt_engine": shared_engine,
            "sampled_unix_seconds": diagnostics["sampled_unix_seconds"],
            "synthetic_ack_stage_trace": diagnostics["synthetic_ack_stage_trace"],
            "connect_reason_code": consumer._connect_reason_code,
            "subscribe_reason_codes": list(consumer._subscribe_reason_codes),
            "metrics": diagnostics["metrics"],
            "worker_activity": diagnostics["worker_activity"],
            "persistence_timing": diagnostics["persistence_timing"],
            "persistence_timing_window_batches": diagnostics["persistence_timing_window_batches"]}


@app.post("/health/mqtt-ingestion/synthetic-ack-trace/reset")
def reset_mqtt_synthetic_ack_stage_trace(
        x_erpson_mqtt_test_token: str | None = Header(default=None)) -> dict[str, Any]:
    """Reset only the bounded trace window, behind the ephemeral cloud-test evidence gate."""
    if APP_ENV != "cloud_test" or not _authorize_mqtt_test_evidence(x_erpson_mqtt_test_token):
        raise HTTPException(404, "Not found")
    consumer = mqtt_ingestion_consumer
    if consumer is None:
        raise HTTPException(503, "Synthetic trace unavailable")
    reset = consumer.reset_synthetic_ack_stage_trace()
    message_limit = reset.get("message_limit") if isinstance(reset, dict) else None
    event_limit = reset.get("event_limit_per_message") if isinstance(reset, dict) else None
    message_count = reset.get("cleared_message_count") if isinstance(reset, dict) else None
    event_count = reset.get("cleared_event_count") if isinstance(reset, dict) else None
    if (not isinstance(reset, dict) or reset.get("enabled") is not True
            or type(message_limit) is not int or message_limit != 128
            or type(event_limit) is not int or event_limit != 12
            or type(message_count) is not int or not 0 <= message_count <= message_limit
            or type(event_count) is not int or not 0 <= event_count <= message_limit * event_limit):
        raise HTTPException(503, "Synthetic trace reset unavailable")
    return {"enabled": True, "message_limit": message_limit,
        "event_limit_per_message": event_limit,
        "cleared_message_count": message_count, "cleared_event_count": event_count}


class MqttEvidenceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenant_id: str = Field(min_length=1, max_length=100)
    factory_id: str = Field(min_length=1, max_length=100)
    gateway_id: str = Field(min_length=1, max_length=100)
    # Keep each scoped Postgres IN query bounded well below the server bind-parameter limit.
    message_ids: list[UUID] = Field(min_length=1, max_length=MQTT_EVIDENCE_MAX_IDS)
    include_snapshots: bool = False
    since_utc: datetime | None = None
    include_recent_identity_rows: bool = False


@app.post("/health/mqtt-ingestion/evidence")
def mqtt_ingestion_evidence(body: MqttEvidenceRequest,
        x_erpson_mqtt_test_token: str | None = Header(default=None)) -> dict[str, Any]:
    """Return hash-keyed, bounded reconciliation from the actual API process/pool.

    This endpoint is deliberately unavailable outside cloud_test and requires a fresh
    runner-local bearer-equivalent header. Raw message IDs never leave this process.
    """
    if APP_ENV != "cloud_test":
        raise HTTPException(404, "Not found")
    if not _authorize_mqtt_test_evidence(x_erpson_mqtt_test_token):
        raise HTTPException(404, "Not found")
    identity_key = f"{body.tenant_id}/{body.factory_id}/{body.gateway_id}"
    allowed, _ = _mqtt_gateway_config()
    if identity_key not in allowed:
        raise HTTPException(404, "Not found")
    if (body.include_recent_identity_rows
            and (body.since_utc is None or body.since_utc.utcoffset() is None)):
        raise HTTPException(422, "A timezone-aware test start is required for recent-row evidence")
    raw_ids = [str(value) for value in body.message_ids]
    if len(raw_ids) != len(set(raw_ids)):
        raise HTTPException(422, "Duplicate evidence identifiers are not accepted")
    fingerprints = {value: hashlib.sha256(value.encode("utf-8")).hexdigest() for value in raw_ids}
    database_evidence_query_ms: dict[str, float] = {}
    with SessionLocal() as db:
        query_started_ns = time.perf_counter_ns()
        telemetry_counts = db.execute(select(Telemetry.message_id, func.count(Telemetry.id))
            .where(Telemetry.message_id.in_(raw_ids), Telemetry.tenant_id == body.tenant_id,
                Telemetry.factory_id == body.factory_id, Telemetry.gateway_id == body.gateway_id)
            .group_by(Telemetry.message_id)).all()
        database_evidence_query_ms["telemetry"] = round(
            max(0, time.perf_counter_ns() - query_started_ns) / 1_000_000, 3)
        query_started_ns = time.perf_counter_ns()
        receipt_counts = db.execute(select(TelemetryIngestionReceipt.message_id,
                func.count(TelemetryIngestionReceipt.message_id))
            .where(TelemetryIngestionReceipt.message_id.in_(raw_ids),
                TelemetryIngestionReceipt.tenant_id == body.tenant_id,
                TelemetryIngestionReceipt.factory_id == body.factory_id,
                TelemetryIngestionReceipt.gateway_id == body.gateway_id)
            .group_by(TelemetryIngestionReceipt.message_id)).all()
        database_evidence_query_ms["receipts"] = round(
            max(0, time.perf_counter_ns() - query_started_ns) / 1_000_000, 3)
        database_evidence_query_ms["total"] = round(
            database_evidence_query_ms["telemetry"] + database_evidence_query_ms["receipts"], 3)
        telemetry_by_id = {str(message_id): int(count) for message_id, count in telemetry_counts}
        receipt_by_id = {str(message_id): int(count) for message_id, count in receipt_counts}
        snapshot_evidence = {}
        if body.include_snapshots:
            snapshots = db.scalars(select(MachineLatestValue).where(
                MachineLatestValue.tenant_id == body.tenant_id,
                MachineLatestValue.factory_id == body.factory_id,
                MachineLatestValue.gateway_id == body.gateway_id)
                .order_by(MachineLatestValue.machine_id).limit(1001)).all()
            if len(snapshots) > 1000:
                raise HTTPException(413, "Snapshot evidence exceeded its fixed row limit")
            for row in snapshots:
                encoded = json.dumps(row.values_json, sort_keys=True, separators=(",", ":"), allow_nan=False)
                snapshot_evidence[row.machine_id] = {
                    "message_id_sha256": hashlib.sha256(str(row.message_id).encode("utf-8")).hexdigest(),
                    "timestamp": _utc_iso(row.timestamp),
                    "values_sha256": hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
                }
        runtime_role_sessions = _current_runtime_role_session_count(db)
        recent_telemetry_hashes: list[str] = []
        recent_receipt_hashes: list[str] = []
        if body.include_recent_identity_rows:
            recent_telemetry = db.scalars(select(Telemetry.message_id).where(
                Telemetry.tenant_id == body.tenant_id, Telemetry.factory_id == body.factory_id,
                Telemetry.gateway_id == body.gateway_id, Telemetry.received_at >= body.since_utc)
                .limit(10001)).all()
            recent_receipts = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                TelemetryIngestionReceipt.tenant_id == body.tenant_id,
                TelemetryIngestionReceipt.factory_id == body.factory_id,
                TelemetryIngestionReceipt.gateway_id == body.gateway_id,
                TelemetryIngestionReceipt.accepted_at >= body.since_utc).limit(10001)).all()
            if len(recent_telemetry) > 10000 or len(recent_receipts) > 10000:
                raise HTTPException(413, "Recent runner identity evidence exceeded its fixed row limit")
            recent_telemetry_hashes = sorted(hashlib.sha256(str(value).encode("utf-8")).hexdigest()
                for value in recent_telemetry)
            recent_receipt_hashes = sorted(hashlib.sha256(str(value).encode("utf-8")).hexdigest()
                for value in recent_receipts)
    consumer = mqtt_ingestion_consumer
    shared_engine = bool(consumer is not None and SessionLocal.kw.get("bind") is engine
        and consumer.persist_batch is persist_batch_sync)
    pool = db_diagnostics.pool_snapshot(engine.pool, POOL_SIZE, MAX_OVERFLOW,
        POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)
    return {
        "api_process_id": os.getpid(),
        "shared_api_mqtt_engine": shared_engine,
        "peak_checked_out_connections": pool["peak_checked_out_connections"],
        "api_pool_size": pool["configured_pool_size"],
        "max_overflow": pool["configured_max_overflow"],
        "current_runtime_role_sessions": runtime_role_sessions,
        "database_evidence_query_ms": database_evidence_query_ms,
        "records": {fingerprints[message_id]: {
            "telemetry_rows": telemetry_by_id.get(message_id, 0),
            "receipt_rows": receipt_by_id.get(message_id, 0),
        } for message_id in raw_ids},
        "snapshots": snapshot_evidence,
        "recent_telemetry_ids_sha256": recent_telemetry_hashes,
        "recent_receipt_ids_sha256": recent_receipt_hashes,
    }

@app.post("/api/telemetry/ingest")
async def ingest_rest(payload: TelemetryIn, x_gateway_token: str | None = Header(default=None)) -> dict[str, Any]:
    if not await authorize_gateway(payload, x_gateway_token):
        raise HTTPException(401, "Gateway kimlik doğrulaması başarısız")
    return await ingest(payload)

class TelemetryBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    messages: list[TelemetryIn] = Field(min_length=1, max_length=500)

class GatewayVerifyIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenant_id: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    factory_id: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    gateway_id: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


@app.post("/api/gateway/verify")
async def gateway_verify(payload: GatewayVerifyIn, response: Response,
                         x_gateway_token: str | None = Header(default=None)) -> dict[str, Any]:
    """Verify the same gateway principal used for ingestion, without marking it online."""
    if (not x_gateway_token or len(x_gateway_token) > 1024
            or not x_gateway_token.isascii() or any(not 33 <= ord(c) <= 126 for c in x_gateway_token)
            or not await authorize_gateway_identity(payload.tenant_id, payload.factory_id,
                                                    payload.gateway_id, x_gateway_token)):
        raise HTTPException(401, "Gateway kimlik doğrulaması başarısız",
                            headers={"Cache-Control": "no-store"})
    response.headers["Cache-Control"] = "no-store"
    return {"authorized": True, **payload.model_dump()}


class GatewayHeartbeatIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenant_id: str = Field(min_length=1, max_length=100)
    factory_id: str = Field(min_length=1, max_length=100)
    gateway_id: str = Field(min_length=1, max_length=100)
    pending_count: int = Field(ge=0, le=10_000_000)
    live_pending: int = Field(default=0, ge=0, le=10_000_000)
    history_pending: int = Field(default=0, ge=0, le=10_000_000)
    error_queue: int = Field(default=0, ge=0, le=10_000_000)
    blocked_pending: int = Field(default=0, ge=0, le=10_000_000)
    oldest_pending_age_seconds: float = Field(default=0, ge=0, le=315_360_000)
    newest_pending_age_seconds: float = Field(default=0, ge=0, le=315_360_000)

@app.post("/api/gateway/heartbeat")
async def gateway_heartbeat(payload: GatewayHeartbeatIn, x_gateway_token: str | None = Header(default=None)) -> dict[str, Any]:
    if not await authorize_gateway_identity(payload.tenant_id, payload.factory_id, payload.gateway_id, x_gateway_token):
        raise HTTPException(401, "Gateway kimlik doğrulaması başarısız")
    def save() -> str:
        with SessionLocal() as db:
            row = GatewayHealth(tenant_id=payload.tenant_id, gateway_id=payload.gateway_id, online=True,
                pending_count=payload.pending_count, details_json={"live_pending": payload.live_pending,
                "history_pending": payload.history_pending, "error_queue": payload.error_queue,
                "blocked_pending": payload.blocked_pending,
                "oldest_pending_age_seconds": payload.oldest_pending_age_seconds,
                "newest_pending_age_seconds": payload.newest_pending_age_seconds})
            db.add(row); db.commit(); return _utc_iso(row.observed_at) or ""
    observed_at = await asyncio.to_thread(save)
    return {"accepted": True, "observed_at": observed_at}

class UpdateReport(GatewayVerifyIn):
    code: str = Field(pattern=r"^(OK|U0[1-8])$")
    sequence: int = Field(strict=True, ge=0, le=2147483647)


@app.post("/api/gateway/update-report")
async def update_report(payload: UpdateReport, x_gateway_token: str | None = Header(default=None)):
    if not x_gateway_token or not await authorize_gateway_identity(
            payload.tenant_id,payload.factory_id,payload.gateway_id,x_gateway_token):
        raise HTTPException(401, "Gateway kimlik doğrulaması başarısız")
    def save():
        with SessionLocal() as db:
            db.add(GatewayHealth(tenant_id=payload.tenant_id,gateway_id=payload.gateway_id,
                online=False,pending_count=0,details_json={"update_code":payload.code,"sequence":payload.sequence}))
            db.commit()
    await asyncio.to_thread(save)
    return {"accepted":True}


@app.get("/api/gateway/health")
def gateway_health(user: UserContext = Depends(current_user)) -> list[dict[str, Any]]:
    """Latest authorized heartbeat per gateway; stale heartbeat is not reported online."""
    with SessionLocal() as db:
        rows = db.scalars(select(GatewayHealth).order_by(GatewayHealth.observed_at.desc()).limit(1000)).all()
        reports = {}
        latest: dict[str, GatewayHealth] = {}
        for row in rows:
            if (row.details_json or {}).get("update_code"):
                history = reports.setdefault((row.tenant_id,row.gateway_id),[])
                if len(history)<5:
                    history.append({**row.details_json,"at":_utc_iso(row.observed_at)})
                continue
            if row.gateway_id not in latest:
                gateway = db.get(Gateway, row.gateway_id)
                if gateway and user.can_access_factory(row.tenant_id, gateway.factory_id): latest[row.gateway_id] = row
        now = datetime.now(timezone.utc); output = []
        for row in latest.values():
            observed = _aware(row.observed_at) or now
            age = max(0, int((now - observed).total_seconds()))
            output.append({"gateway_id": row.gateway_id, "tenant_id": row.tenant_id, "observed_at": _utc_iso(row.observed_at),
                "age_seconds": age, "online": bool(row.online and age < 90), "pending_count": row.pending_count,
                "updates":reports.get((row.tenant_id,row.gateway_id),[]),"details": row.details_json or {}})
        return output

@app.post("/api/telemetry/ingest/batch")
async def ingest_batch(payload: TelemetryBatch, request: Request,
                       x_gateway_token: str | None = Header(default=None),
                       x_benchmark_run_id: str | None = Header(default=None)) -> dict[str, Any]:
    # A batch is scoped to one gateway principal; mixed identities are never authorized by one token.
    first = payload.messages[0]
    run_id = _benchmark_run_enter(x_benchmark_run_id)
    if any((m.tenant_id, m.factory_id, m.gateway_id) != (first.tenant_id, first.factory_id, first.gateway_id)
           for m in payload.messages):
        _benchmark_run_leave(run_id)
        raise HTTPException(422, "Batch must contain one tenant, factory and gateway identity")
    sql_stats: dict[str, Any] = {"sql_statements": 0, "authentication_sql_statements": 0,
        "ingestion_sql_statements": 0, "executemany_calls": 0, "db_execute_ms": 0.0,
        "db_transaction_ms": 0.0, "authentication_ms": 0.0, "pool_acquisition_ms": 0.0,
        "transaction_execution_ms": 0.0, "commit_ms": 0.0, "advisory_lock_wait_ms": 0.0,
        "advisory_lock_query_ms": 0.0, "advisory_lock_round_trip_ms": 0.0,
        "snapshot_lock_wait_ms": 0.0, "sql_phase": "authentication"}
    if run_id is not None:
        sql_stats["benchmark_run_id"] = run_id
    context_token = _ingest_sql_stats.set(sql_stats)
    stage = "gateway_authorization"
    server_received_at_utc = (getattr(request.state, "telemetry_batch_received_at_utc", None)
                              or datetime.now(timezone.utc).isoformat()) if run_id is not None else None
    request_started = time.perf_counter()
    persistence_ms = 0.0
    try:
        auth_started = time.perf_counter()
        outcomes = None
        def persist_authorized(db):
            nonlocal outcomes, persistence_ms, stage
            sql_stats["authentication_ms"] = round((time.perf_counter() - auth_started) * 1000, 3)
            sql_stats["sql_phase"] = "ingestion"
            stage = "batch_persistence"
            started = time.perf_counter()
            outcomes = (persist_batch_sync(payload.messages) if db is None else
                        persist_batch_sync(payload.messages, session=db))
            persistence_ms = (time.perf_counter() - started) * 1000

        if APP_ENV == "production" and engine.dialect.name == "postgresql":
            authorized = await authorize_gateway_identity(first.tenant_id, first.factory_id,
                first.gateway_id, x_gateway_token, on_authorized=persist_authorized)
        else:
            authorized = await authorize_gateway(first, x_gateway_token)
        if outcomes is None:
            sql_stats["authentication_ms"] = round((time.perf_counter() - auth_started) * 1000, 3)
        if not authorized:
            raise HTTPException(401, "Gateway kimlik doğrulaması başarısız")
        if outcomes is None:
            await asyncio.to_thread(persist_authorized, None)
        for outcome in outcomes:
            if not outcome.get("accepted"):
                if outcome.get("status") == "retry":
                    outcome.setdefault("error_category", "database_retry")
                elif not outcome.get("error_category"):
                    error = str(outcome.get("error", ""))
                    if "Message ID" in error: outcome["error_category"] = "idempotency_conflict"
                    elif "Gateway," in error: outcome["error_category"] = "identity_mismatch"
                    elif "Simulation" in error: outcome["error_category"] = "source_not_allowed"
                    elif "values" in error.lower(): outcome["error_category"] = "invalid_payload"
                    else: outcome["error_category"] = "validation_rejected"
        retry_outcome = next((outcome for outcome in outcomes if outcome.get("status") == "retry"), None)
        if retry_outcome is not None:
            category = retry_outcome.get("error_category")
            if category not in {"deadlock", "serialization_failure", "lock_timeout", "integrity_violation",
                    "connection_failure", "postgres_connection_limit", "statement_timeout", "pool_timeout",
                    "database_authentication_failure", "database_operational_error", "unexpected_application_error",
                    "database_retry"}:
                category = "database_retry"
            failure_stage = retry_outcome.get("failure_stage")
            if failure_stage not in _INGESTION_STAGES:
                failure_stage = "batch_persistence"
            sqlstate = retry_outcome.get("sqlstate")
            if not isinstance(sqlstate, str) or not re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
                sqlstate = None
            retryable = retry_outcome.get("retryable") if isinstance(retry_outcome.get("retryable"), bool) else None
            status_code = 503 if category in {"lock_timeout", "statement_timeout",
                "connection_failure", "pool_timeout", "postgres_connection_limit",
                "database_authentication_failure", "database_operational_error"} else 500
            raise HTTPException(status_code=status_code, detail={"message": "Telemetry ingestion failed",
                "error_category": category, "failure_stage": failure_stage, "sqlstate": sqlstate,
                "exception_class": retry_outcome.get("exception_class"),
                "driver_exception_class": retry_outcome.get("driver_exception_class"),
                "failure_subtype": retry_outcome.get("failure_subtype"),
                "connection_invalidated": retry_outcome.get("connection_invalidated") is True,
                "retryable": retryable,
                "duration_ms": round(max(0.0, (time.perf_counter() - request_started) * 1000), 3)})
        inserted_ids = {r["message_id"] for r in outcomes if r["accepted"] and r["status"] == "inserted"}
        inserted_messages = [m.model_dump(mode="json") for m in payload.messages if str(m.message_id) in inserted_ids]
        if inserted_messages:
            stage = "post_commit_fanout"
            await hub.publish({"type": "telemetry_batch", "data": inserted_messages})
        public_stats = {key: value for key, value in sql_stats.items() if key not in {"sql_phase", "benchmark_run_id"}}
        if server_received_at_utc is not None:
            public_stats["server_received_at_utc"] = server_received_at_utc
        return {"results": outcomes, "accepted_count": sum(bool(r["accepted"]) for r in outcomes),
            "rejected_count": sum(not bool(r["accepted"]) for r in outcomes),
            "performance": {**public_stats, "persistence_ms": round(persistence_ms, 3),
                "request_total_ms": round((time.perf_counter() - request_started) * 1000, 3),
                "artificial_db_statement_delay_ms": _test_db_rtt_ms if APP_ENV == "benchmark" else 0}}
    except HTTPException:
        raise
    except Exception as exc:
        failure_stage = getattr(exc, "_erp_db_failure_stage", stage)
        if failure_stage not in _INGESTION_STAGES:
            failure_stage = stage
        diagnostic = record_ingestion_failure(exc, failure_stage, request_started, run_id)
        details = db_diagnostics.classify_exception(exc)
        status_code = 503 if details["error_category"] in {
            "connection_failure", "pool_timeout", "database_authentication_failure", "database_operational_error",
            "postgres_connection_limit"} else 500
        raise HTTPException(status_code=status_code, detail={"message": "Telemetry ingestion failed",
            "error_category": diagnostic["error_category"], "failure_stage": diagnostic["failure_stage"],
            "sqlstate": diagnostic["sqlstate"], "failure_subtype": details["failure_subtype"],
            "exception_class": details["exception_class"], "driver_exception_class": details["driver_exception_class"],
            "connection_invalidated": details["connection_invalidated"], "retryable": details["retryable"],
            "duration_ms": round(max(0.0, (time.perf_counter() - request_started) * 1000), 3)}) from None
    finally:
        _ingest_sql_stats.reset(context_token)
        _benchmark_run_leave(run_id)


@app.get("/api/telemetry/ingest/benchmark-settlement")
async def benchmark_ingestion_settlement(run_id: str = Query(min_length=12, max_length=12),
        expected_requests: int = Query(ge=0, le=2000), tenant_id: str = Header(min_length=1, max_length=100),
        factory_id: str = Header(min_length=1, max_length=100), gateway_id: str = Header(min_length=1, max_length=100),
        x_gateway_token: str | None = Header(default=None)) -> dict[str, Any]:
    """Test-environment-only barrier for benchmark HTTP work, including client-timeout stragglers."""
    if APP_ENV != "cloud_test":
        raise HTTPException(404, "Not found")
    if not _BENCHMARK_RUN_ID_RE.fullmatch(run_id):
        raise HTTPException(400, "Invalid benchmark run identifier")
    authorized = await authorize_gateway_identity(tenant_id, factory_id, gateway_id, x_gateway_token)
    if not authorized:
        raise HTTPException(401, "Gateway kimlik doğrulaması başarısız")
    counts = benchmark_run_status(run_id)
    settled = counts["started"] >= expected_requests and counts["completed"] >= expected_requests and counts["active"] == 0
    return {"run_id": run_id, **counts, "expected_requests": expected_requests, "settled": settled}

class TenantCreate(BaseModel):
    name: str = Field(min_length=2, max_length=200)
    slug: str = Field(min_length=2, max_length=80, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$")

class FactoryCreate(BaseModel):
    tenant_id: str
    name: str = Field(min_length=2, max_length=200)
    timezone: str = Field(default="Europe/Istanbul", max_length=64)

class MachineCreate(BaseModel):
    tenant_id: str
    factory_id: str
    name: str = Field(min_length=2, max_length=200)
    machine_type: str = Field(min_length=2, max_length=80)
    serial_number: str | None = None
    manufacturer: str | None = None
    production_line_id: str | None = None
    gateway_id: str | None = None
    plc_device_id: str | None = None

class UserInvite(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    display_name: str = Field(min_length=1, max_length=200)
    role_id: str = Field(min_length=1, max_length=36)
    factory_ids: list[str] = Field(min_length=1, max_length=20)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: str) -> str:
        normalized=value.strip().lower()
        if "@" not in normalized or any(ch.isspace() for ch in normalized):
            raise ValueError("A valid email address is required")
        return normalized

@app.get("/api/tenants")
def list_tenants(user: UserContext = Depends(current_user)) -> list[dict[str, Any]]:
    with SessionLocal() as db:
        query = select(Tenant)
        if not user.platform_admin:
            if not user.tenant_ids: return []
            query = query.where(Tenant.id.in_(user.tenant_ids))
        return [{"id": t.id, "name": t.name, "slug": t.slug, "is_active": t.is_active}
                for t in db.scalars(query.order_by(Tenant.name)).all()]

@app.post("/api/tenants", status_code=201)
def create_tenant(body: TenantCreate, user: UserContext = Depends(current_user)) -> dict[str, Any]:
    if not user.platform_admin: raise HTTPException(403, "Platform Super Admin permission required")
    require_aal2(user)
    with SessionLocal() as db:
        tenant = Tenant(name=body.name, slug=body.slug)
        db.add(tenant); db.flush()
        db.add(AuditLog(user_id=user.subject, tenant_id=tenant.id, action="tenant.created",
                        resource_type="tenant", resource_id=tenant.id, details_json={"slug": body.slug}))
        db.commit()
        return {"id": tenant.id, "name": tenant.name, "slug": tenant.slug}

@app.get("/api/factories")
def list_factories(user: UserContext = Depends(current_user)) -> list[dict[str, Any]]:
    if not user.platform_admin and not user.tenant_ids: return []
    with SessionLocal() as db:
        query = select(Factory)
        if not user.platform_admin: query = query.where(Factory.tenant_id.in_(user.tenant_ids))
        rows = db.scalars(query.order_by(Factory.name)).all()
        return [{"id": f.id, "tenant_id": f.tenant_id, "name": f.name, "timezone": f.timezone,
                 "is_active": f.is_active} for f in rows if user.can_access_factory(f.tenant_id, f.id)]

@app.post("/api/factories", status_code=201)
def create_factory(body: FactoryCreate, user: UserContext = Depends(current_user)) -> dict[str, Any]:
    if not user.can(body.tenant_id, "factory:manage"): raise HTTPException(403, "Factory management permission required")
    require_aal2(user)
    with SessionLocal() as db:
        if not db.get(Tenant, body.tenant_id): raise HTTPException(404, "Tenant not found")
        factory = Factory(tenant_id=body.tenant_id, name=body.name, timezone=body.timezone)
        db.add(factory); db.flush()
        db.add(AuditLog(user_id=user.subject, tenant_id=body.tenant_id, action="factory.created",
                        resource_type="factory", resource_id=factory.id))
        db.commit()
        return {"id": factory.id, "tenant_id": factory.tenant_id, "name": factory.name, "timezone": factory.timezone}

@app.post("/api/tenants/{tenant_id}/users/invite", status_code=202)
async def invite_tenant_user(tenant_id: str, body: UserInvite, user: UserContext = Depends(current_user)) -> dict[str, Any]:
    if not user.can(tenant_id, "user:invite"):
        raise HTTPException(403, "User invitation permission required")
    require_aal2(user)
    supabase_url=os.getenv("SUPABASE_URL", "").rstrip("/")
    admin_key=supabase_admin_key()
    if not supabase_url or not admin_key:
        raise HTTPException(503, "Supabase Auth Admin API is not configured")
    with SessionLocal() as db:
        tenant=db.get(Tenant,tenant_id)
        role=db.scalar(select(Role).where(Role.id==body.role_id,Role.tenant_id==tenant_id))
        if not tenant or not tenant.is_active or not role:
            raise HTTPException(404,"Tenant or tenant role not found")
        if not user.platform_admin and role.code in {"tenant_admin","owner","company_admin"}:
            raise HTTPException(403,"Only a platform administrator may invite tenant administrators")
        if db.scalar(select(Profile.id).where(Profile.email.ilike(body.email))):
            raise HTTPException(409,"A profile with this email already exists")
        factories=db.scalars(select(Factory).where(Factory.tenant_id==tenant_id,
            Factory.id.in_(set(body.factory_ids)),Factory.is_active.is_(True))).all()
        if {factory.id for factory in factories} != set(body.factory_ids):
            raise HTTPException(404,"One or more factories are not active in this tenant")
    redirect=os.getenv("SUPABASE_AUTH_INVITE_REDIRECT_URL", "").strip()
    params={"redirect_to":redirect} if redirect else None
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response=await client.post(f"{supabase_url}/auth/v1/invite",params=params,
                headers={"apikey":admin_key,"Authorization":f"Bearer {admin_key}","Content-Type":"application/json"},
                json={"email":body.email,"data":{"display_name":body.display_name}})
    except httpx.HTTPError as exc:
        raise HTTPException(502,"Supabase invitation service unavailable") from exc
    if response.status_code >= 400:
        if response.status_code == 422: raise HTTPException(409,"Supabase rejected this invitation; the user may already exist")
        raise HTTPException(502,"Supabase could not create the invitation")
    try: auth_user=response.json(); subject=str(UUID(auth_user["id"]))
    except Exception as exc: raise HTTPException(502,"Supabase invitation returned an invalid user identity") from exc
    try:
        with SessionLocal() as db:
            # Recheck authorization and targets after the external Auth request; an unprovisioned
            # invited user still cannot access ERP data if this DB transaction fails.
            tenant=db.get(Tenant,tenant_id)
            role=db.scalar(select(Role).where(Role.id==body.role_id,Role.tenant_id==tenant_id))
            factories=db.scalars(select(Factory).where(Factory.tenant_id==tenant_id,
                Factory.id.in_(set(body.factory_ids)),Factory.is_active.is_(True))).all()
            if not tenant or not tenant.is_active or not role or {f.id for f in factories}!=set(body.factory_ids):
                raise RuntimeError("Tenant or invitation target changed during Auth invite")
            profile=db.get(Profile,subject)
            if profile is None:
                db.add(Profile(id=subject,email=body.email,display_name=body.display_name,is_active=True))
            db.add(TenantMembership(tenant_id=tenant_id,user_id=subject,role_id=role.id,status="invited",invited_by=user.subject))
            for factory in factories:
                db.add(FactoryAccess(tenant_id=tenant_id,factory_id=factory.id,user_id=subject,role_id=role.id))
            db.add(AuditLog(user_id=user.subject,tenant_id=tenant_id,action="user.invited",
                resource_type="profile",resource_id=subject,details_json={"email":body.email,"role":role.code,
                "factory_ids":sorted(body.factory_ids)}))
            db.commit()
    except Exception as exc:
        raise HTTPException(500,"Auth invitation was sent but ERP membership provisioning failed; user access remains denied") from exc
    return {"user_id":subject,"tenant_id":tenant_id,"email":body.email,"status":"invited",
            "factory_ids":sorted(body.factory_ids)}

@app.post("/api/me/tenants/{tenant_id}/accept", status_code=200)
def accept_invited_membership(tenant_id: str, user: UserContext = Depends(current_user)) -> dict[str,str]:
    if tenant_id not in user.pending_tenants:
        raise HTTPException(404,"Pending membership not found")
    with SessionLocal() as db:
        membership=db.get(TenantMembership,(tenant_id,user.subject))
        if not membership or membership.status!="invited": raise HTTPException(404,"Pending membership not found")
        membership.status="active"
        db.add(AuditLog(user_id=user.subject,tenant_id=tenant_id,action="membership.accepted",
            resource_type="tenant_membership",resource_id=user.subject))
        db.commit()
    return {"tenant_id":tenant_id,"status":"active"}

@app.get("/api/machines")
def machines(user: UserContext = Depends(current_user)) -> list[dict[str, Any]]:
    if not user.tenant_ids and not user.platform_admin: return []
    with SessionLocal() as db:
        query = select(MachineLatestValue, Machine.name).outerjoin(Machine, (
            (Machine.id == MachineLatestValue.machine_id)
            & (Machine.tenant_id == MachineLatestValue.tenant_id)
            & (Machine.factory_id == MachineLatestValue.factory_id)))
        if not user.platform_admin: query = query.where(MachineLatestValue.tenant_id.in_(user.tenant_ids))
        query = _display_query(query, MachineLatestValue)
        rows = db.execute(query.order_by(MachineLatestValue.timestamp.desc())).all()
        result=[]
        for r, machine_name in rows:
            if not user.can_access_factory(r.tenant_id, r.factory_id): continue
            result.append({"machine_name":machine_name,"message_id":r.message_id,"machine_id":r.machine_id,"factory_id":r.factory_id,"tenant_id":r.tenant_id,
                "gateway_id":r.gateway_id,"timestamp":_utc_iso(r.timestamp),"source":r.source,
                "quality":r.quality,"values":r.values_json})
        return result

@app.post("/api/machines", status_code=201)
def create_machine(body: MachineCreate, user: UserContext = Depends(current_user)) -> dict[str, Any]:
    if not user.can_access_factory(body.tenant_id, body.factory_id) or not user.can(body.tenant_id, "machine:manage"):
        raise HTTPException(403, "Machine management permission required for this factory")
    require_aal2(user)
    with SessionLocal() as db:
        machine = Machine(tenant_id=body.tenant_id, factory_id=body.factory_id, name=body.name,
            machine_type=body.machine_type, serial_number=body.serial_number, manufacturer=body.manufacturer,
            production_line_id=body.production_line_id, gateway_id=body.gateway_id, plc_device_id=body.plc_device_id)
        db.add(machine); db.flush()
        db.add(AuditLog(user_id=user.subject, tenant_id=body.tenant_id, action="machine.created",
                        resource_type="machine", resource_id=machine.id, details_json={"factory_id":body.factory_id}))
        db.commit()
        return {"id":machine.id,"tenant_id":machine.tenant_id,"factory_id":machine.factory_id,
                "name":machine.name,"machine_type":machine.machine_type,"is_active":machine.is_active}

def _validate_history_window(start_at: datetime | None, end_at: datetime | None) -> None:
    if start_at is None and end_at is None:
        return
    if (start_at is None or end_at is None or start_at.utcoffset() is None
            or end_at.utcoffset() is None):
        raise HTTPException(422, "Both history bounds must include a timezone")
    if not 0 < (end_at - start_at).total_seconds() <= 86400:
        raise HTTPException(422, "History range must be positive and at most 24 hours")


@app.get("/api/telemetry/history")
def history(machine_id: str = Query(min_length=1), limit: int = Query(300, ge=1, le=5000),
           user: UserContext = Depends(current_user),
           start_at: datetime | None = None, end_at: datetime | None = None) -> list[dict[str, Any]]:
    with SessionLocal() as db:
        machine = db.get(Machine, machine_id)
        if not machine or not user.can_access_factory(machine.tenant_id, machine.factory_id):
            raise HTTPException(404, "Machine not found")
        _validate_history_window(start_at, end_at)
        query = select(Telemetry).where(Telemetry.tenant_id == machine.tenant_id,
                Telemetry.factory_id == machine.factory_id, Telemetry.machine_id == machine_id)
        if start_at is not None and end_at is not None:
            query = query.where(Telemetry.timestamp >= start_at.astimezone(timezone.utc),
                                Telemetry.timestamp <= end_at.astimezone(timezone.utc))
        rows = db.scalars(query.order_by(Telemetry.timestamp.desc(), Telemetry.message_id.desc()).limit(limit)).all()
        return [_serialize(r) for r in reversed(rows)]

@app.get("/api/alarms")
def alarms(user: UserContext = Depends(current_user), machine_id: str | None = Query(None, min_length=1),
           start_at: datetime | None = None, end_at: datetime | None = None) -> list[dict[str, Any]]:
    _validate_history_window(start_at, end_at)
    with SessionLocal() as db:
        query=select(AlarmEvent)
        if machine_id is None:
            query = _display_query(query, AlarmEvent)
        if machine_id is not None:
            machine = db.get(Machine, machine_id)
            if not machine or not user.can_access_factory(machine.tenant_id, machine.factory_id):
                raise HTTPException(404, "Machine not found")
            query=query.where(AlarmEvent.tenant_id == machine.tenant_id,
                              AlarmEvent.factory_id == machine.factory_id, AlarmEvent.machine_id == machine_id)
        elif not user.platform_admin:
            if not user.tenant_ids: return []
            query=query.where(AlarmEvent.tenant_id.in_(user.tenant_ids))
        if start_at is not None and end_at is not None:
            query=query.where(AlarmEvent.started_at <= end_at.astimezone(timezone.utc),
                (AlarmEvent.ended_at.is_(None) | (AlarmEvent.ended_at >= start_at.astimezone(timezone.utc))))
        rows=db.scalars(query.order_by(AlarmEvent.started_at.desc()).limit(500)).all()
        return [{"id":a.id,"tenant_id":a.tenant_id,"factory_id":a.factory_id,"machine_id":a.machine_id,
            "alarm_code":a.alarm_code,"title":a.title,"source":a.source,"severity":a.severity,
            "status":a.status,"timestamp":_utc_iso(a.started_at),"ended_at":_utc_iso(a.ended_at),
            "occurrence_count":a.occurrence_count} for a in rows if user.can_access_factory(a.tenant_id,a.factory_id)]

@app.post("/api/alarms/{alarm_id}/acknowledge", status_code=201)
def acknowledge_alarm(alarm_id: str, note: str | None = None, user: UserContext = Depends(current_user)) -> dict[str, Any]:
    with SessionLocal() as db:
        alarm=db.get(AlarmEvent,alarm_id)
        if not alarm or not user.can_access_factory(alarm.tenant_id,alarm.factory_id): raise HTTPException(404,"Alarm not found")
        if not user.can(alarm.tenant_id,"alarm:ack"): raise HTTPException(403,"Alarm acknowledgement permission required")
        ack=AlarmAcknowledgement(tenant_id=alarm.tenant_id,alarm_event_id=alarm.id,user_id=user.subject,note=note)
        db.add(ack); db.add(AuditLog(tenant_id=alarm.tenant_id,user_id=user.subject,action="alarm.acknowledged",resource_type="alarm",resource_id=alarm.id))
        db.commit()
        return {"id":ack.id,"alarm_id":alarm.id,"acknowledged_at":_utc_iso(ack.acknowledged_at),"note":ack.note,
                "machine_alarm_reset":False}

@app.websocket("/api/ws/telemetry")
async def telemetry_ws(ws: WebSocket, token: str = Query(default="")) -> None:
    # Query credentials are only supported by legacy local demo clients.
    local = APP_ENV in {"local", "test", "demo"}
    allowed_origin = os.getenv("ERPSON_PUBLIC_ORIGIN", "").rstrip("/")
    origin = ws.headers.get("origin")
    if (not local and ws.query_params) or (allowed_origin and origin != allowed_origin):
        await ws.close(code=1008)
        return
    framed = not token
    try:
        if framed:
            await ws.accept()
            frame = await asyncio.wait_for(ws.receive(), timeout=5)
            token = frame.get("text", "")
            if not token or len(token) > 8192:
                await ws.close(code=1008)
                return
        user = await websocket_user(ws, token)
        await hub.connect(ws, user, accepted=framed)
        if ws not in hub.clients:
            return
        if framed:
            await ws.send_json({"type": "authenticated"})
        while True:
            await ws.receive_text()
    except (HTTPException, asyncio.TimeoutError):
        await ws.close(code=1008)
    except WebSocketDisconnect:
        pass
    finally:
        hub.disconnect(ws)
