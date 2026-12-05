"""Small, auditable cloud API for telemetry, history and live updates.

SQLite is the local default; set DATABASE_URL to PostgreSQL for deployments.
This service is monitoring-only: it exposes no PLC write/control API.
"""
from __future__ import annotations

import json
import os
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import DateTime, Integer, String, Text, create_engine, select, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./industrial_erp.db")
_CONNECT_ARGS = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=_CONNECT_ARGS, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)

class Base(DeclarativeBase):
    pass

class Telemetry(Base):
    __tablename__ = "telemetry"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    message_id: Mapped[str] = mapped_column(String(36), unique=True, index=True)
    tenant_id: Mapped[str] = mapped_column(String(100), index=True)
    factory_id: Mapped[str] = mapped_column(String(100), index=True)
    gateway_id: Mapped[str] = mapped_column(String(100), index=True)
    machine_id: Mapped[str] = mapped_column(String(100), index=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    gateway_received_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    source: Mapped[str] = mapped_column(String(24), default="unknown")
    quality: Mapped[str] = mapped_column(String(24), default="GOOD")
    values_json: Mapped[str] = mapped_column(Text)

Base.metadata.create_all(engine)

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

class Hub:
    def __init__(self) -> None:
        self.clients: dict[WebSocket, str] = {}
    async def connect(self, ws: WebSocket, tenant_id: str) -> None:
        await ws.accept(); self.clients[ws] = tenant_id
    def disconnect(self, ws: WebSocket) -> None:
        self.clients.pop(ws, None)
    async def publish(self, payload: dict[str, Any]) -> None:
        dead = []
        tenant_id = payload.get("data", {}).get("tenant_id")
        for client, allowed_tenant in tuple(self.clients.items()):
            if tenant_id != allowed_tenant: continue
            try: await client.send_json(payload)
            except Exception: dead.append(client)
        for client in dead: self.disconnect(client)

hub = Hub()
class MqttAckListener:
    """API-process subscriber republishes worker-committed MQTT messages to WebSocket clients."""
    def __init__(self) -> None:
        self.loop = None
        self.client = None
    def start(self) -> None:
        if os.getenv("MQTT_ACK_LISTENER_ENABLED", "false").lower() != "true": return
        import paho.mqtt.client as mqtt
        self.loop = asyncio.get_running_loop()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="erp-api-ack-listener")
        if os.getenv("MQTT_USERNAME"): self.client.username_pw_set(os.environ["MQTT_USERNAME"], os.getenv("MQTT_PASSWORD"))
        if os.getenv("MQTT_TLS_CA"): self.client.tls_set(ca_certs=os.environ["MQTT_TLS_CA"])
        self.client.on_connect = lambda client, _ud, _flags, rc, _props: client.subscribe("v1/+/+/+/ingestion-ack", qos=1) if rc == 0 else None
        self.client.on_message = self._on_message
        self.client.connect_async(os.getenv("MQTT_HOST", "127.0.0.1"), int(os.getenv("MQTT_PORT", "1883")), 30)
        self.client.loop_start()
    def _on_message(self, _client, _userdata, message) -> None:
        try:
            ack = json.loads(message.payload)
            if not ack.get("accepted") or not ack.get("message_id"): return
            parts = message.topic.split("/")
            if len(parts) != 5 or parts[0] != "v1" or parts[4] != "ingestion-ack": return
            _v, tenant, factory, gateway, _kind = parts
            with SessionLocal() as db:
                row = db.scalar(select(Telemetry).where(Telemetry.message_id == ack["message_id"],
                    Telemetry.tenant_id == tenant, Telemetry.factory_id == factory, Telemetry.gateway_id == gateway))
                if row is None: return
                payload = _serialize(row)
            if self.loop and not self.loop.is_closed():
                asyncio.run_coroutine_threadsafe(hub.publish({"type":"telemetry","data":payload}), self.loop)
        except Exception as exc: print(f"Rejected MQTT ingestion ACK: {exc}")
    def stop(self) -> None:
        if self.client: self.client.loop_stop(); self.client.disconnect()

mqtt_ack_listener = MqttAckListener()

@asynccontextmanager
async def lifespan(_app):
    mqtt_ack_listener.start()
    try: yield
    finally: mqtt_ack_listener.stop()

app = FastAPI(title="Industrial ERP Telemetry API", version="0.1.0",
              description="Monitoring API; physical PLC writes are intentionally unsupported.", lifespan=lifespan)

# Demo credentials are local-only. Production deployments must replace this with an IdP/OIDC integration.
DEMO_USERS = {
    os.getenv("DEMO_VIEWER_TOKEN", "demo-viewer-token"): ("viewer", "demo-tenant"),
    os.getenv("DEMO_OPERATOR_TOKEN", "demo-operator-token"): ("operator", "demo-tenant"),
    os.getenv("DEMO_ADMIN_TOKEN", "demo-admin-token"): ("admin", "demo-tenant"),
}
GATEWAY_TOKEN = os.getenv("GATEWAY_TOKEN", "demo-gateway-token")
try:
    _gateway_allowlist = json.dumps({"demo-tenant/demo-factory/demo-gateway": GATEWAY_TOKEN})
    AUTHORIZED_GATEWAYS = json.loads(os.getenv("AUTHORIZED_GATEWAYS", _gateway_allowlist))
except json.JSONDecodeError as exc:
    raise RuntimeError("AUTHORIZED_GATEWAYS must be a JSON object") from exc

async def current_user(authorization: str | None = Header(default=None)) -> tuple[str, str]:
    token = authorization.removeprefix("Bearer ") if authorization else ""
    user = DEMO_USERS.get(token)
    if not user: raise HTTPException(401, "Geçersiz veya eksik oturum")
    return user

def require_tenant(user: tuple[str, str], tenant_id: str) -> None:
    if user[0] != "admin" and user[1] != tenant_id:
        raise HTTPException(404, "Kayıt bulunamadı")

def _utc_iso(value: datetime | None) -> str | None:
    if value is None: return None
    if value.tzinfo is None: value = value.replace(tzinfo=timezone.utc)  # SQLite drops tzinfo on storage.
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

def _serialize(row: Telemetry) -> dict[str, Any]:
    return {"message_id": row.message_id, "tenant_id": row.tenant_id, "factory_id": row.factory_id,
            "gateway_id": row.gateway_id, "machine_id": row.machine_id,
            "timestamp": _utc_iso(row.timestamp), "gateway_received_at": _utc_iso(row.gateway_received_at),
            "received_at": _utc_iso(row.received_at),
            "source": row.source, "quality": row.quality, "values": json.loads(row.values_json)}

async def persist(payload: TelemetryIn) -> bool:
    """Return True only on durable insert; duplicate message IDs are idempotent."""
    with SessionLocal() as db:
        existing = db.scalar(select(Telemetry.id).where(Telemetry.message_id == str(payload.message_id)))
        if existing: return False
        row = Telemetry(message_id=str(payload.message_id), tenant_id=payload.tenant_id,
            factory_id=payload.factory_id, gateway_id=payload.gateway_id, machine_id=payload.machine_id,
            timestamp=payload.timestamp, gateway_received_at=payload.gateway_received_at or datetime.now(timezone.utc),
            source=payload.source, quality=payload.quality,
            values_json=json.dumps(payload.values, allow_nan=False))
        db.add(row)
        try: db.commit()
        except Exception:
            db.rollback()
            # Handles the concurrent duplicate race via the unique constraint.
            if db.scalar(select(Telemetry.id).where(Telemetry.message_id == str(payload.message_id))): return False
            raise
        return True

async def ingest(payload: TelemetryIn) -> dict[str, Any]:
    created = await persist(payload)
    if created: await hub.publish({"type": "telemetry", "data": payload.model_dump(mode="json")})
    return {"accepted": True, "duplicate": not created, "message_id": str(payload.message_id)}

@app.get("/health")
def health() -> dict[str, str]:
    try:
        with engine.connect() as conn: conn.execute(text("SELECT 1"))
    except Exception as exc: raise HTTPException(503, "Database unavailable") from exc
    return {"status": "ok", "database": "connected"}

@app.post("/api/telemetry/ingest")
async def ingest_rest(payload: TelemetryIn, x_gateway_token: str | None = Header(default=None)) -> dict[str, Any]:
    identity = f"{payload.tenant_id}/{payload.factory_id}/{payload.gateway_id}"
    if not x_gateway_token or AUTHORIZED_GATEWAYS.get(identity) != x_gateway_token:
        raise HTTPException(401, "Gateway kimlik doğrulaması başarısız")
    return await ingest(payload)

@app.get("/api/machines")
def machines(user: tuple[str, str] = Depends(current_user)) -> list[dict[str, Any]]:
    with SessionLocal() as db:
        rows = db.scalars(select(Telemetry).where(Telemetry.tenant_id == user[1]).order_by(Telemetry.timestamp.desc())).all()
    latest: dict[str, Telemetry] = {}
    for row in rows: latest.setdefault(row.machine_id, row)
    return [{"machine_id": r.machine_id, "factory_id": r.factory_id, "gateway_id": r.gateway_id,
             "timestamp": _utc_iso(r.timestamp), "source": r.source, "quality": r.quality,
             "values": json.loads(r.values_json)} for r in latest.values()]

@app.get("/api/telemetry/history")
def history(machine_id: str = Query(min_length=1), limit: int = Query(300, ge=1, le=5000),
           user: tuple[str, str] = Depends(current_user)) -> list[dict[str, Any]]:
    with SessionLocal() as db:
        rows = db.scalars(select(Telemetry).where(Telemetry.tenant_id == user[1], Telemetry.machine_id == machine_id)
                          .order_by(Telemetry.timestamp.desc()).limit(limit)).all()
    return [_serialize(r) for r in reversed(rows)]

@app.get("/api/alarms")
def alarms(user: tuple[str, str] = Depends(current_user)) -> list[dict[str, Any]]:
    with SessionLocal() as db:
        rows = db.scalars(select(Telemetry).where(Telemetry.tenant_id == user[1]).order_by(Telemetry.timestamp.desc()).limit(500)).all()
    latest: dict[str, Telemetry] = {}
    for row in rows: latest.setdefault(row.machine_id, row)
    results = []
    for r in latest.values():
        v = json.loads(r.values_json)
        if v.get("alarm_active") or v.get("fault"):
            results.append({"machine_id": r.machine_id, "timestamp": _utc_iso(r.timestamp), "source": r.source,
                            "severity": "warning", "values": v})
    return results

@app.websocket("/api/ws/telemetry")
async def telemetry_ws(ws: WebSocket, token: str = Query(default="")) -> None:
    # Read-only live stream; tenant-scoped token validation matches REST demo auth.
    if token not in DEMO_USERS:
        await ws.close(code=1008); return
    await hub.connect(ws, DEMO_USERS[token][1])
    try:
        while True: await ws.receive_text()  # client ping / connection lifetime
    except WebSocketDisconnect: hub.disconnect(ws)
