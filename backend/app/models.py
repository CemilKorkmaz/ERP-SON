"""Core multi-tenant SQLAlchemy schema used by Alembic and the API."""
from __future__ import annotations
import uuid
from datetime import datetime, timezone
from sqlalchemy import (Boolean, CheckConstraint, DateTime, ForeignKey, ForeignKeyConstraint,
                        Index, Integer, JSON, Numeric, String, Text, UniqueConstraint)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from .database import Base

JSON_VALUE = JSON().with_variant(JSONB, "postgresql")
def new_id() -> str: return str(uuid.uuid4())
def utcnow() -> datetime: return datetime.now(timezone.utc)

class Tenant(Base):
    __tablename__ = "tenants"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    slug: Mapped[str] = mapped_column(String(80), unique=True, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

class Profile(Base):
    """Application profile keyed by Supabase Auth auth.users.id (UUID string)."""
    __tablename__ = "profiles"
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    email: Mapped[str | None] = mapped_column(String(320))
    display_name: Mapped[str | None] = mapped_column(String(200))
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    is_platform_admin: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

class Permission(Base):
    __tablename__ = "permissions"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    code: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)

class Role(Base):
    __tablename__ = "roles"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str | None] = mapped_column(ForeignKey("tenants.id", ondelete="CASCADE"))
    code: Mapped[str] = mapped_column(String(80), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    is_system: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    __table_args__ = (UniqueConstraint("tenant_id", "code", name="uq_roles_tenant_code"), UniqueConstraint("tenant_id", "id", name="uq_roles_tenant_id"))

class RolePermission(Base):
    __tablename__ = "role_permissions"
    role_id: Mapped[str] = mapped_column(ForeignKey("roles.id", ondelete="CASCADE"), primary_key=True)
    permission_id: Mapped[str] = mapped_column(ForeignKey("permissions.id", ondelete="CASCADE"), primary_key=True)

class TenantMembership(Base):
    __tablename__ = "tenant_memberships"
    tenant_id: Mapped[str] = mapped_column(ForeignKey("tenants.id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[str] = mapped_column(ForeignKey("profiles.id", ondelete="CASCADE"), primary_key=True)
    role_id: Mapped[str] = mapped_column(String(36), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="active", nullable=False)
    invited_by: Mapped[str | None] = mapped_column(ForeignKey("profiles.id", ondelete="SET NULL"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    __table_args__ = (CheckConstraint("status IN ('invited','active','suspended')", name="ck_membership_status"), ForeignKeyConstraint(["tenant_id", "role_id"], ["roles.tenant_id", "roles.id"], ondelete="RESTRICT", name="fk_membership_tenant_role"))

class Factory(Base):
    __tablename__ = "factories"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    timezone: Mapped[str] = mapped_column(String(64), default="Europe/Istanbul", nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    __table_args__ = (UniqueConstraint("tenant_id", "id", name="uq_factories_tenant_id"), UniqueConstraint("tenant_id", "name", name="uq_factories_tenant_name"))

class FactoryAccess(Base):
    __tablename__ = "factory_access"
    tenant_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    factory_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_id: Mapped[str] = mapped_column(ForeignKey("profiles.id", ondelete="CASCADE"), primary_key=True)
    role_id: Mapped[str] = mapped_column(String(36), nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id"], ["factories.tenant_id", "factories.id"], ondelete="CASCADE", name="fk_factory_access_factory"), ForeignKeyConstraint(["tenant_id", "user_id"], ["tenant_memberships.tenant_id", "tenant_memberships.user_id"], ondelete="CASCADE", name="fk_factory_access_membership"), ForeignKeyConstraint(["tenant_id", "role_id"], ["roles.tenant_id", "roles.id"], ondelete="RESTRICT", name="fk_factory_access_role"), Index("ix_factory_access_user", "user_id", "tenant_id", "factory_id"))

class ProductionLine(Base):
    __tablename__ = "production_lines"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    name: Mapped[str] = mapped_column(String(180), nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id"], ["factories.tenant_id", "factories.id"], ondelete="CASCADE"), UniqueConstraint("tenant_id", "factory_id", "id", name="uq_lines_tenant_factory_id"), UniqueConstraint("tenant_id", "factory_id", "name", name="uq_lines_name"))

class Gateway(Base):
    __tablename__ = "gateways"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    credential_hash: Mapped[str | None] = mapped_column(String(128))
    software_version: Mapped[str | None] = mapped_column(String(40))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id"], ["factories.tenant_id", "factories.id"], ondelete="CASCADE"), UniqueConstraint("tenant_id", "id", name="uq_gateways_tenant_id"), UniqueConstraint("tenant_id", "factory_id", "id", name="uq_gateways_tenant_factory_id"), Index("ix_gateways_factory", "tenant_id", "factory_id"))

class PlcDevice(Base):
    __tablename__ = "plc_devices"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    gateway_id: Mapped[str] = mapped_column(String(36), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    protocol: Mapped[str] = mapped_column(String(32), default="opcua", nullable=False)
    endpoint: Mapped[str] = mapped_column(String(500), nullable=False)
    is_read_only: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id"], ["factories.tenant_id", "factories.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "gateway_id"], ["gateways.tenant_id", "gateways.factory_id", "gateways.id"], ondelete="CASCADE", name="fk_plc_gateway_factory"), UniqueConstraint("tenant_id", "factory_id", "id", name="uq_plc_tenant_factory_id"), UniqueConstraint("tenant_id", "id", name="uq_plc_tenant_id"), Index("ix_plc_devices_gateway", "tenant_id", "factory_id", "gateway_id"))

class Machine(Base):
    __tablename__ = "machines"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    production_line_id: Mapped[str | None] = mapped_column(String(36))
    gateway_id: Mapped[str | None] = mapped_column(String(36))
    plc_device_id: Mapped[str | None] = mapped_column(String(36))
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    machine_type: Mapped[str] = mapped_column(String(80), nullable=False)
    serial_number: Mapped[str | None] = mapped_column(String(100))
    manufacturer: Mapped[str | None] = mapped_column(String(160))
    capacity: Mapped[float | None] = mapped_column(Numeric(16, 4))
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id"], ["factories.tenant_id", "factories.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "production_line_id"], ["production_lines.tenant_id", "production_lines.factory_id", "production_lines.id"], ondelete="RESTRICT"), ForeignKeyConstraint(["tenant_id", "factory_id", "gateway_id"], ["gateways.tenant_id", "gateways.factory_id", "gateways.id"], ondelete="RESTRICT"), ForeignKeyConstraint(["tenant_id", "factory_id", "plc_device_id"], ["plc_devices.tenant_id", "plc_devices.factory_id", "plc_devices.id"], ondelete="RESTRICT"), UniqueConstraint("tenant_id", "factory_id", "id", name="uq_machines_tenant_factory_id"), UniqueConstraint("tenant_id", "id", name="uq_machines_tenant_id"), UniqueConstraint("tenant_id", "id", "plc_device_id", name="uq_machines_tenant_id_plc"), Index("ix_machines_tenant_factory", "tenant_id", "factory_id", "is_active"))

class Tag(Base):
    __tablename__ = "tags"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    display_name: Mapped[str] = mapped_column(String(180), nullable=False)
    data_type: Mapped[str] = mapped_column(String(40), nullable=False)
    unit: Mapped[str | None] = mapped_column(String(40))
    description: Mapped[str | None] = mapped_column(Text)
    sample_interval_ms: Mapped[int] = mapped_column(Integer, default=2000, nullable=False)
    scale: Mapped[float] = mapped_column(Numeric(12, 6), default=1, nullable=False)
    offset: Mapped[float] = mapped_column(Numeric(12, 6), default=0, nullable=False)
    history_enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "machine_id"], ["machines.tenant_id", "machines.id"], ondelete="CASCADE"), UniqueConstraint("tenant_id", "id", name="uq_tags_tenant_id"), UniqueConstraint("tenant_id", "machine_id", "name", name="uq_tags_machine_name"))

class TagMapping(Base):
    __tablename__ = "tag_mappings"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    tag_id: Mapped[str] = mapped_column(String(36), nullable=False)
    plc_device_id: Mapped[str] = mapped_column(String(36), nullable=False)
    node_id: Mapped[str] = mapped_column(String(500), nullable=False)
    mapping_version: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "machine_id"], ["machines.tenant_id", "machines.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "tag_id"], ["tags.tenant_id", "tags.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "machine_id", "plc_device_id"], ["machines.tenant_id", "machines.id", "machines.plc_device_id"], ondelete="CASCADE"), UniqueConstraint("tenant_id", "tag_id", name="uq_tag_mapping_tag"))

class Telemetry(Base):
    __tablename__ = "telemetry"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    message_id: Mapped[str] = mapped_column(String(36), unique=True, index=True)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    gateway_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    gateway_received_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    source: Mapped[str] = mapped_column(String(24), default="unknown", nullable=False)
    quality: Mapped[str] = mapped_column(String(24), default="GOOD", nullable=False)
    values_json: Mapped[dict] = mapped_column(JSON_VALUE, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "gateway_id"], ["gateways.tenant_id", "gateways.factory_id", "gateways.id"], ondelete="CASCADE"), Index("ix_telemetry_tenant_factory_machine_time", "tenant_id", "factory_id", "machine_id", "timestamp"), Index("ix_telemetry_tenant_time", "tenant_id", "timestamp"))

class TelemetryIngestionReceipt(Base):
    __tablename__ = "telemetry_ingestion_receipts"
    message_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    gateway_id: Mapped[str] = mapped_column(String(36), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    accepted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    disposition: Mapped[str] = mapped_column(String(24), default="inserted", nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id", "gateway_id"], ["gateways.tenant_id", "gateways.factory_id", "gateways.id"], ondelete="CASCADE"),)

class MachineLatestValue(Base):
    __tablename__ = "machine_latest_values"
    tenant_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    machine_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    gateway_id: Mapped[str] = mapped_column(String(36), nullable=False)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    message_id: Mapped[str] = mapped_column(String(36), nullable=False)
    quality: Mapped[str] = mapped_column(String(24), nullable=False)
    source: Mapped[str] = mapped_column(String(24), nullable=False)
    values_json: Mapped[dict] = mapped_column(JSON_VALUE, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "machine_id"], ["machines.tenant_id", "machines.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "gateway_id"], ["gateways.tenant_id", "gateways.factory_id", "gateways.id"], ondelete="CASCADE"))

class MachineStatusHistory(Base):
    __tablename__ = "machine_status_history"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    state: Mapped[str] = mapped_column(String(40), nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_message_id: Mapped[str | None] = mapped_column(String(36))
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "machine_id"], ["machines.tenant_id", "machines.id"], ondelete="CASCADE"), Index("ix_machine_status_timeline", "tenant_id", "machine_id", "started_at"))

class AlarmRule(Base):
    __tablename__ = "alarm_rules"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False)
    machine_id: Mapped[str | None] = mapped_column(String(36))
    tag_name: Mapped[str] = mapped_column(String(120), nullable=False)
    operator: Mapped[str] = mapped_column(String(12), nullable=False)
    threshold: Mapped[float] = mapped_column(Numeric(16, 4), nullable=False)
    severity: Mapped[str] = mapped_column(String(24), default="warning", nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "machine_id"], ["machines.tenant_id", "machines.id"], ondelete="CASCADE"),)

class AlarmEvent(Base):
    __tablename__ = "alarm_events"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    alarm_code: Mapped[str] = mapped_column(String(120), nullable=False)
    title: Mapped[str] = mapped_column(String(240), nullable=False)
    source: Mapped[str] = mapped_column(String(24), nullable=False)
    severity: Mapped[str] = mapped_column(String(24), default="warning", nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="active", nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    occurrence_count: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="CASCADE"), UniqueConstraint("tenant_id", "id", name="uq_alarm_events_tenant_id"), Index("ix_alarm_open", "tenant_id", "factory_id", "status", "started_at"))

class AlarmAcknowledgement(Base):
    __tablename__ = "alarm_acknowledgements"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    alarm_event_id: Mapped[str] = mapped_column(String(36), nullable=False)
    user_id: Mapped[str] = mapped_column(String(36), nullable=False)
    acknowledged_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    note: Mapped[str | None] = mapped_column(Text)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "alarm_event_id"], ["alarm_events.tenant_id", "alarm_events.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "user_id"], ["tenant_memberships.tenant_id", "tenant_memberships.user_id"], ondelete="RESTRICT", name="fk_alarm_ack_membership"), Index("ix_alarm_ack_user", "tenant_id", "user_id", "acknowledged_at"))

class ProductionOrder(Base):
    __tablename__ = "production_orders"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str | None] = mapped_column(String(36))
    order_number: Mapped[str] = mapped_column(String(80), nullable=False)
    product_type: Mapped[str] = mapped_column(String(120), nullable=False)
    alloy: Mapped[str | None] = mapped_column(String(80))
    target_quantity: Mapped[float | None] = mapped_column(Numeric(16, 4))
    actual_quantity: Mapped[float | None] = mapped_column(Numeric(16, 4))
    status: Mapped[str] = mapped_column(String(24), default="planned", nullable=False)
    planned_start: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    actual_start: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    actual_end: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_by: Mapped[str | None] = mapped_column(ForeignKey("profiles.id", ondelete="SET NULL"))
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id"], ["factories.tenant_id", "factories.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="RESTRICT"), UniqueConstraint("tenant_id", "factory_id", "id", name="uq_orders_tenant_factory_id"), UniqueConstraint("tenant_id", "id", name="uq_orders_tenant_id"), UniqueConstraint("tenant_id", "order_number", name="uq_orders_tenant_number"), Index("ix_orders_factory_status", "tenant_id", "factory_id", "status"))

class ProductionBatch(Base):
    __tablename__ = "production_batches"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    production_order_id: Mapped[str | None] = mapped_column(String(36))
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    batch_number: Mapped[str] = mapped_column(String(100), nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    target_quantity: Mapped[float | None] = mapped_column(Numeric(16, 4))
    actual_quantity: Mapped[float | None] = mapped_column(Numeric(16, 4))
    metadata_json: Mapped[dict] = mapped_column(JSON_VALUE, default=dict, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="CASCADE"), ForeignKeyConstraint(["tenant_id", "factory_id", "production_order_id"], ["production_orders.tenant_id", "production_orders.factory_id", "production_orders.id"], ondelete="RESTRICT", name="fk_batch_production_order_factory"), UniqueConstraint("tenant_id", "batch_number", name="uq_batches_tenant_number"), Index("ix_batches_factory_order", "tenant_id", "factory_id", "production_order_id"))

class EnergyReading(Base):
    __tablename__ = "energy_readings"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    meter_type: Mapped[str] = mapped_column(String(32), nullable=False)
    cumulative_value: Mapped[float | None] = mapped_column(Numeric(20, 6))
    instantaneous_value: Mapped[float | None] = mapped_column(Numeric(20, 6))
    unit: Mapped[str] = mapped_column(String(24), nullable=False)
    quality: Mapped[str] = mapped_column(String(24), default="GOOD", nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="CASCADE"), Index("ix_energy_machine_time", "tenant_id", "machine_id", "timestamp"))

class MaintenanceOrder(Base):
    __tablename__ = "maintenance_orders"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    factory_id: Mapped[str] = mapped_column(String(36), nullable=False)
    machine_id: Mapped[str] = mapped_column(String(36), nullable=False)
    title: Mapped[str] = mapped_column(String(240), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    priority: Mapped[str] = mapped_column(String(24), default="normal", nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="waiting", nullable=False)
    assigned_to: Mapped[str | None] = mapped_column(ForeignKey("profiles.id", ondelete="SET NULL"))
    planned_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "factory_id", "machine_id"], ["machines.tenant_id", "machines.factory_id", "machines.id"], ondelete="CASCADE"), UniqueConstraint("tenant_id", "id", name="uq_maintenance_orders_tenant_id"), Index("ix_maintenance_tenant_status", "tenant_id", "factory_id", "status"))

class MaintenanceRecord(Base):
    __tablename__ = "maintenance_records"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    maintenance_order_id: Mapped[str] = mapped_column(String(36), nullable=False)
    user_id: Mapped[str | None] = mapped_column(ForeignKey("profiles.id", ondelete="SET NULL"))
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    note: Mapped[str | None] = mapped_column(Text)
    storage_path: Mapped[str | None] = mapped_column(String(500))
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "maintenance_order_id"], ["maintenance_orders.tenant_id", "maintenance_orders.id"], ondelete="CASCADE", name="fk_maintenance_record_order_tenant"), Index("ix_maintenance_records_order", "tenant_id", "maintenance_order_id"))

class Notification(Base):
    __tablename__ = "notifications"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    user_id: Mapped[str] = mapped_column(String(36), nullable=False)
    kind: Mapped[str] = mapped_column(String(80), nullable=False)
    title: Mapped[str] = mapped_column(String(240), nullable=False)
    body: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    payload_json: Mapped[dict] = mapped_column(JSON_VALUE, default=dict, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "user_id"], ["tenant_memberships.tenant_id", "tenant_memberships.user_id"], ondelete="CASCADE", name="fk_notification_tenant_member"), Index("ix_notifications_user_created", "tenant_id", "user_id", "created_at"))

class AuditLog(Base):
    __tablename__ = "audit_logs"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str | None] = mapped_column(ForeignKey("tenants.id", ondelete="SET NULL"))
    user_id: Mapped[str | None] = mapped_column(ForeignKey("profiles.id", ondelete="SET NULL"))
    action: Mapped[str] = mapped_column(String(120), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(80), nullable=False)
    resource_id: Mapped[str | None] = mapped_column(String(36))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    details_json: Mapped[dict] = mapped_column(JSON_VALUE, default=dict, nullable=False)

class GatewayHealth(Base):
    __tablename__ = "gateway_health"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(36), nullable=False)
    gateway_id: Mapped[str] = mapped_column(String(36), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    online: Mapped[bool] = mapped_column(Boolean, nullable=False)
    pending_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    details_json: Mapped[dict] = mapped_column(JSON_VALUE, default=dict, nullable=False)
    __table_args__ = (ForeignKeyConstraint(["tenant_id", "gateway_id"], ["gateways.tenant_id", "gateways.id"], ondelete="CASCADE"), Index("ix_gateway_health_latest", "tenant_id", "gateway_id", "observed_at"))
