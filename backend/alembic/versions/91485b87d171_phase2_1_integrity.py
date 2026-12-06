"""Add tenant-consistent relationships and payload-bound ingestion receipts.

Revision ID: 91485b87d171
Revises: 769f6b8ac412
"""
from alembic import context, op
import sqlalchemy as sa

revision = "91485b87d171"
down_revision = "769f6b8ac412"
branch_labels = None
depends_on = None

NAMING = {"fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s"}


def _validate_existing_data(bind):
    checks = [
        ("notifications", "tenant_id, user_id", "tenant_memberships", "tenant_id, user_id"),
        ("alarm_acknowledgements", "tenant_id, user_id", "tenant_memberships", "tenant_id, user_id"),
        ("maintenance_records", "tenant_id, maintenance_order_id", "maintenance_orders", "tenant_id, id"),
        ("plc_devices", "tenant_id, factory_id, gateway_id", "gateways", "tenant_id, factory_id, id"),
        ("production_batches", "tenant_id, factory_id, production_order_id", "production_orders", "tenant_id, factory_id, id"),
    ]
    for child, child_cols, parent, parent_cols in checks:
        left = child_cols.split(", ")
        right = parent_cols.split(", ")
        predicate = " AND ".join(f"p.{r}=c.{l}" for l, r in zip(left, right))
        missing = bind.execute(sa.text(
            f"SELECT count(*) FROM {child} c WHERE NOT EXISTS (SELECT 1 FROM {parent} p WHERE {predicate})"
        )).scalar_one()
        if missing:
            raise RuntimeError(f"Cannot add tenant-integrity constraint: {child} has {missing} rows without matching {parent}")


def _preflight_sql():
    checks = [
        ("notifications", "c.tenant_id = p.tenant_id AND c.user_id = p.user_id", "tenant_memberships"),
        ("alarm_acknowledgements", "c.tenant_id = p.tenant_id AND c.user_id = p.user_id", "tenant_memberships"),
        ("maintenance_records", "c.tenant_id = p.tenant_id AND c.maintenance_order_id = p.id", "maintenance_orders"),
        ("plc_devices", "c.tenant_id = p.tenant_id AND c.factory_id = p.factory_id AND c.gateway_id = p.id", "gateways"),
        ("production_batches", "c.tenant_id = p.tenant_id AND c.factory_id = p.factory_id AND c.production_order_id = p.id", "production_orders"),
    ]
    lines=["DO $$ BEGIN"]
    for child, predicate, parent in checks:
        lines.append(f"IF EXISTS (SELECT 1 FROM {child} c WHERE NOT EXISTS (SELECT 1 FROM {parent} p WHERE {predicate})) THEN RAISE EXCEPTION 'Tenant-integrity preflight failed for {child}'; END IF;")
    lines.append("END $$")
    return "\n".join(lines)


def _legacy_fk_name(bind, table, columns, generated_sqlite_name):
    # PostgreSQL assigned these names to the original unnamed constraints. SQLite
    # reflection exposes no names; batch naming convention creates these aliases.
    if bind.dialect.name == "sqlite":
        return generated_sqlite_name
    pg_names = {
        ("notifications", ("user_id",)): "notifications_user_id_fkey",
        ("alarm_acknowledgements", ("user_id",)): "alarm_acknowledgements_user_id_fkey",
        ("maintenance_records", ("maintenance_order_id",)): "maintenance_records_maintenance_order_id_fkey",
        ("plc_devices", ("tenant_id", "gateway_id")): "plc_devices_tenant_id_gateway_id_fkey",
        ("production_batches", ("tenant_id", "production_order_id")): "production_batches_tenant_id_production_order_id_fkey",
    }
    return pg_names[(table, tuple(columns))]


def upgrade():
    bind = op.get_bind()
    if not context.is_offline_mode():
        _validate_existing_data(bind)
    if context.is_offline_mode() or bind.dialect.name == "postgresql":
        op.execute(_preflight_sql())
    # Legacy receipts predate payload binding. Mark them unverified instead of
    # fabricating a digest: the application refuses to ACK a retry for these IDs.
    op.add_column("telemetry_ingestion_receipts", sa.Column("payload_hash", sa.String(64), nullable=True))
    op.execute("UPDATE telemetry_ingestion_receipts SET payload_hash = '" + "0" * 64 + "' WHERE payload_hash IS NULL")
    with op.batch_alter_table("telemetry_ingestion_receipts") as batch:
        batch.alter_column("payload_hash", existing_type=sa.String(64), nullable=False)

    if context.is_offline_mode():
        op.execute("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='uq_tags_tenant_id' AND conrelid='tags'::regclass) THEN ALTER TABLE tags ADD CONSTRAINT uq_tags_tenant_id UNIQUE (tenant_id, id); END IF; END $$")
    else:
        tag_uniques = sa.inspect(bind).get_unique_constraints("tags")
        if not any(tuple(item.get("column_names") or ()) == ("tenant_id", "id") for item in tag_uniques):
            with op.batch_alter_table("tags", naming_convention=NAMING) as batch:
                batch.create_unique_constraint("uq_tags_tenant_id", ["tenant_id", "id"])

    with op.batch_alter_table("maintenance_orders", naming_convention=NAMING) as batch:
        batch.create_unique_constraint("uq_maintenance_orders_tenant_id", ["tenant_id", "id"])
    with op.batch_alter_table("production_orders", naming_convention=NAMING) as batch:
        batch.create_unique_constraint("uq_orders_tenant_factory_id", ["tenant_id", "factory_id", "id"])

    # Existing inconsistent rows make this migration fail rather than being modified or deleted.
    with op.batch_alter_table("notifications", naming_convention=NAMING) as batch:
        batch.drop_constraint(_legacy_fk_name(bind, "notifications", ["user_id"], "fk_notifications_user_id_profiles"), type_="foreignkey")
        batch.create_foreign_key("fk_notification_tenant_member", "tenant_memberships",
            ["tenant_id", "user_id"], ["tenant_id", "user_id"], ondelete="CASCADE")
    with op.batch_alter_table("alarm_acknowledgements", naming_convention=NAMING) as batch:
        batch.drop_constraint(_legacy_fk_name(bind, "alarm_acknowledgements", ["user_id"], "fk_alarm_acknowledgements_user_id_profiles"), type_="foreignkey")
        batch.create_foreign_key("fk_alarm_ack_membership", "tenant_memberships",
            ["tenant_id", "user_id"], ["tenant_id", "user_id"], ondelete="RESTRICT")
    with op.batch_alter_table("maintenance_records", naming_convention=NAMING) as batch:
        batch.drop_constraint(_legacy_fk_name(bind, "maintenance_records", ["maintenance_order_id"], "fk_maintenance_records_maintenance_order_id_maintenance_orders"), type_="foreignkey")
        batch.create_foreign_key("fk_maintenance_record_order_tenant", "maintenance_orders",
            ["tenant_id", "maintenance_order_id"], ["tenant_id", "id"], ondelete="CASCADE")
    with op.batch_alter_table("plc_devices", naming_convention=NAMING) as batch:
        batch.drop_constraint(_legacy_fk_name(bind, "plc_devices", ["tenant_id", "gateway_id"], "fk_plc_devices_tenant_id_gateways"), type_="foreignkey")
        batch.create_foreign_key("fk_plc_gateway_factory", "gateways",
            ["tenant_id", "factory_id", "gateway_id"], ["tenant_id", "factory_id", "id"], ondelete="CASCADE")
    with op.batch_alter_table("production_batches", naming_convention=NAMING) as batch:
        batch.drop_constraint(_legacy_fk_name(bind, "production_batches", ["tenant_id", "production_order_id"], "fk_production_batches_tenant_id_production_orders"), type_="foreignkey")
        batch.create_foreign_key("fk_batch_production_order_factory", "production_orders",
            ["tenant_id", "factory_id", "production_order_id"],
            ["tenant_id", "factory_id", "id"], ondelete="RESTRICT")

    op.create_index("ix_alarm_ack_user", "alarm_acknowledgements", ["tenant_id", "user_id", "acknowledged_at"])
    op.create_index("ix_maintenance_records_order", "maintenance_records", ["tenant_id", "maintenance_order_id"])
    op.create_index("ix_plc_devices_gateway", "plc_devices", ["tenant_id", "factory_id", "gateway_id"])
    op.create_index("ix_batches_factory_order", "production_batches", ["tenant_id", "factory_id", "production_order_id"])


def downgrade():
    raise RuntimeError("Phase 2.1 integrity migration is forward-only; restore from a reviewed backup instead")
