-- Running upgrade 769f6b8ac412 -> 91485b87d171

DO $$ BEGIN
IF EXISTS (SELECT 1 FROM notifications c WHERE NOT EXISTS (SELECT 1 FROM tenant_memberships p WHERE c.tenant_id = p.tenant_id AND c.user_id = p.user_id)) THEN RAISE EXCEPTION 'Tenant-integrity preflight failed for notifications'; END IF;
IF EXISTS (SELECT 1 FROM alarm_acknowledgements c WHERE NOT EXISTS (SELECT 1 FROM tenant_memberships p WHERE c.tenant_id = p.tenant_id AND c.user_id = p.user_id)) THEN RAISE EXCEPTION 'Tenant-integrity preflight failed for alarm_acknowledgements'; END IF;
IF EXISTS (SELECT 1 FROM maintenance_records c WHERE NOT EXISTS (SELECT 1 FROM maintenance_orders p WHERE c.tenant_id = p.tenant_id AND c.maintenance_order_id = p.id)) THEN RAISE EXCEPTION 'Tenant-integrity preflight failed for maintenance_records'; END IF;
IF EXISTS (SELECT 1 FROM plc_devices c WHERE NOT EXISTS (SELECT 1 FROM gateways p WHERE c.tenant_id = p.tenant_id AND c.factory_id = p.factory_id AND c.gateway_id = p.id)) THEN RAISE EXCEPTION 'Tenant-integrity preflight failed for plc_devices'; END IF;
IF EXISTS (SELECT 1 FROM production_batches c WHERE NOT EXISTS (SELECT 1 FROM production_orders p WHERE c.tenant_id = p.tenant_id AND c.factory_id = p.factory_id AND c.production_order_id = p.id)) THEN RAISE EXCEPTION 'Tenant-integrity preflight failed for production_batches'; END IF;
END $$;

ALTER TABLE telemetry_ingestion_receipts ADD COLUMN payload_hash VARCHAR(64);

UPDATE telemetry_ingestion_receipts SET payload_hash = '0000000000000000000000000000000000000000000000000000000000000000' WHERE payload_hash IS NULL;

ALTER TABLE telemetry_ingestion_receipts ALTER COLUMN payload_hash SET NOT NULL;

DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='uq_tags_tenant_id' AND conrelid='tags'::regclass) THEN ALTER TABLE tags ADD CONSTRAINT uq_tags_tenant_id UNIQUE (tenant_id, id); END IF; END $$;

ALTER TABLE maintenance_orders ADD CONSTRAINT uq_maintenance_orders_tenant_id UNIQUE (tenant_id, id);

ALTER TABLE production_orders ADD CONSTRAINT uq_orders_tenant_factory_id UNIQUE (tenant_id, factory_id, id);

ALTER TABLE notifications DROP CONSTRAINT notifications_user_id_fkey;

ALTER TABLE notifications ADD CONSTRAINT fk_notification_tenant_member FOREIGN KEY(tenant_id, user_id) REFERENCES tenant_memberships (tenant_id, user_id) ON DELETE CASCADE;

ALTER TABLE alarm_acknowledgements DROP CONSTRAINT alarm_acknowledgements_user_id_fkey;

ALTER TABLE alarm_acknowledgements ADD CONSTRAINT fk_alarm_ack_membership FOREIGN KEY(tenant_id, user_id) REFERENCES tenant_memberships (tenant_id, user_id) ON DELETE RESTRICT;

ALTER TABLE maintenance_records DROP CONSTRAINT maintenance_records_maintenance_order_id_fkey;

ALTER TABLE maintenance_records ADD CONSTRAINT fk_maintenance_record_order_tenant FOREIGN KEY(tenant_id, maintenance_order_id) REFERENCES maintenance_orders (tenant_id, id) ON DELETE CASCADE;

ALTER TABLE plc_devices DROP CONSTRAINT plc_devices_tenant_id_gateway_id_fkey;

ALTER TABLE plc_devices ADD CONSTRAINT fk_plc_gateway_factory FOREIGN KEY(tenant_id, factory_id, gateway_id) REFERENCES gateways (tenant_id, factory_id, id) ON DELETE CASCADE;

ALTER TABLE production_batches DROP CONSTRAINT production_batches_tenant_id_production_order_id_fkey;

ALTER TABLE production_batches ADD CONSTRAINT fk_batch_production_order_factory FOREIGN KEY(tenant_id, factory_id, production_order_id) REFERENCES production_orders (tenant_id, factory_id, id) ON DELETE RESTRICT;

CREATE INDEX ix_alarm_ack_user ON alarm_acknowledgements (tenant_id, user_id, acknowledged_at);

CREATE INDEX ix_maintenance_records_order ON maintenance_records (tenant_id, maintenance_order_id);

CREATE INDEX ix_plc_devices_gateway ON plc_devices (tenant_id, factory_id, gateway_id);

CREATE INDEX ix_batches_factory_order ON production_batches (tenant_id, factory_id, production_order_id);

UPDATE alembic_version SET version_num='91485b87d171' WHERE alembic_version.version_num = '769f6b8ac412';

COMMIT;
