CREATE TABLE alembic_version (
    version_num VARCHAR(32) NOT NULL,
    CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num)
);

-- Running upgrade  -> fbaabff3dbfd

CREATE TABLE permissions (
    id VARCHAR(36) NOT NULL,
    code VARCHAR(100) NOT NULL,
    description TEXT,
    PRIMARY KEY (id),
    UNIQUE (code)
);

CREATE TABLE profiles (
    id VARCHAR(36) NOT NULL,
    email VARCHAR(320),
    display_name VARCHAR(200),
    is_active BOOLEAN NOT NULL,
    is_platform_admin BOOLEAN NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE tenants (
    id VARCHAR(36) NOT NULL,
    name VARCHAR(200) NOT NULL,
    slug VARCHAR(80) NOT NULL,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (id),
    UNIQUE (slug)
);

CREATE TABLE audit_logs (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36),
    user_id VARCHAR(36),
    action VARCHAR(120) NOT NULL,
    resource_type VARCHAR(80) NOT NULL,
    resource_id VARCHAR(36),
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
    details_json JSONB NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id) REFERENCES tenants (id) ON DELETE SET NULL,
    FOREIGN KEY(user_id) REFERENCES profiles (id) ON DELETE SET NULL
);

CREATE TABLE factories (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    name VARCHAR(200) NOT NULL,
    timezone VARCHAR(64) NOT NULL,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id) REFERENCES tenants (id) ON DELETE CASCADE,
    CONSTRAINT uq_factories_tenant_id UNIQUE (tenant_id, id),
    CONSTRAINT uq_factories_tenant_name UNIQUE (tenant_id, name)
);

CREATE INDEX ix_factories_tenant_id ON factories (tenant_id);

CREATE TABLE notifications (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36) NOT NULL,
    kind VARCHAR(80) NOT NULL,
    title VARCHAR(240) NOT NULL,
    body TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    read_at TIMESTAMP WITH TIME ZONE,
    payload_json JSONB NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(user_id) REFERENCES profiles (id) ON DELETE CASCADE
);

CREATE INDEX ix_notifications_user_created ON notifications (tenant_id, user_id, created_at);

CREATE TABLE roles (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36),
    code VARCHAR(80) NOT NULL,
    name VARCHAR(160) NOT NULL,
    is_system BOOLEAN NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id) REFERENCES tenants (id) ON DELETE CASCADE,
    CONSTRAINT uq_roles_tenant_code UNIQUE (tenant_id, code),
    CONSTRAINT uq_roles_tenant_id UNIQUE (tenant_id, id)
);

CREATE TABLE gateways (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    name VARCHAR(160) NOT NULL,
    credential_hash VARCHAR(128),
    software_version VARCHAR(40),
    revoked_at TIMESTAMP WITH TIME ZONE,
    last_seen_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id) REFERENCES factories (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_gateways_tenant_factory_id UNIQUE (tenant_id, factory_id, id),
    CONSTRAINT uq_gateways_tenant_id UNIQUE (tenant_id, id)
);

CREATE INDEX ix_gateways_factory ON gateways (tenant_id, factory_id);

CREATE TABLE production_lines (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    name VARCHAR(180) NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id) REFERENCES factories (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_lines_tenant_factory_id UNIQUE (tenant_id, factory_id, id),
    CONSTRAINT uq_lines_name UNIQUE (tenant_id, factory_id, name)
);

CREATE TABLE role_permissions (
    role_id VARCHAR(36) NOT NULL,
    permission_id VARCHAR(36) NOT NULL,
    PRIMARY KEY (role_id, permission_id),
    FOREIGN KEY(permission_id) REFERENCES permissions (id) ON DELETE CASCADE,
    FOREIGN KEY(role_id) REFERENCES roles (id) ON DELETE CASCADE
);

CREATE TABLE tenant_memberships (
    tenant_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36) NOT NULL,
    role_id VARCHAR(36) NOT NULL,
    status VARCHAR(24) NOT NULL,
    invited_by VARCHAR(36),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (tenant_id, user_id),
    CONSTRAINT ck_membership_status CHECK (status IN ('invited','active','suspended')),
    FOREIGN KEY(invited_by) REFERENCES profiles (id) ON DELETE SET NULL,
    CONSTRAINT fk_membership_tenant_role FOREIGN KEY(tenant_id, role_id) REFERENCES roles (tenant_id, id) ON DELETE RESTRICT,
    FOREIGN KEY(tenant_id) REFERENCES tenants (id) ON DELETE CASCADE,
    FOREIGN KEY(user_id) REFERENCES profiles (id) ON DELETE CASCADE
);

CREATE TABLE factory_access (
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36) NOT NULL,
    role_id VARCHAR(36) NOT NULL,
    PRIMARY KEY (tenant_id, factory_id, user_id),
    CONSTRAINT fk_factory_access_factory FOREIGN KEY(tenant_id, factory_id) REFERENCES factories (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT fk_factory_access_role FOREIGN KEY(tenant_id, role_id) REFERENCES roles (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_factory_access_membership FOREIGN KEY(tenant_id, user_id) REFERENCES tenant_memberships (tenant_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY(user_id) REFERENCES profiles (id) ON DELETE CASCADE
);

CREATE INDEX ix_factory_access_user ON factory_access (user_id, tenant_id, factory_id);

CREATE TABLE gateway_health (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    gateway_id VARCHAR(36) NOT NULL,
    observed_at TIMESTAMP WITH TIME ZONE NOT NULL,
    online BOOLEAN NOT NULL,
    pending_count INTEGER NOT NULL,
    details_json JSONB NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, gateway_id) REFERENCES gateways (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX ix_gateway_health_latest ON gateway_health (tenant_id, gateway_id, observed_at);

CREATE TABLE plc_devices (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    gateway_id VARCHAR(36) NOT NULL,
    name VARCHAR(160) NOT NULL,
    protocol VARCHAR(32) NOT NULL,
    endpoint VARCHAR(500) NOT NULL,
    is_read_only BOOLEAN NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id) REFERENCES factories (tenant_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, gateway_id) REFERENCES gateways (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_plc_tenant_factory_id UNIQUE (tenant_id, factory_id, id),
    CONSTRAINT uq_plc_tenant_id UNIQUE (tenant_id, id)
);

CREATE TABLE telemetry_ingestion_receipts (
    message_id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    gateway_id VARCHAR(36) NOT NULL,
    accepted_at TIMESTAMP WITH TIME ZONE NOT NULL,
    disposition VARCHAR(24) NOT NULL,
    PRIMARY KEY (message_id),
    FOREIGN KEY(tenant_id, factory_id, gateway_id) REFERENCES gateways (tenant_id, factory_id, id) ON DELETE CASCADE
);

CREATE TABLE machines (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    production_line_id VARCHAR(36),
    gateway_id VARCHAR(36),
    plc_device_id VARCHAR(36),
    name VARCHAR(200) NOT NULL,
    machine_type VARCHAR(80) NOT NULL,
    serial_number VARCHAR(100),
    manufacturer VARCHAR(160),
    capacity NUMERIC(16, 4),
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id, gateway_id) REFERENCES gateways (tenant_id, factory_id, id) ON DELETE RESTRICT,
    FOREIGN KEY(tenant_id, factory_id, plc_device_id) REFERENCES plc_devices (tenant_id, factory_id, id) ON DELETE RESTRICT,
    FOREIGN KEY(tenant_id, factory_id, production_line_id) REFERENCES production_lines (tenant_id, factory_id, id) ON DELETE RESTRICT,
    FOREIGN KEY(tenant_id, factory_id) REFERENCES factories (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_machines_tenant_factory_id UNIQUE (tenant_id, factory_id, id),
    CONSTRAINT uq_machines_tenant_id_plc UNIQUE (tenant_id, id, plc_device_id),
    CONSTRAINT uq_machines_tenant_id UNIQUE (tenant_id, id)
);

CREATE INDEX ix_machines_tenant_factory ON machines (tenant_id, factory_id, is_active);

CREATE INDEX ix_machines_tenant_id ON machines (tenant_id);

CREATE TABLE alarm_events (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    alarm_code VARCHAR(120) NOT NULL,
    title VARCHAR(240) NOT NULL,
    source VARCHAR(24) NOT NULL,
    severity VARCHAR(24) NOT NULL,
    status VARCHAR(24) NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL,
    last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
    ended_at TIMESTAMP WITH TIME ZONE,
    occurrence_count INTEGER NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_alarm_events_tenant_id UNIQUE (tenant_id, id)
);

CREATE INDEX ix_alarm_open ON alarm_events (tenant_id, factory_id, status, started_at);

CREATE TABLE alarm_rules (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36),
    tag_name VARCHAR(120) NOT NULL,
    operator VARCHAR(12) NOT NULL,
    threshold NUMERIC(16, 4) NOT NULL,
    severity VARCHAR(24) NOT NULL,
    enabled BOOLEAN NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, machine_id) REFERENCES machines (tenant_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id) REFERENCES tenants (id) ON DELETE CASCADE
);

CREATE TABLE energy_readings (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    meter_type VARCHAR(32) NOT NULL,
    cumulative_value NUMERIC(20, 6),
    instantaneous_value NUMERIC(20, 6),
    unit VARCHAR(24) NOT NULL,
    quality VARCHAR(24) NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE CASCADE
);

CREATE INDEX ix_energy_machine_time ON energy_readings (tenant_id, machine_id, timestamp);

CREATE TABLE machine_latest_values (
    tenant_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    gateway_id VARCHAR(36) NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    message_id VARCHAR(36) NOT NULL,
    quality VARCHAR(24) NOT NULL,
    source VARCHAR(24) NOT NULL,
    values_json JSONB NOT NULL,
    PRIMARY KEY (tenant_id, machine_id),
    FOREIGN KEY(tenant_id, factory_id, gateway_id) REFERENCES gateways (tenant_id, factory_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, machine_id) REFERENCES machines (tenant_id, id) ON DELETE CASCADE
);

CREATE TABLE machine_status_history (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    state VARCHAR(40) NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL,
    ended_at TIMESTAMP WITH TIME ZONE,
    source_message_id VARCHAR(36),
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, machine_id) REFERENCES machines (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX ix_machine_status_timeline ON machine_status_history (tenant_id, machine_id, started_at);

CREATE TABLE maintenance_orders (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    title VARCHAR(240) NOT NULL,
    description TEXT,
    priority VARCHAR(24) NOT NULL,
    status VARCHAR(24) NOT NULL,
    assigned_to VARCHAR(36),
    planned_at TIMESTAMP WITH TIME ZONE,
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    FOREIGN KEY(assigned_to) REFERENCES profiles (id) ON DELETE SET NULL,
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE CASCADE
);

CREATE INDEX ix_maintenance_tenant_status ON maintenance_orders (tenant_id, factory_id, status);

CREATE TABLE production_orders (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36),
    order_number VARCHAR(80) NOT NULL,
    product_type VARCHAR(120) NOT NULL,
    alloy VARCHAR(80),
    target_quantity NUMERIC(16, 4),
    actual_quantity NUMERIC(16, 4),
    status VARCHAR(24) NOT NULL,
    planned_start TIMESTAMP WITH TIME ZONE,
    actual_start TIMESTAMP WITH TIME ZONE,
    actual_end TIMESTAMP WITH TIME ZONE,
    created_by VARCHAR(36),
    PRIMARY KEY (id),
    FOREIGN KEY(created_by) REFERENCES profiles (id) ON DELETE SET NULL,
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE RESTRICT,
    FOREIGN KEY(tenant_id, factory_id) REFERENCES factories (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_orders_tenant_id UNIQUE (tenant_id, id),
    CONSTRAINT uq_orders_tenant_number UNIQUE (tenant_id, order_number)
);

CREATE INDEX ix_orders_factory_status ON production_orders (tenant_id, factory_id, status);

CREATE TABLE tags (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    name VARCHAR(120) NOT NULL,
    display_name VARCHAR(180) NOT NULL,
    data_type VARCHAR(40) NOT NULL,
    unit VARCHAR(40),
    description TEXT,
    sample_interval_ms INTEGER NOT NULL,
    scale NUMERIC(12, 6) NOT NULL,
    "offset" NUMERIC(12, 6) NOT NULL,
    history_enabled BOOLEAN NOT NULL,
    is_active BOOLEAN NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, machine_id) REFERENCES machines (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_tags_tenant_id UNIQUE (tenant_id, id),
    CONSTRAINT uq_tags_machine_name UNIQUE (tenant_id, machine_id, name)
);

CREATE TABLE telemetry (
    id SERIAL NOT NULL,
    message_id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    gateway_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    gateway_received_at TIMESTAMP WITH TIME ZONE,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL,
    source VARCHAR(24) NOT NULL,
    quality VARCHAR(24) NOT NULL,
    values_json JSONB NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id, gateway_id) REFERENCES gateways (tenant_id, factory_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX ix_telemetry_message_id ON telemetry (message_id);

CREATE INDEX ix_telemetry_tenant_factory_machine_time ON telemetry (tenant_id, factory_id, machine_id, timestamp);

CREATE INDEX ix_telemetry_tenant_time ON telemetry (tenant_id, timestamp);

CREATE TABLE alarm_acknowledgements (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    alarm_event_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36) NOT NULL,
    acknowledged_at TIMESTAMP WITH TIME ZONE NOT NULL,
    note TEXT,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, alarm_event_id) REFERENCES alarm_events (tenant_id, id) ON DELETE CASCADE,
    FOREIGN KEY(user_id) REFERENCES profiles (id) ON DELETE RESTRICT
);

CREATE TABLE maintenance_records (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    maintenance_order_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36),
    recorded_at TIMESTAMP WITH TIME ZONE NOT NULL,
    note TEXT,
    storage_path VARCHAR(500),
    PRIMARY KEY (id),
    FOREIGN KEY(maintenance_order_id) REFERENCES maintenance_orders (id) ON DELETE CASCADE,
    FOREIGN KEY(user_id) REFERENCES profiles (id) ON DELETE SET NULL
);

CREATE TABLE production_batches (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    factory_id VARCHAR(36) NOT NULL,
    production_order_id VARCHAR(36),
    machine_id VARCHAR(36) NOT NULL,
    batch_number VARCHAR(100) NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE,
    ended_at TIMESTAMP WITH TIME ZONE,
    target_quantity NUMERIC(16, 4),
    actual_quantity NUMERIC(16, 4),
    metadata_json JSONB NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, factory_id, machine_id) REFERENCES machines (tenant_id, factory_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, production_order_id) REFERENCES production_orders (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT uq_batches_tenant_number UNIQUE (tenant_id, batch_number)
);

CREATE TABLE tag_mappings (
    id VARCHAR(36) NOT NULL,
    tenant_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    tag_id VARCHAR(36) NOT NULL,
    plc_device_id VARCHAR(36) NOT NULL,
    node_id VARCHAR(500) NOT NULL,
    mapping_version INTEGER NOT NULL,
    PRIMARY KEY (id),
    FOREIGN KEY(tenant_id, machine_id, plc_device_id) REFERENCES machines (tenant_id, id, plc_device_id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, machine_id) REFERENCES machines (tenant_id, id) ON DELETE CASCADE,
    FOREIGN KEY(tenant_id, tag_id) REFERENCES tags (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT uq_tag_mapping_tag UNIQUE (tenant_id, tag_id)
);

INSERT INTO alembic_version (version_num) VALUES ('fbaabff3dbfd') RETURNING alembic_version.version_num;

COMMIT;
