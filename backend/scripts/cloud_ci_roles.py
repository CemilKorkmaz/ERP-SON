"""Fixed least-privilege PostgreSQL scopes for the optional Phase 2.3.1 CI identities.

These predicates intentionally exclude the Phase 2.2 Mac factory/gateway. Keep identifiers
literal and review any change as a security-sensitive policy modification.
"""
from __future__ import annotations

import re


def normalize_policy_expression(expression: str | None) -> str:
    """Canonicalize pg_get_expr output for exact fixed-policy comparison."""
    value = (expression or "").lower().replace('"', "")
    value = re.sub(r"(\w+)\s+in\s*\(([^()]*)\)", r"\1=any(array[\2])", value)
    value = re.sub(
        r"::(?:character varying|timestamp(?: with time zone| without time zone)?|double precision|[a-z_][a-z0-9_]*)(?:\[\])?",
        "",
        value,
    )
    return re.sub(r"[\s()]", "", value)


PROJECT_REF = "dycumykhciwzplyiqftz"
TENANT_A = "phase22-int-tenant-a"
TENANT_B = "phase22-int-tenant-b"
FACTORY = "phase231-ci-factory-a"
GATEWAY = "phase231-ci-gateway-a"
PLC = "phase231-ci-opcua-plc-a"
MACHINES = (
    "phase231-ci-furnace-melt-01",
    "phase231-ci-furnace-hold-01",
    "phase231-ci-furnace-homo-01",
)
MACHINE_SQL = ",".join(f"'{item}'" for item in MACHINES)

RUNTIME_POLICIES = {
    "tenants": f"id IN ('{TENANT_A}','{TENANT_B}')",
    "profiles": "email IN ('phase22-tenant-a-admin@erp-son.example.com','phase22-tenant-b-admin@erp-son.example.com')",
    "roles": f"tenant_id IN ('{TENANT_A}','{TENANT_B}')",
    "tenant_memberships": f"tenant_id IN ('{TENANT_A}','{TENANT_B}')",
    "factory_access": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}'",
    "factories": f"tenant_id='{TENANT_A}' AND id='{FACTORY}'",
    "gateways": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND id='{GATEWAY}'",
    "machines": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}' AND id IN ({MACHINE_SQL})",
    "telemetry": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}' AND machine_id IN ({MACHINE_SQL})",
    "telemetry_ingestion_receipts": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}'",
    "machine_latest_values": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}' AND machine_id IN ({MACHINE_SQL})",
    "gateway_health": f"tenant_id='{TENANT_A}' AND gateway_id='{GATEWAY}'",
    "alarm_events": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND machine_id IN ({MACHINE_SQL})",
}

# Central names are part of the deployed catalog. In particular, the already-provisioned
# cleanup role uses `cleanup_scope`; do not rename/recreate its policies as a repair.
ROLE_POLICY_NAMES = {
    "erp_cloud_ci_runtime": "runtime_scope",
    "erp_cloud_ci_cleanup": "cleanup_scope",
}

CLEANUP_POLICIES = {
    "tenants": f"id='{TENANT_A}'",
    "factories": f"tenant_id='{TENANT_A}' AND id='{FACTORY}'",
    "gateways": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND id='{GATEWAY}'",
    "machines": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}' AND id IN ({MACHINE_SQL})",
    "gateway_health": f"tenant_id='{TENANT_A}' AND gateway_id='{GATEWAY}'",
    "telemetry": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}' AND machine_id IN ({MACHINE_SQL})",
    "telemetry_ingestion_receipts": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}'",
    "machine_latest_values": f"tenant_id='{TENANT_A}' AND factory_id='{FACTORY}' AND gateway_id='{GATEWAY}' AND machine_id IN ({MACHINE_SQL})",
}

RUNTIME_SELECT = frozenset(RUNTIME_POLICIES)
RUNTIME_INSERT = frozenset({"telemetry", "telemetry_ingestion_receipts", "machine_latest_values", "gateway_health"})
RUNTIME_UPDATE = frozenset({"machine_latest_values"})
RUNTIME_DELETE = frozenset()
# Telemetry.id is SERIAL; inserts require nextval() and therefore sequence USAGE only.
RUNTIME_SEQUENCE_PRIVILEGES = {"telemetry_id_seq": frozenset({"USAGE"})}
CLEANUP_SELECT = frozenset(CLEANUP_POLICIES)
CLEANUP_INSERT = frozenset({"machine_latest_values"})
CLEANUP_UPDATE = frozenset({"machine_latest_values"})
CLEANUP_DELETE = frozenset({"telemetry", "telemetry_ingestion_receipts", "machine_latest_values", "gateway_health"})

# Effective privileges are checked by the app preflight before any optional cloud test.
def expected_privileges(select_tables, insert_tables, update_tables, delete_tables):
    return ({(table, "SELECT") for table in select_tables}
            | {(table, "INSERT") for table in insert_tables}
            | {(table, "UPDATE") for table in update_tables}
            | {(table, "DELETE") for table in delete_tables})
