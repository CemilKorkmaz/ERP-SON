"""Fixed production candidate permissions; trusted server role only."""
from __future__ import annotations
import re
from backend.scripts.supabase_candidate import TABLES

ROLE = "erp_runtime"
SELECT = TABLES | {"alembic_version"}
INSERT = frozenset("""tenants profiles tenant_memberships factory_access factories machines
telemetry telemetry_ingestion_receipts machine_latest_values alarm_events
alarm_acknowledgements audit_logs gateway_health""".split())
UPDATE = {
    "tenant_memberships": frozenset({"status"}),
    "machine_latest_values": frozenset("factory_id gateway_id timestamp message_id quality source values_json".split()),
    "alarm_events": frozenset({"last_seen_at", "status", "ended_at"}),
}
SEQUENCE = "telemetry_id_seq"

# PostgreSQL RLS remains enabled. These fixed policies belong only to the trusted
# FastAPI backend (one project per deployment); Auth clients keep existing scoped
# SELECT policies. Runtime credential must never be distributed to factory/client.
def expressions(table, operation):
    if operation == "SELECT":
        return "true", None
    if operation == "INSERT":
        check = {"profiles": "NOT is_platform_admin",
                 "tenant_memberships": "status::text = 'invited'::text"}.get(table, "true")
        return None, check
    if table == "tenant_memberships":
        return "status::text = 'invited'::text", "status::text = 'active'::text"
    return "true", "true"


def policy_specs():
    for operation, names in (("SELECT", TABLES), ("INSERT", INSERT), ("UPDATE", UPDATE)):
        for name in sorted(names):
            using, check = expressions(name, operation)
            yield name, f"erp_runtime_{operation.lower()}", operation, using, check


def _normalized(value):
    if value is None:
        return None
    return re.sub(r"[()\s]", "", value.lower().replace("::text", "").replace("::character varying", ""))


def policy_tuple(table, name, operation, using, check):
    return (table, name, operation, _normalized(using), _normalized(check))


EXPECTED_POLICIES = frozenset(policy_tuple(*row) for row in policy_specs())


def classify_runtime_policies(rows):
    # rows: (tablename, policyname, roles::text[], cmd, permissive, qual, with_check)
    baseline, runtime = [], []
    for table, name, roles, operation, permissive, using, check in rows:
        if roles == [ROLE] and name.startswith("erp_runtime_") and permissive == "PERMISSIVE":
            runtime.append(policy_tuple(table, name, operation, using, check))
        else:
            baseline.append((table, name, roles, operation, permissive, using, check))
    if not runtime:
        return baseline, "absent"
    if len(runtime) == len(EXPECTED_POLICIES) and set(runtime) == EXPECTED_POLICIES:
        return baseline, "installed"
    return baseline, "unrecognized"
