"""Read-only, fail-closed verifier for the dedicated CI cleanup identity.

Diagnostics are fixed stage/category codes. Never include DSNs, tokens, hashes, SQL errors,
or driver exception text in the exception message or returned report.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from backend.scripts.cloud_ci_roles import (
    CLEANUP_DELETE,
    CLEANUP_INSERT,
    CLEANUP_POLICIES,
    CLEANUP_SELECT,
    CLEANUP_UPDATE,
    ROLE_POLICY_NAMES,
    expected_privileges,
    normalize_policy_expression,
)

SAFE_MESSAGES = {
    "tls_or_connection_error": "Cleanup database connection or TLS verification failed; credentials and connection details are suppressed.",
    "role_attributes_mismatch": "Cleanup role identity, membership, or capabilities differ from the restricted profile.",
    "effective_grants_mismatch": "Cleanup role effective table grants differ from the fixed allowlist.",
    "rls_policy_name_mismatch": "One or more cleanup RLS policies do not use the deployed fixed policy name.",
    "rls_predicate_mismatch": "Cleanup RLS enablement, owner, role, command, USING, or WITH CHECK differs from the fixed scope.",
    "fixture_missing": "The fixed CI tenant, factory, or gateway fixture is missing or inactive.",
    "gateway_token_mismatch": "The fixed CI gateway token does not match the configured local token.",
    "machine_ownership_mismatch": "One or more CI machines are missing, inactive, or owned by a different CI fixture.",
    "recent_gateway_heartbeat": "A recent CI gateway heartbeat was detected; stop the CI simulator before benchmark cleanup verification.",
    "readonly_transaction_failed": "Cleanup verification could not confirm a read-only database transaction.",
}


class CleanupPreflightError(RuntimeError):
    def __init__(self, stage: str, category: str, read_only_transaction: bool = False):
        self.stage = stage
        self.category = category
        self.read_only_transaction = read_only_transaction
        self.safe_message = SAFE_MESSAGES[category]
        super().__init__(self.safe_message)


def _fail(stage: str, category: str):
    raise CleanupPreflightError(stage, category) from None


def _local_disposable_tls_override(url, expected_role: str) -> bool:
    """Only permit disabled TLS for the explicitly isolated PostgreSQL regression DB."""
    from backend.scripts.local_pg_test_security import is_disposable_ci_pg_url
    return is_disposable_ci_pg_url(url, expected_role)


def verify_cleanup_readonly(config: dict, token: str, cleanup_dsn: str, expected_host: str,
                            expected_role: str = "erp_cloud_ci_cleanup") -> dict[str, object]:
    """Verify deployed cleanup role and CI fixture in one explicit READ ONLY transaction."""
    stage = "cleanup_connection"
    engine = None
    read_only_confirmed = False
    try:
        try:
            url = make_url(cleanup_dsn)
        except Exception:
            _fail(stage, "tls_or_connection_error")
        if not url.drivername.startswith("postgresql") or url.host != expected_host:
            _fail(stage, "tls_or_connection_error")
        query = dict(url.query)
        ca = Path(str(query.get("sslrootcert", ""))).expanduser()
        if (query.get("sslmode") != "verify-full" or not ca.is_file()) and not _local_disposable_tls_override(url, expected_role):
            _fail(stage, "tls_or_connection_error")

        expected = {}
        # Import the canonical fixed identifiers rather than parsing predicates.
        from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, TENANT_A
        expected.update(tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY, machines=sorted(MACHINES))
        config_machines = sorted(str(machine.get("machine_id")) for machine in config.get("machines", [])
                                 if machine.get("machine_id"))
        if ((config.get("tenant_id"), config.get("factory_id"), config.get("gateway_id")) !=
                (expected["tenant_id"], expected["factory_id"], expected["gateway_id"])
                or config_machines != expected["machines"]):
            _fail("cleanup_fixture", "fixture_missing")

        # CI cleanup identity is capped at two sessions; reserve one and never overflow.
        engine = create_engine(cleanup_dsn, connect_args={"connect_timeout": 10}, pool_size=1,
            max_overflow=0, pool_timeout=30, pool_pre_ping=True, pool_recycle=1800,
            pool_reset_on_return="rollback")
        with engine.connect() as conn:
            with conn.begin():
                # This must be the first SQL command in the transaction.
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
                read_only = conn.exec_driver_sql("SHOW transaction_read_only").scalar_one()
                if str(read_only).lower() not in {"on", "true"}:
                    _fail("cleanup_transaction", "readonly_transaction_failed")
                read_only_confirmed = True

                stage = "cleanup_role_attributes"
                role_row = conn.execute(text("""
                    SELECT current_user,r.rolsuper,r.rolbypassrls,r.rolcreatedb,r.rolcreaterole,
                           r.rolreplication,r.rolinherit,
                           has_database_privilege(current_user,current_database(),'CREATE'),
                           has_schema_privilege(current_user,'public','CREATE')
                    FROM pg_roles r WHERE r.rolname=current_user
                """)).one_or_none()
                if not role_row or role_row[0] != expected_role or any(role_row[1:]):
                    _fail(stage, "role_attributes_mismatch")
                inherited = conn.execute(text("""
                    SELECT count(*) FROM pg_auth_members m
                    JOIN pg_roles member ON member.oid=m.member
                    WHERE member.rolname=current_user
                """)).scalar_one()
                if inherited:
                    _fail(stage, "role_attributes_mismatch")

                stage = "cleanup_effective_grants"
                actual_grants = conn.execute(text("""
                    SELECT c.relname,p.privilege
                    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                    CROSS JOIN (VALUES ('SELECT'),('INSERT'),('UPDATE'),('DELETE')) AS p(privilege)
                    WHERE n.nspname='public' AND c.relkind IN ('r','p')
                      AND has_table_privilege(current_user,format('%I.%I',n.nspname,c.relname),p.privilege)
                """)).all()
                expected_grants = expected_privileges(CLEANUP_SELECT, CLEANUP_INSERT, CLEANUP_UPDATE, CLEANUP_DELETE)
                if {(row[0], row[1]) for row in actual_grants} != expected_grants:
                    _fail(stage, "effective_grants_mismatch")

                stage = "cleanup_rls"
                rls_rows = conn.execute(text("""
                    SELECT c.relname,c.relrowsecurity,
                           (c.relowner=(SELECT oid FROM pg_roles WHERE rolname=current_user))
                    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname='public' AND c.relname=ANY(:tables)
                """), {"tables": list(CLEANUP_POLICIES)}).all()
                if len(rls_rows) != len(CLEANUP_POLICIES) or any(not enabled or is_owner for _,enabled,is_owner in rls_rows):
                    _fail(stage, "rls_predicate_mismatch")
                policies = conn.execute(text("""
                    SELECT tablename,policyname,cmd,qual,with_check,roles
                    FROM pg_policies WHERE schemaname='public' AND tablename=ANY(:tables)
                      AND (current_user::name=ANY(roles) OR 'public'::name=ANY(roles))
                """), {"tables": list(CLEANUP_POLICIES)}).all()
                if len(policies) != len(CLEANUP_POLICIES):
                    _fail(stage, "rls_policy_name_mismatch")
                policy_name = ROLE_POLICY_NAMES[expected_role]
                by_table = {}
                for table,name,command,qual,check,roles in policies:
                    if name != policy_name:
                        _fail(stage, "rls_policy_name_mismatch")
                    if (table in by_table or command != "ALL" or set(roles or ()) != {expected_role}
                            or normalize_policy_expression(qual) != normalize_policy_expression(CLEANUP_POLICIES.get(table))
                            or normalize_policy_expression(check) != normalize_policy_expression(CLEANUP_POLICIES.get(table))):
                        _fail(stage, "rls_predicate_mismatch")
                    by_table[table] = True
                if set(by_table) != set(CLEANUP_POLICIES):
                    _fail(stage, "rls_policy_name_mismatch")

                stage = "cleanup_fixture"
                tenant = conn.execute(text("SELECT is_active FROM public.tenants WHERE id=:id"),
                                      {"id": expected["tenant_id"]}).one_or_none()
                factory = conn.execute(text("SELECT tenant_id,is_active FROM public.factories WHERE id=:id"),
                                        {"id": expected["factory_id"]}).one_or_none()
                gateway = conn.execute(text("""
                    SELECT tenant_id,factory_id,revoked_at,credential_hash
                    FROM public.gateways WHERE id=:id
                """), {"id": expected["gateway_id"]}).one_or_none()
                if (tenant is None or not tenant[0] or factory is None or not factory[1]
                        or factory[0] != expected["tenant_id"] or gateway is None
                        or gateway[0] != expected["tenant_id"] or gateway[1] != expected["factory_id"]
                        or gateway[2] is not None):
                    _fail(stage, "fixture_missing")
                if not token or not gateway[3] or gateway[3] != hashlib.sha256(token.encode("utf-8")).hexdigest():
                    _fail("cleanup_gateway_token", "gateway_token_mismatch")

                stage = "cleanup_machine_ownership"
                machine_params = {f"machine_{index}": machine for index,machine in enumerate(expected["machines"])}
                machine_names = ",".join(f":machine_{index}" for index in range(len(expected["machines"])))
                machines = conn.execute(text(f"""
                    SELECT id FROM public.machines
                    WHERE id IN ({machine_names}) AND tenant_id=:tenant
                      AND factory_id=:factory AND gateway_id=:gateway AND is_active IS TRUE
                """), {**machine_params, "tenant": expected["tenant_id"],
                      "factory": expected["factory_id"], "gateway": expected["gateway_id"]}).scalars().all()
                if set(machines) != set(expected["machines"]):
                    _fail(stage, "machine_ownership_mismatch")

                stage = "cleanup_recent_heartbeat"
                latest = conn.execute(text("""
                    SELECT max(observed_at) FROM public.gateway_health
                    WHERE tenant_id=:tenant AND gateway_id=:gateway
                """), {"tenant": expected["tenant_id"], "gateway": expected["gateway_id"]}).scalar_one()
                if latest is not None:
                    current = datetime.now(timezone.utc)
                    observed = latest.replace(tzinfo=timezone.utc) if latest.tzinfo is None else latest
                    if (current - observed).total_seconds() < 120:
                        _fail(stage, "recent_gateway_heartbeat")

                stage = "cleanup_snapshot_backup"
                snapshot_params = {f"machine_{index}": machine for index,machine in enumerate(expected["machines"])}
                snapshots = conn.execute(text(f"""
                    SELECT machine_id,factory_id,gateway_id,timestamp,message_id,quality,source,values_json
                    FROM public.machine_latest_values
                    WHERE tenant_id=:tenant AND machine_id IN ({machine_names})
                """), {**snapshot_params, "tenant": expected["tenant_id"]}).all()
                backup = {
                    row[0]: {"factory_id": row[1], "gateway_id": row[2], "timestamp": row[3],
                             "message_id": row[4], "quality": row[5], "source": row[6], "values_json": row[7]}
                    for row in snapshots
                }
        return {"read_only_transaction": True, "writes_performed": False,
                "machine_count": len(machines), "snapshot_count": len(backup)}
    except CleanupPreflightError as exc:
        exc.read_only_transaction = read_only_confirmed
        raise
    except Exception:
        _fail(stage, "tls_or_connection_error")
    finally:
        if engine is not None:
            engine.dispose()
