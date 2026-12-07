"""Read-only preflight for an explicitly authorized ERP-SON Supabase runtime DSN.

This script never runs migrations or writes rows. It fails closed unless the operator
sets the exact project ref, expected database host, TLS verification mode and root cert.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

EXPECTED_REF = "dycumykhciwzplyiqftz"
EXPECTED_REVISION = "91485b87d171"


def fail(message: str, code: int = 2, *, stage: str = "configuration", category: str = "configuration_error") -> int:
    """Emit only an allowlisted diagnostic; never include driver exception text or DSNs."""
    print(json.dumps({"ok": False, "stage": stage, "category": category, "error": message}, indent=2), file=sys.stderr)
    return code


def verify_ci_runtime_scope(conn) -> dict[str, str] | None:
    """Verify exact effective grants, role attributes, RLS policies and required sequence scope."""
    from backend.scripts.cloud_ci_roles import (
        RUNTIME_DELETE, RUNTIME_INSERT, RUNTIME_POLICIES, RUNTIME_SELECT, RUNTIME_UPDATE,
        RUNTIME_SEQUENCE_PRIVILEGES, ROLE_POLICY_NAMES, expected_privileges, normalize_policy_expression,
    )
    from sqlalchemy import text

    expected = expected_privileges(RUNTIME_SELECT, RUNTIME_INSERT, RUNTIME_UPDATE, RUNTIME_DELETE)
    expected.add(("alembic_version", "SELECT"))
    actual_rows = conn.execute(text("""
        SELECT c.relname,p.privilege
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN (VALUES ('SELECT'),('INSERT'),('UPDATE'),('DELETE')) AS p(privilege)
        WHERE n.nspname='public' AND c.relkind IN ('r','p')
          AND has_table_privilege(current_user,format('%I.%I',n.nspname,c.relname),p.privilege)
    """)).all()
    if {(row[0], row[1]) for row in actual_rows} != expected:
        return {"stage": "runtime_table_grants", "category": "effective_table_grants_mismatch",
                "error": "CI runtime table grants are missing or broader than the fixed allowlist."}

    role_flags = conn.execute(text("""
        SELECT r.rolcreatedb,r.rolcreaterole,r.rolreplication,r.rolinherit,
               has_database_privilege(current_user,current_database(),'CREATE'),
               has_schema_privilege(current_user,'public','CREATE')
        FROM pg_roles r WHERE r.rolname=current_user
    """)).one()
    if any(role_flags):
        return {"stage": "runtime_role_attributes", "category": "role_capability_mismatch",
                "error": "CI runtime has database/schema creation, role creation, replication, or inheritance capability."}
    inherited = conn.execute(text("""
        SELECT count(*) FROM pg_auth_members m
        JOIN pg_roles u ON u.oid=m.member WHERE u.rolname=current_user
    """)).scalar_one()
    if inherited:
        return {"stage": "runtime_role_attributes", "category": "role_membership_present",
                "error": "CI runtime is a member of another database role."}

    sequences = conn.execute(text("""
        SELECT c.relname,p.privilege
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN (VALUES ('USAGE'),('SELECT'),('UPDATE')) AS p(privilege)
        WHERE n.nspname='public' AND c.relkind='S'
          AND has_sequence_privilege(current_user,format('%I.%I',n.nspname,c.relname),p.privilege)
    """)).all()
    expected_sequences = {(sequence, privilege) for sequence, privileges in RUNTIME_SEQUENCE_PRIVILEGES.items()
                          for privilege in privileges}
    if {(row[0], row[1]) for row in sequences} != expected_sequences:
        return {"stage": "runtime_sequence_grants", "category": "sequence_privileges_mismatch",
                "error": "CI runtime requires USAGE only on public.telemetry_id_seq; other sequence privileges are not allowed. If USAGE is missing, review and run `bash setup-cloud-ci.sh --repair-runtime-sequence`."}

    rls = conn.execute(text("""
        SELECT c.relname,c.relrowsecurity,(c.relowner=(SELECT oid FROM pg_roles WHERE rolname=current_user))
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relname=ANY(:tables)
    """), {"tables": list(RUNTIME_POLICIES)}).all()
    if len(rls) != len(RUNTIME_POLICIES) or any(not enabled or owner for _name,enabled,owner in rls):
        return {"stage": "runtime_rls", "category": "rls_disabled_or_table_owned",
                "error": "CI runtime tables must exist, have RLS enabled, and be owned by another role."}
    policies = conn.execute(text("""
        SELECT tablename,policyname,cmd,qual,with_check,roles
        FROM pg_policies WHERE schemaname='public' AND tablename=ANY(:tables)
          AND (current_user::name=ANY(roles) OR 'public'::name=ANY(roles))
    """), {"tables": list(RUNTIME_POLICIES)}).all()
    if len(policies) != len(RUNTIME_POLICIES):
        return {"stage": "runtime_rls", "category": "fixed_policy_missing",
                "error": "CI runtime needs exactly one applicable fixed-scope RLS policy per allowed table."}
    for table,name,command,qual,check,roles in policies:
        expected_predicate = RUNTIME_POLICIES.get(table)
        if (expected_predicate is None or name!=ROLE_POLICY_NAMES["erp_cloud_ci_runtime"] or command!='ALL'
                or set(roles or [])!={'erp_cloud_ci_runtime'}
                or normalize_policy_expression(qual) != normalize_policy_expression(expected_predicate)
                or normalize_policy_expression(check) != normalize_policy_expression(expected_predicate)):
            return {"stage": "runtime_rls", "category": "fixed_policy_mismatch",
                    "error": "CI runtime RLS policy differs from the exact fixed fixture predicate or role."}
    return None


def verify_legacy_runtime_scope(conn, expected_tables: set[str]) -> dict[str, str] | None:
    """The established erp_runtime profile is read-checked across app tables, without CI grants."""
    from sqlalchemy import text

    missing_select = conn.execute(text("""
        SELECT x.table_name FROM unnest(CAST(:tables AS text[])) AS x(table_name)
        WHERE NOT has_table_privilege(current_user,format('public.%I',x.table_name),'SELECT')
    """), {"tables": sorted(expected_tables)}).scalars().all()
    if missing_select:
        return {"stage": "legacy_runtime_access", "category": "app_table_select_missing",
                "error": "erp_runtime lacks SELECT on one or more application tables; review the runtime role grants."}
    has_sequence_usage = conn.execute(text("""
        SELECT has_sequence_privilege(current_user,'public.telemetry_id_seq','USAGE')
    """)).scalar_one()
    if not has_sequence_usage:
        return {"stage": "legacy_runtime_sequence", "category": "telemetry_sequence_usage_missing",
                "error": "erp_runtime lacks USAGE on public.telemetry_id_seq, required for telemetry inserts."}
    return None


def _local_role_test_tls_override(url, expected_role: str) -> bool:
    """Permit plaintext TLS only for the isolated, disposable PostgreSQL 17 CI test DB."""
    if os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1" or expected_role != "erp_cloud_ci_runtime":
        return False
    if url.host not in {"localhost", "127.0.0.1", "::1"} or not str(url.database or "").startswith("ci_role_e2e_"):
        return False
    if dict(url.query).get("sslmode") != "disable":
        return False
    try:
        from sqlalchemy.engine import make_url
        admin_url = make_url(os.getenv("ERPSON_CI_ROLE_TEST_URL", ""))
    except Exception:
        return False
    return (admin_url.host == url.host and admin_url.port == url.port
            and admin_url.database == "erp_phase231" and admin_url.username == "postgres")


def main() -> int:
    from backend.scripts.local_env import load_cloud_local_env
    load_cloud_local_env(ROOT)
    if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1":
        return fail("Set ERPSON_CLOUD_TEST_ENABLE=1 to opt in; no database access attempted.")
    if os.getenv("ERPSON_SUPABASE_PROJECT_REF") != EXPECTED_REF:
        return fail(f"ERPSON_SUPABASE_PROJECT_REF must equal {EXPECTED_REF}; no database access attempted.")
    expected_url = f"https://{EXPECTED_REF}.supabase.co"
    if os.getenv("SUPABASE_URL", "").rstrip("/") != expected_url:
        return fail(f"SUPABASE_URL must identify the authorized project ({expected_url}); no database access attempted.")

    raw_url = os.getenv("DATABASE_URL", "")
    expected_host = os.getenv("ERPSON_EXPECTED_DB_HOST", "").strip()
    if not raw_url:
        return fail("DATABASE_URL is unset; set the runtime-role DSN securely in the current shell/secret manager.")
    if not expected_host:
        return fail("ERPSON_EXPECTED_DB_HOST is unset; copy the exact host from this project's Supabase Connect panel.")

    try:
        from sqlalchemy.engine import make_url
        url = make_url(raw_url)
    except Exception:
        return fail("DATABASE_URL could not be parsed as a SQLAlchemy URL; secret value was not printed.")
    if not url.drivername.startswith("postgresql"):
        return fail("DATABASE_URL must use PostgreSQL; refusing SQLite/local fallback in cloud mode.")
    if url.host != expected_host:
        return fail("DATABASE_URL hostname does not match ERPSON_EXPECTED_DB_HOST; refusing cross-project connection.")

    expected_role = os.getenv("ERPSON_EXPECTED_RUNTIME_ROLE", "erp_runtime").strip()
    if expected_role not in {"erp_runtime", "erp_cloud_ci_runtime"}:
        return fail("ERPSON_EXPECTED_RUNTIME_ROLE must be erp_runtime or the fixed erp_cloud_ci_runtime role.")
    query = dict(url.query)
    if query.get("sslmode") != "verify-full" or not query.get("sslrootcert") or not Path(str(query.get("sslrootcert", ""))).is_file():
        if not _local_role_test_tls_override(url, expected_role):
            return fail("DATABASE_URL must enforce sslmode=verify-full and use an existing CA bundle.",
                        stage="tls_configuration", category="tls_verification_required")

    # Catalog discovery is not filtered by information_schema's permission visibility.
    from sqlalchemy import text
    from backend.app import models as _models  # register all application tables in metadata
    from backend.app.database import Base, engine

    expected_tables = set(Base.metadata.tables)
    required_tables = expected_tables | {"alembic_version"}
    stage = "postgresql_connection"
    try:
        with engine.connect() as conn:
            version, role, superuser, bypass_rls = conn.execute(text("""
                SELECT current_setting('server_version'), current_user,
                       r.rolsuper, r.rolbypassrls
                FROM pg_roles r WHERE r.rolname = current_user
            """)).one()
            if role != expected_role:
                return fail(f"Connected as role '{role}', expected the configured dedicated {expected_role} role.",
                            stage="runtime_identity", category="unexpected_database_role")
            if superuser or bypass_rls:
                return fail("Runtime identity must be neither superuser nor BYPASSRLS.",
                            stage="runtime_identity", category="unsafe_role_attribute")

            stage = "schema_catalog_inventory"
            present = set(conn.execute(text("""
                SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='public' AND c.relkind IN ('r','p')
            """)).scalars())
            missing = sorted(required_tables - present)
            if missing:
                return fail("Required application schema objects are absent from pg_catalog: " + ", ".join(missing),
                            stage=stage, category="required_schema_objects_missing")

            stage = "runtime_access_profile"
            if role == "erp_cloud_ci_runtime":
                scope_issue = verify_ci_runtime_scope(conn)
            else:
                scope_issue = verify_legacy_runtime_scope(conn, expected_tables)
            if scope_issue:
                return fail(scope_issue["error"], stage=scope_issue["stage"], category=scope_issue["category"])

            stage = "migration_revision"
            revision = conn.execute(text("SELECT version_num FROM public.alembic_version")).scalar_one()
            if revision != EXPECTED_REVISION:
                return fail(f"Remote Alembic revision is {revision}, expected {EXPECTED_REVISION}; no migrations were run.",
                            stage=stage, category="migration_revision_mismatch")

            stage = "read_only_permission_probe"
            conn.execute(text("SELECT 1 FROM public.tenants LIMIT 0")).all()
            table_read_probe = True
        stage = "connection_pool_probe"
        with engine.connect() as pooled:
            pool_probe = pooled.execute(text("SELECT 1")).scalar_one()
        print(json.dumps({
            "ok": True,
            "project_ref": EXPECTED_REF,
            "database_host": expected_host,
            "server_version": version,
            "runtime_role": role,
            "runtime_profile": "ci_bounded" if role == "erp_cloud_ci_runtime" else "legacy_app_runtime",
            "runtime_is_superuser": bool(superuser),
            "runtime_bypasses_rls": bool(bypass_rls),
            "alembic_revision": revision,
            "application_tables_present": len(expected_tables),
            "pool_probe": pool_probe,
            "table_select_probe": table_read_probe,
            "writes_performed": False,
            "migrations_run": False,
        }, indent=2))
        return 0
    except Exception as exc:
        # Exception text is unsafe (drivers may include DSN fragments); type+stage are sufficient.
        return fail(f"PostgreSQL preflight failed during {stage} ({type(exc).__name__}); connection details suppressed.",
                    3, stage=stage, category="postgresql_check_failed")
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
