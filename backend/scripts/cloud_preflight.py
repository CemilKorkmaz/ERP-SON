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


def fail(message: str, code: int = 2) -> int:
    print(json.dumps({"ok": False, "error": message}, indent=2), file=sys.stderr)
    return code


def verify_ci_runtime_scope(conn) -> str | None:
    """Fail closed unless CI runtime's effective table grants and RLS stay fixture-bounded."""
    from backend.scripts.cloud_ci_roles import (
        RUNTIME_DELETE, RUNTIME_INSERT, RUNTIME_POLICIES, RUNTIME_SELECT, RUNTIME_UPDATE,
        expected_privileges, normalize_policy_expression,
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
    actual = {(row[0], row[1]) for row in actual_rows}
    if actual != expected:
        return "CI runtime role has missing or broader effective public-table privileges."
    role_flags = conn.execute(text("""
        SELECT r.rolcreatedb,r.rolcreaterole,r.rolreplication,r.rolinherit,
               has_database_privilege(current_user,current_database(),'CREATE'),
               has_schema_privilege(current_user,'public','CREATE')
        FROM pg_roles r WHERE r.rolname=current_user
    """)).one()
    if any(role_flags):
        return "CI runtime role has unexpected database/schema creation, role creation, replication, or inheritance capability."
    inherited = conn.execute(text("""
        SELECT count(*) FROM pg_auth_members m
        JOIN pg_roles u ON u.oid=m.member WHERE u.rolname=current_user
    """)).scalar_one()
    if inherited:
        return "CI runtime role is a member of another database role."
    rls = conn.execute(text("""
        SELECT c.relname,c.relrowsecurity,(c.relowner=(SELECT oid FROM pg_roles WHERE rolname=current_user))
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relname=ANY(:tables)
    """), {"tables": list(RUNTIME_POLICIES)}).all()
    if len(rls) != len(RUNTIME_POLICIES) or any(not enabled or owner for _name,enabled,owner in rls):
        return "CI runtime tables must have RLS enabled and be owned by another role."
    policies = conn.execute(text("""
        SELECT tablename,policyname,cmd,qual,with_check,roles
        FROM pg_policies WHERE schemaname='public' AND tablename=ANY(:tables)
          AND (current_user::name=ANY(roles) OR 'public'::name=ANY(roles))
    """), {"tables": list(RUNTIME_POLICIES)}).all()
    if len(policies) != len(RUNTIME_POLICIES):
        return "CI runtime role must have exactly one applicable fixed-scope RLS policy per allowed table."
    for table,name,command,qual,check,roles in policies:
        expected_predicate = RUNTIME_POLICIES.get(table)
        if (expected_predicate is None or name!='runtime_scope' or command!='ALL'
                or set(roles or [])!={'erp_cloud_ci_runtime'}
                or normalize_policy_expression(qual) != normalize_policy_expression(expected_predicate)
                or normalize_policy_expression(check) != normalize_policy_expression(expected_predicate)):
            return "CI runtime RLS policy differs from the exact fixed fixture predicate or role."
    return None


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
    query = dict(url.query)
    if query.get("sslmode") != "verify-full":
        return fail("DATABASE_URL must enforce sslmode=verify-full; TLS certificate verification cannot be disabled.")
    root_cert = query.get("sslrootcert")
    if not root_cert or not Path(str(root_cert)).is_file():
        return fail("DATABASE_URL must include sslrootcert pointing to an existing CA bundle; TLS verification is required.")

    # Import the application's actual engine only after all target and TLS guards pass.
    from sqlalchemy import text
    from backend.app import models as _models  # register all application tables in metadata
    from backend.app.database import Base, engine

    expected_tables = set(Base.metadata.tables)
    expected_role = os.getenv("ERPSON_EXPECTED_RUNTIME_ROLE", "erp_runtime").strip()
    if expected_role not in {"erp_runtime", "erp_cloud_ci_runtime"}:
        return fail("ERPSON_EXPECTED_RUNTIME_ROLE must be erp_runtime or the fixed erp_cloud_ci_runtime role.")
    ci_scope_error = None
    try:
        with engine.connect() as conn:
            version, role, superuser, bypass_rls = conn.execute(text("""
                SELECT current_setting('server_version'), current_user,
                       r.rolsuper, r.rolbypassrls
                FROM pg_roles r WHERE r.rolname = current_user
            """)).one()
            revision = conn.execute(text("SELECT version_num FROM public.alembic_version")).scalar_one()
            existing = set(conn.execute(text("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema='public' AND table_type='BASE TABLE'
            """)).scalars())
            missing = sorted(expected_tables - existing)
            # Permission/RLS-aware SELECT check without reading or returning tenant rows.
            conn.execute(text("SELECT 1 FROM public.tenants LIMIT 0")).all()
            table_read_probe = True
            if role == "erp_cloud_ci_runtime":
                ci_scope_error = verify_ci_runtime_scope(conn)
        # Exercise a second pool checkout as a read-only pool sanity check.
        with engine.connect() as pooled:
            pool_probe = pooled.execute(text("SELECT 1")).scalar_one()
        if role != expected_role:
            return fail(f"Connected as role '{role}', expected the configured dedicated {expected_role} role.")
        if superuser:
            return fail(f"Connected as PostgreSQL superuser role '{role}'; use a restricted runtime role instead.")
        if bypass_rls:
            return fail(f"Connected as role '{role}' with BYPASSRLS; runtime role must not bypass row-level security.")
        if ci_scope_error:
            return fail(ci_scope_error)
        if revision != EXPECTED_REVISION:
            return fail(f"Remote Alembic revision is {revision}, expected {EXPECTED_REVISION}; no migrations were run.")
        if missing:
            return fail("Remote schema is missing expected application tables: " + ", ".join(missing))
        print(json.dumps({
            "ok": True,
            "project_ref": EXPECTED_REF,
            "database_host": expected_host,
            "server_version": version,
            "runtime_role": role,
            "runtime_is_superuser": bool(superuser),
            "runtime_bypasses_rls": bool(bypass_rls),
            "alembic_revision": revision,
            "application_tables_visible": len(expected_tables),
            "pool_probe": pool_probe,
            "table_select_probe": table_read_probe,
            "writes_performed": False,
            "migrations_run": False,
        }, indent=2))
        return 0
    except Exception as exc:
        # Deliberately omit exception text: drivers can include usernames/hosts/connection details.
        return fail(f"PostgreSQL preflight connection/query failed ({type(exc).__name__}); DSN is redacted.", 3)
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
