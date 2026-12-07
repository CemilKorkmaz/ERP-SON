"""Interactive local Supabase Session Pooler setup for the authorized ERP-SON project.

Creates only the two explicitly named restricted PostgreSQL roles and their grants/RLS
policies, writes secrets to ignored .env.cloud.local with owner-only permissions, then runs
cloud_preflight.py. Nothing is sent to the Supabase management connector or printed.
"""
from __future__ import annotations

import getpass
import os
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
REF = "dycumykhciwzplyiqftz"
PROJECT_URL = f"https://{REF}.supabase.co"
SYNTHETIC_EMAILS = (
    "phase22-platform-admin@erp-son.example.com",
    "phase22-tenant-a-admin@erp-son.example.com",
    "phase22-tenant-a-viewer@erp-son.example.com",
    "phase22-tenant-b-admin@erp-son.example.com",
    "phase22-no-tenant@erp-son.example.com",
)
FIXTURE_WRITE_TABLES = {
    "tenants", "profiles", "roles", "tenant_memberships", "factory_access", "factories",
    "gateways", "plc_devices", "machines", "tags", "tag_mappings",
}


class SetupRefused(RuntimeError):
    pass


def prompt(label: str, default: str | None = None) -> str:
    suffix = f" [{default}]" if default is not None else ""
    value = input(f"{label}{suffix}: ").strip()
    return value or (default or "")


def password_prompt(label: str, minimum: int = 24) -> str:
    while True:
        first = getpass.getpass(f"{label} (hidden, >= {minimum} chars): ")
        second = getpass.getpass("Repeat password (hidden): ")
        if first != second:
            print("Values did not match; try again.")
        elif len(first) < minimum:
            print(f"Use at least {minimum} characters.")
        elif "\n" in first or "\r" in first:
            print("Newlines are not supported in these credentials.")
        else:
            return first


def secure_file(path: Path) -> None:
    try:
        path.chmod(0o600)
    except OSError as exc:
        raise SetupRefused("Could not restrict local settings file permissions; no database role changes committed.") from exc
    if os.name == "nt":
        try:
            subprocess.run(["icacls", str(path), "/inheritance:r", "/grant:r", f"{getpass.getuser()}:(F)"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        except Exception as exc:
            raise SetupRefused("Could not set a private Windows ACL on the local settings file; no database role changes committed.") from exc


def make_dsns(host: str, port: int, database: str, ca_path: Path,
              runtime_password: str, fixture_password: str) -> tuple[str, str]:
    from sqlalchemy.engine import URL
    query = {"sslmode": "verify-full", "sslrootcert": str(ca_path)}
    runtime = URL.create("postgresql+psycopg", username=f"erp_runtime.{REF}",
        password=runtime_password, host=host, port=port, database=database, query=query)
    fixture = URL.create("postgresql+psycopg", username=f"erp_fixture.{REF}",
        password=fixture_password, host=host, port=port, database=database, query=query)
    return runtime.render_as_string(hide_password=False), fixture.render_as_string(hide_password=False)


def app_schema(conn) -> tuple[list[str], dict[str, set[str]]]:
    from backend.app import models as _models
    from backend.app.database import Base
    expected = sorted(Base.metadata.tables)
    rows = conn.execute("""SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relkind='r'""").fetchall()
    actual = {name: (bool(rls), bool(forced)) for name, rls, forced in rows}
    missing = sorted(set(expected) - set(actual))
    if missing:
        raise SetupRefused("Remote schema is missing app tables: " + ", ".join(missing))
    without_rls = sorted(name for name in expected if not actual[name][0])
    if without_rls:
        raise SetupRefused("RLS is not enabled on expected tables: " + ", ".join(without_rls))
    colrows = conn.execute("""SELECT table_name, column_name FROM information_schema.columns
        WHERE table_schema='public'""").fetchall()
    columns: dict[str, set[str]] = {}
    for table, column in colrows:
        columns.setdefault(table, set()).add(column)
    return expected, columns


def fixture_scope_predicate(table: str, columns: dict[str, set[str]]) -> str | None:
    if table not in FIXTURE_WRITE_TABLES:
        return None
    if table == "tenants":
        return "id IN ('phase22-int-tenant-a','phase22-int-tenant-b')"
    if table == "profiles":
        emails = ",".join("'" + email + "'" for email in SYNTHETIC_EMAILS)
        return f"email IN ({emails})"
    if "tenant_id" in columns.get(table, set()):
        return "tenant_id IN ('phase22-int-tenant-a','phase22-int-tenant-b')"
    return None


def ensure_and_configure_roles(conn, tables: list[str], columns: dict[str, set[str]],
                               runtime_password: str, fixture_password: str) -> dict[str, str]:
    from psycopg import sql
    role_rows = conn.execute("""SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole,
        rolreplication, rolbypassrls, rolinherit
        FROM pg_roles WHERE rolname = ANY(%s)""", (["erp_runtime", "erp_fixture"],)).fetchall()
    roles = {row[0]: row[1:] for row in role_rows}
    if roles:
        raise SetupRefused("erp_runtime or erp_fixture already exists. This one-time wizard never alters existing roles/passwords; review their grants manually before continuing.")

    current_db = conn.execute("SELECT current_database()").fetchone()[0]
    for role, password, limit in (("erp_runtime", runtime_password, 20), ("erp_fixture", fixture_password, 3)):
        # CREATE/ALTER ROLE's PASSWORD grammar does not accept bind parameters. psycopg's
        # Literal safely quotes the value; this SQL is never printed or persisted locally.
        conn.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS CONNECTION LIMIT {}").format(
            sql.Identifier(role), sql.Literal(password), sql.Literal(limit)))
        conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(current_db), sql.Identifier(role)))
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(role)))

    # Runtime is a trusted server-side service identity. RLS remains enabled, but this
    # explicit service policy permits API DML; it does not grant user-scoped JWT RLS.
    # FastAPI's verified JWT and tenant/factory checks remain mandatory; never expose DSN.
    policies = {row[0] for row in conn.execute("SELECT policyname FROM pg_policies WHERE schemaname='public'").fetchall()}
    policy_names = {f"erp_runtime_trusted_backend", f"erp_fixture_phase22_scope"}
    if policies & policy_names:
        raise SetupRefused("One or more setup policy names already exist; refusing to overwrite or reinterpret existing policies.")

    for table in tables:
        identifier = sql.Identifier("public", table)
        conn.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {} TO erp_runtime").format(identifier))
        conn.execute(sql.SQL("CREATE POLICY erp_runtime_trusted_backend ON {} FOR ALL TO erp_runtime USING (true) WITH CHECK (true)").format(identifier))
    conn.execute("GRANT SELECT ON public.alembic_version TO erp_runtime")

    # SELECT on every app table lets SQLAlchemy inspect the schema. RLS without a fixture
    # policy returns zero rows for non-fixture/global tables; DML is granted only where a
    # fixed synthetic tenant/profile policy below constrains every row.
    for table in tables:
        conn.execute(sql.SQL("GRANT SELECT ON TABLE {} TO erp_fixture").format(sql.Identifier("public", table)))
    conn.execute("GRANT SELECT ON public.alembic_version TO erp_fixture")
    fixture_tables = []
    for table in tables:
        predicate = fixture_scope_predicate(table, columns)
        if predicate is None:
            continue
        fixture_tables.append(table)
        identifier = sql.Identifier("public", table)
        conn.execute(sql.SQL("GRANT INSERT, UPDATE ON TABLE {} TO erp_fixture").format(identifier))
        conn.execute(sql.SQL("CREATE POLICY erp_fixture_phase22_scope ON {} FOR ALL TO erp_fixture USING ({}) WITH CHECK ({})").format(
            identifier, sql.SQL(predicate), sql.SQL(predicate)))

    # Authenticated/PostgREST policies are preserved exactly; no grants or policy changes
    # are made to anon/authenticated, auth schema, or Supabase-managed objects.
    return {"database": current_db, "runtime_role": "erp_runtime", "fixture_role": "erp_fixture",
            "runtime_tables": str(len(tables)), "fixture_tables": str(len(fixture_tables))}


def build_env(host: str, port: int, database: str, ca_path: Path, runtime_dsn: str,
              fixture_dsn: str, publishable_key: str, secret_key: str, gateway_token: str) -> str:
    values = {
        "ERPSON_CLOUD_TEST_ENABLE": "1",
        "ERPSON_SUPABASE_PROJECT_REF": REF,
        "ERPSON_EXPECTED_DB_HOST": host,
        "SUPABASE_URL": PROJECT_URL,
        "SUPABASE_JWT_ISSUER": PROJECT_URL + "/auth/v1",
        "SUPABASE_JWT_AUDIENCE": "authenticated",
        "DATABASE_URL": runtime_dsn,
        "ERPSON_ALLOW_FIXTURE_WRITES": "",
        "ERPSON_FIXTURE_DATABASE_URL": fixture_dsn,
        "ERPSON_FIXTURE_DB_ROLE": "erp_fixture",
        "GATEWAY_TOKEN": gateway_token,
        "GATEWAY_CONFIG": "gateway/config.phase22-cloud.json",
        "VITE_APP_ENV": "cloud",
        "VITE_SIM_CONTROL_ENABLED": "true",
        "VITE_SUPABASE_URL": PROJECT_URL,
        "VITE_SUPABASE_PUBLISHABLE_KEY": publishable_key,
        "API_PORT": "8000",
        "SIMULATOR_API_PORT": "8001",
        "OPCUA_PORT": "4840",
        "FRONTEND_PORT": "5173",
        "SIM_CONTROL_ENABLED": "true",
        "SUPABASE_SECRET_KEY": secret_key,
        "SUPABASE_SERVICE_ROLE_KEY": "",
        "SUPABASE_AUTH_INVITE_REDIRECT_URL": "http://localhost:5173",
        "PHASE22_PLATFORM_ADMIN_PASSWORD": "",
        "PHASE22_TENANT_A_ADMIN_PASSWORD": "",
        "PHASE22_TENANT_A_VIEWER_PASSWORD": "",
        "PHASE22_TENANT_B_ADMIN_PASSWORD": "",
        "PHASE22_NO_TENANT_PASSWORD": "",
    }
    return "# Generated locally by backend/scripts/setup_cloud.py; contains secrets. Never commit.\n" + "".join(
        f"{key}={value}\n" for key, value in values.items())


def run_wizard() -> int:
    import psycopg

    env_path = ROOT / ".env.cloud.local"
    if env_path.exists():
        raise SetupRefused(".env.cloud.local already exists; move it to a secure backup before running setup. It will not be overwritten.")
    print("ERP-SON Cloud Setup — secrets are requested locally and never echoed or sent to chat.")
    confirmation = prompt(f"After re-checking Supabase list_projects, type the exact authorized project ref {REF}")
    if confirmation != REF:
        raise SetupRefused("Project ref confirmation did not match; no connection attempted.")
    host = prompt("Exact Session Pooler hostname from this project's Connect panel").lower().rstrip(".")
    if not host.endswith(".pooler.supabase.com") or host.startswith("db."):
        raise SetupRefused("Host does not look like the project's Session Pooler address; use the exact Connect-panel host.")
    try:
        port = int(prompt("Session Pooler port from Connect panel"))
    except ValueError:
        raise SetupRefused("Pooler port must be numeric.") from None
    if not 1 <= port <= 65535:
        raise SetupRefused("Pooler port is outside the valid TCP range.")
    database = prompt("Database name from Connect panel", "postgres")
    admin_user = prompt("Admin/session-pooler username from Connect panel")
    if not admin_user.endswith("." + REF):
        raise SetupRefused("Pooler username must carry the exact ERP-SON project ref suffix.")
    ca_path = Path(prompt("Path to downloaded Supabase CA certificate")).expanduser().resolve()
    if not ca_path.is_file():
        raise SetupRefused("CA certificate file does not exist.")
    if prompt("Confirm this is the ERP-SON Session Pooler + CA from Supabase Dashboard? Type YES") != "YES":
        raise SetupRefused("Operator confirmation missing; no database connection attempted.")

    admin_password = getpass.getpass("Database admin password (hidden; used only for role setup): ")
    runtime_password = password_prompt("New erp_runtime password")
    fixture_password = password_prompt("New erp_fixture password")
    if runtime_password == fixture_password:
        raise SetupRefused("Runtime and fixture passwords must be distinct.")
    publishable = prompt("Supabase publishable API key (sb_publishable_...) ")
    if not publishable:
        raise SetupRefused("Publishable key is required for the frontend.")
    secret_key = getpass.getpass("Supabase Secret API Key (sb_secret_..., hidden): ")
    if not secret_key.startswith("sb_secret_"):
        raise SetupRefused("A new-format sb_secret_ key is required; do not paste it into chat.")
    if prompt("Acknowledge runtime RLS is a trusted backend service policy; JWT tenant checks remain in FastAPI? Type TRUSTED-BACKEND-ROLE") != "TRUSTED-BACKEND-ROLE":
        raise SetupRefused("Trusted backend/RLS acknowledgement was not provided; no role grants applied.")

    runtime_dsn, fixture_dsn = make_dsns(host, port, database, ca_path, runtime_password, fixture_password)
    env_content = build_env(host, port, database, ca_path, runtime_dsn, fixture_dsn,
                            publishable, secret_key, secrets.token_urlsafe(36))
    fd, temp_name = tempfile.mkstemp(prefix=".env.cloud.local.", suffix=".tmp", dir=ROOT)
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(env_content)
            handle.flush()
            os.fsync(handle.fileno())
        secure_file(temp_path)
        print("Connecting to the Session Pooler with TLS verification enabled…")
        try:
            with psycopg.connect(host=host, port=port, dbname=database, user=admin_user,
                    password=admin_password, sslmode="verify-full", sslrootcert=str(ca_path),
                    connect_timeout=12, application_name="erp-son-phase22-setup") as conn:
                identity = conn.execute("""SELECT current_user, current_database(), current_setting('server_version'),
                    r.rolsuper, r.rolcreaterole FROM pg_roles r WHERE r.rolname=current_user""").fetchone()
                if not identity or identity[0] != "postgres" or identity[1] != database or not identity[4]:
                    raise SetupRefused("Connected identity is not the expected privileged project database owner; no role changes committed.")
                if identity[3]:
                    print("Note: the short-lived admin connection is a PostgreSQL superuser; runtime/fixture roles will not be.")
                if int(identity[2].split(".")[0]) < 15:
                    raise SetupRefused("PostgreSQL version is older than the project's supported baseline.")
                tables, columns = app_schema(conn)
                result = ensure_and_configure_roles(conn, tables, columns, runtime_password,
                    fixture_password)
                conn.commit()
        except SetupRefused:
            raise
        except Exception as exc:
            raise SetupRefused(f"Pooler connection or role setup failed ({type(exc).__name__}); connection details and credentials redacted.") from None

        final_path = ROOT / ".env.cloud.local"
        os.replace(temp_path, final_path)
        secure_file(final_path)
        os.environ.update({
            "ERPSON_CLOUD_TEST_ENABLE": "1", "ERPSON_SUPABASE_PROJECT_REF": REF,
            "ERPSON_EXPECTED_DB_HOST": host, "SUPABASE_URL": PROJECT_URL,
            "DATABASE_URL": runtime_dsn,
        })
        print("Restricted DB roles and policy grants were committed; local settings file created with private permissions.")
        print(f"Roles: {result['runtime_role']} (API, 20 connections max), {result['fixture_role']} (synthetic fixtures only).")
        print(f"App tables covered: {result['runtime_tables']} runtime / {result['fixture_tables']} fixture-scoped.")
        print("Running read-only SQLAlchemy cloud_preflight.py now…")
        completed = subprocess.run([sys.executable, str(ROOT / "backend/scripts/cloud_preflight.py")],
            cwd=ROOT, env=os.environ.copy(), check=False)
        if completed.returncode:
            print(f"Setup saved, but SQLAlchemy preflight exited {completed.returncode}. Do not launch services until the cause is resolved.", file=sys.stderr)
            return completed.returncode
        print("Preflight passed. No fixture rows or telemetry were created by this setup wizard.")
        return 0
    finally:
        temp_path.unlink(missing_ok=True)


def main() -> int:
    try:
        return run_wizard()
    except (SetupRefused, KeyboardInterrupt, EOFError) as exc:
        if isinstance(exc, (KeyboardInterrupt, EOFError)):
            print("Setup cancelled because input ended; credentials were not displayed.", file=sys.stderr)
        else:
            print(f"Cloud setup stopped safely: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
