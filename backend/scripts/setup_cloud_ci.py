#!/usr/bin/env python3
"""Owner-run, interactive setup for isolated Phase 2.3.1 GitHub Actions credentials.

The default action is read-only Supabase preflight. Provisioning is split into explicit,
opt-in stages: prepare private credentials, apply the runtime role separately from the later
cleanup role, and add the CI fixture. Nothing is written unless the owner selects an explicit
role-application or fixture-seed option.
"""
from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import hmac
import json
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.scripts.cloud_ci_roles import (  # noqa: E402
    CLEANUP_DELETE, CLEANUP_INSERT, CLEANUP_POLICIES, CLEANUP_SELECT, CLEANUP_UPDATE,
    PROJECT_REF, ROLE_POLICY_NAMES, RUNTIME_DELETE, RUNTIME_INSERT, RUNTIME_POLICIES, RUNTIME_SELECT,
    RUNTIME_SEQUENCE_PRIVILEGES, RUNTIME_UPDATE,
)

SECRET_FILENAMES = {
    "gateway_token": "ERPSON_CLOUD_TEST_GATEWAY_TOKEN",
    "runtime_dsn": "ERPSON_CLOUD_RUNTIME_DATABASE_URL",
    "cleanup_dsn": "ERPSON_CLOUD_CLEANUP_DATABASE_URL",
    "runtime_password": "runtime-role-password.internal",
    "cleanup_password": "cleanup-role-password.internal",
}
ROLE_NAMES = ("erp_cloud_ci_runtime", "erp_cloud_ci_cleanup")


class SetupBlocked(RuntimeError):
    pass


def private_dir() -> Path:
    configured = os.environ.get("ERPSON_CLOUD_CI_SECRET_DIR", "").strip()
    target = Path(configured).expanduser() if configured else Path.home() / ".config" / "erp-son" / "cloud-ci"
    target.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        target.chmod(0o700)
    except OSError as exc:
        raise SetupBlocked("Could not restrict the local CI secret directory permissions.") from exc
    if target.is_symlink() or not target.is_dir():
        raise SetupBlocked("CI secret location must be a normal local directory, not a symlink.")
    return target


def secret_path(key: str) -> Path:
    return private_dir() / SECRET_FILENAMES[key]


def write_private(path: Path, value: str) -> None:
    if path.exists() or path.is_symlink():
        raise SetupBlocked(f"A private setup file already exists ({path.name}); refusing to replace or rotate credentials.")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            handle.write(value)
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        path.unlink(missing_ok=True)
        raise
    try:
        path.chmod(0o600)
    except OSError as exc:
        path.unlink(missing_ok=True)
        raise SetupBlocked("Could not restrict a generated CI credential file to owner-only permissions.") from exc


def postgres_scram_verifier(password: str) -> str:
    """Build a PostgreSQL SCRAM verifier locally so the plaintext is never in DDL logs."""
    salt = secrets.token_bytes(16)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 4096)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    encode = lambda value: base64.b64encode(value).decode("ascii")
    return f"SCRAM-SHA-256$4096:{encode(salt)}${encode(stored_key)}:{encode(server_key)}"


def read_private(key: str) -> str:
    path = secret_path(key)
    if not path.is_file() or path.is_symlink():
        raise SetupBlocked(f"Private setup value is absent ({path.name}); run --prepare-secrets first.")
    if os.name != "nt" and path.stat().st_mode & 0o077:
        raise SetupBlocked(f"Private setup value permissions are too broad ({path.name}); restrict access before continuing.")
    return path.read_text(encoding="utf-8")


def load_local_configuration():
    from backend.scripts.local_env import load_cloud_local_env
    load_cloud_local_env(ROOT)
    from sqlalchemy.engine import make_url

    if os.getenv("ERPSON_SUPABASE_PROJECT_REF") != PROJECT_REF:
        raise SetupBlocked("Local target project ref does not match the authorized ERP-SON project.")
    expected_host = os.getenv("ERPSON_EXPECTED_DB_HOST", "").strip()
    if not expected_host:
        raise SetupBlocked("ERPSON_EXPECTED_DB_HOST is required locally; no connection attempted.")
    raw = os.getenv("ERPSON_FIXTURE_DATABASE_URL", "")
    if not raw or os.getenv("ERPSON_FIXTURE_DB_ROLE") != "erp_fixture":
        raise SetupBlocked("The existing restricted erp_fixture connection is required; no value was displayed.")
    try:
        fixture = make_url(raw)
    except Exception as exc:
        raise SetupBlocked("The local fixture DSN could not be parsed; its contents were not displayed.") from exc
    query = dict(fixture.query)
    ca_path = Path(str(query.get("sslrootcert", ""))).expanduser()
    if (not fixture.drivername.startswith("postgresql") or fixture.host != expected_host
            or query.get("sslmode") != "verify-full" or not ca_path.is_file()):
        raise SetupBlocked("Fixture connection must target the exact expected host and use a local verify-full CA.")
    if fixture.username.split(".", 1)[0] != "erp_fixture" or not fixture.password:
        raise SetupBlocked("Fixture DSN must use the existing restricted erp_fixture login.")
    return fixture, expected_host, ca_path


def confirm_ref(label: str) -> None:
    entered = input(f"{label}. Enter exact project ref {PROJECT_REF}: ").strip()
    if entered != PROJECT_REF:
        raise SetupBlocked("Project confirmation did not match; stopped without database changes.")


def prepare_secrets() -> int:
    fixture, _expected_host, _ca_path = load_local_configuration()
    target = private_dir()
    paths = {key: target / name for key, name in SECRET_FILENAMES.items()}
    collisions = [path.name for path in paths.values() if path.exists() or path.is_symlink()]
    if collisions:
        raise SetupBlocked("Existing private credential files were found; refusing to rotate or overwrite any of them.")
    from sqlalchemy.engine import URL

    token = secrets.token_urlsafe(48)
    runtime_password = secrets.token_urlsafe(48)
    cleanup_password = secrets.token_urlsafe(48)
    query = dict(fixture.query)
    query["sslmode"] = "verify-full"
    runtime_url = URL.create("postgresql+psycopg", username=f"erp_cloud_ci_runtime.{PROJECT_REF}",
        password=runtime_password, host=fixture.host, port=fixture.port, database=fixture.database,
        query=query).render_as_string(hide_password=False)
    cleanup_url = URL.create("postgresql+psycopg", username=f"erp_cloud_ci_cleanup.{PROJECT_REF}",
        password=cleanup_password, host=fixture.host, port=fixture.port, database=fixture.database,
        query=query).render_as_string(hide_password=False)
    values = {
        "gateway_token": token,
        "runtime_dsn": runtime_url,
        "cleanup_dsn": cleanup_url,
        "runtime_password": runtime_password,
        "cleanup_password": cleanup_password,
    }
    created: list[Path] = []
    try:
        for key, value in values.items():
            write_private(paths[key], value)
            created.append(paths[key])
    except Exception:
        for path in created:
            path.unlink(missing_ok=True)
        raise
    print("Private CI credentials generated under an owner-only directory. Values were not displayed.")
    print("The dedicated runtime DSN replaces the broad erp_runtime secret value. Cleanup DSN/token are reserved for later owner-approved write tests.")
    print(f"Secret directory: {target}")
    print("Prepare runtime-only preflight access later with: ./setup-cloud-ci.sh --apply-runtime-role")
    print("Prepare cleanup access only after owner approval with: ./setup-cloud-ci.sh --apply-cleanup-role")
    print("Seed the additive fixture later with: ./setup-cloud-ci.sh --seed-fixture")
    return 0


def role_policy_catalog():
    from backend.scripts.cloud_ci_roles import (CLEANUP_POLICIES, RUNTIME_POLICIES)
    return {
        "erp_cloud_ci_runtime": RUNTIME_POLICIES,
        "erp_cloud_ci_cleanup": CLEANUP_POLICIES,
    }


def target_tables(policy_map: dict[str, str]) -> set[str]:
    """Return only the tables covered by the already-selected role policy map."""
    return set(policy_map)


def psycopg_conninfo_from_url(admin_url, connect_timeout: int = 10) -> str:
    """Convert a SQLAlchemy URL object to libpq conninfo (psycopg rejects dialect URLs)."""
    from psycopg.conninfo import make_conninfo

    query = dict(admin_url.query)
    params = {
        "host": admin_url.host,
        "port": admin_url.port,
        "dbname": admin_url.database,
        "user": admin_url.username,
        "password": admin_url.password,
        "connect_timeout": connect_timeout,
    }
    for key in ("sslmode", "sslrootcert", "sslcert", "sslkey", "sslcrl", "sslcompression", "ssl_min_protocol_version", "ssl_max_protocol_version"):
        if key in query:
            params[key] = query[key]
    return make_conninfo(**{key: value for key, value in params.items() if value is not None})


def provision_role(conn, role: str, password: str) -> None:
    """Create one fixed CI role and its grants/policies inside caller's transaction."""
    if role not in ROLE_NAMES:
        raise SetupBlocked("Only the fixed CI runtime or cleanup role can be provisioned.")
    is_runtime = role == "erp_cloud_ci_runtime"
    policy_map = role_policy_catalog()[role]
    targets = target_tables(policy_map)
    policy_name = ROLE_POLICY_NAMES[role]
    from psycopg import sql

    current_user, is_superuser, can_create_role, current_database = conn.execute("""
        SELECT current_user,r.rolsuper,r.rolcreaterole,current_database()
        FROM pg_roles AS r WHERE r.rolname=current_user
    """).fetchone()
    if conn.execute("SELECT rolname FROM pg_roles WHERE rolname=%s", (role,)).fetchone():
        raise SetupBlocked(f"Target role {role} already exists; this wizard never alters, rotates, or drops roles.")
    existing_tables = {row[0]: (row[1], row[2]) for row in conn.execute("""
        SELECT c.relname,c.relrowsecurity,pg_get_userbyid(c.relowner)
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relkind IN ('r','p') AND c.relname=ANY(%s)
    """, (list(targets),)).fetchall()}
    if set(existing_tables) != targets:
        raise SetupBlocked("One or more required application tables are absent; no role was created.")
    if any(not rls for rls, _owner in existing_tables.values()):
        raise SetupBlocked("RLS must already be enabled on every target table; this wizard does not enable or alter RLS.")
    if is_runtime:
        sequence_name = conn.execute("SELECT pg_get_serial_sequence('public.telemetry','id')").fetchone()[0]
        if sequence_name != "public.telemetry_id_seq":
            raise SetupBlocked("The telemetry id sequence is absent or differs from the fixed expected public.telemetry_id_seq; no role was created.")
    if not is_superuser and not can_create_role:
        raise SetupBlocked("Current database identity lacks CREATEROLE; no database changes were made.")
    if not is_superuser and any(owner != current_user for _rls, owner in existing_tables.values()):
        raise SetupBlocked("Current identity must own every target table or be a database administrator; no changes made.")
    collisions = conn.execute("""
        SELECT tablename,policyname FROM pg_policies
        WHERE schemaname='public' AND policyname=%s
    """, (policy_name,)).fetchall()
    if collisions:
        raise SetupBlocked("A target CI policy name already exists; refusing to replace or reinterpret it.")

    connection_limit = 4 if is_runtime else 2
    conn.execute(sql.SQL(
        "CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE "
        "NOINHERIT NOREPLICATION NOBYPASSRLS CONNECTION LIMIT {}"
    ).format(sql.Identifier(role), sql.Literal(postgres_scram_verifier(password)), sql.Literal(connection_limit)))
    conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
        sql.Identifier(current_database), sql.Identifier(role)))
    conn.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(role)))

    if is_runtime:
        conn.execute(sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(
            sql.Identifier("public", "alembic_version"), sql.Identifier(role)))
        for sequence, privileges in RUNTIME_SEQUENCE_PRIVILEGES.items():
            for privilege in sorted(privileges):
                conn.execute(sql.SQL("GRANT {} ON SEQUENCE {} TO {}").format(
                    sql.SQL(privilege), sql.Identifier("public", sequence), sql.Identifier(role)))
        select_tables, insert_tables, update_tables, delete_tables = (
            RUNTIME_SELECT, RUNTIME_INSERT, RUNTIME_UPDATE, RUNTIME_DELETE)
    else:
        select_tables, insert_tables, update_tables, delete_tables = (
            CLEANUP_SELECT, CLEANUP_INSERT, CLEANUP_UPDATE, CLEANUP_DELETE)
    for table in sorted(select_tables):
        conn.execute(sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(
            sql.Identifier("public", table), sql.Identifier(role)))
    for privilege, tables in (("INSERT", insert_tables), ("UPDATE", update_tables), ("DELETE", delete_tables)):
        for table in sorted(tables):
            conn.execute(sql.SQL("GRANT {} ON TABLE {} TO {}").format(
                sql.SQL(privilege), sql.Identifier("public", table), sql.Identifier(role)))
    for table, predicate in policy_map.items():
        identifier = sql.Identifier("public", table)
        predicate_sql = sql.SQL(predicate)
        conn.execute(sql.SQL("CREATE POLICY {} ON {} FOR ALL TO {} USING ({}) WITH CHECK ({})").format(
            sql.Identifier(policy_name), identifier, sql.Identifier(role), predicate_sql, predicate_sql))


def apply_role(role: str) -> int:
    if role not in ROLE_NAMES:
        raise SetupBlocked("Only the fixed CI runtime or cleanup role can be provisioned.")
    fixture, expected_host, ca_path = load_local_configuration()
    is_runtime = role == "erp_cloud_ci_runtime"
    password = read_private("runtime_password" if is_runtime else "cleanup_password")
    confirm_ref(f"This will create ONLY the new {role} role and its fixed RLS policies")
    from sqlalchemy.engine import make_url
    admin_raw = getpass.getpass("Elevated database-owner DSN (hidden; local use only): ")
    try:
        admin_url = make_url(admin_raw)
    except Exception as exc:
        raise SetupBlocked("Elevated DSN could not be parsed; its value was not displayed.") from exc
    admin_query = dict(admin_url.query)
    if (not admin_url.drivername.startswith("postgresql") or admin_url.host != expected_host
            or admin_query.get("sslmode") != "verify-full"
            or Path(str(admin_query.get("sslrootcert", ""))).expanduser() != ca_path):
        raise SetupBlocked("Elevated DSN must use the exact project host and the same verify-full CA; no connection attempted.")
    if not admin_url.password:
        raise SetupBlocked("Elevated DSN must contain a password entered only at the hidden local prompt.")

    import psycopg
    admin_conninfo = psycopg_conninfo_from_url(admin_url)
    for attempt in range(3):
        try:
            with psycopg.connect(admin_conninfo) as conn:
                with conn.transaction():
                    provision_role(conn, role, password)
            break
        except psycopg.errors.DeadlockDetected:
            if attempt == 2:
                raise SetupBlocked("PostgreSQL deadlock persisted after 3 bounded attempts; transaction rolled back. Stop competing ERP/Gateway processes and retry later.") from None
            delay = 0.25 * (2 ** attempt)
            print(f"PostgreSQL deadlock; transaction rolled back. Safe retry {attempt + 1}/2 in {delay:.2f}s.", file=sys.stderr)
            time.sleep(delay)
    print(f"Only {role} and its fixed-scope policies/grants were created. No other roles, users, fixtures, telemetry, or SQLite data were modified.")
    return 0


def seed_fixture() -> int:
    confirm_ref("This additive action creates only the dedicated CI fixture under synthetic tenant A")
    token = read_private("gateway_token")
    env = os.environ.copy()
    env["ERPSON_CLOUD_TEST_GATEWAY_TOKEN"] = token
    env["ERPSON_CLOUD_TEST_ENABLE"] = "1"
    env["ERPSON_ALLOW_FIXTURE_WRITES"] = "YES"
    result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/seed_phase231_ci_fixture.py")],
        cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
    if result.returncode:
        raise SetupBlocked("Additive fixture seed stopped safely; inspect the sanitized script result locally. No secrets were printed by this wrapper.")
    print("CI fixture seed completed. Its output contains no token or DSN.")
    return 0


def safe_preflight_diagnostic(stdout: str, stderr: str, returncode: int) -> dict:
    """Map known error codes to fixed text; never trust subprocess output as a safe string."""
    safe_messages = {
        "required_schema_objects_missing": "Required application schema objects are absent from the database catalog.",
        "effective_table_grants_mismatch": "CI runtime table grants are missing or broader than the fixed allowlist.",
        "sequence_privileges_mismatch": "Telemetry sequence privileges differ from the minimum required USAGE-only scope.",
        "runtime_rls": "CI runtime RLS policies do not match the fixed CI fixture scope.",
        "fixed_policy_missing": "One or more required fixed-scope RLS policies are absent.",
        "fixed_policy_mismatch": "A CI runtime RLS policy differs from the fixed predicate.",
        "migration_revision_mismatch": "The database migration revision differs from the expected application revision.",
        "tls_verification_required": "The database connection does not meet the required TLS verification settings.",
        "postgresql_check_failed": "A PostgreSQL check failed; inspect the reported stage and category, not raw driver text.",
        "connection_budget_exceeded": "Configured runtime pools and observed sessions exceed the role's current CONNECTION LIMIT.",
        "connection_budget_invalid": "Runtime connection budget settings are invalid or the role has no finite CONNECTION LIMIT.",
    }
    for output in (stderr, stdout):
        try:
            payload = json.loads(output)
        except (TypeError, ValueError):
            continue
        if isinstance(payload, dict) and payload.get("ok") is False:
            stage = payload.get("stage")
            category = payload.get("category")
            if not isinstance(stage, str) or not stage.replace("_", "").isalnum():
                stage = "preflight"
            if not isinstance(category, str) or not category.replace("_", "").isalnum():
                category = "preflight_failed"
            result = {"stage": stage[:80], "category": category[:80],
                    "error": safe_messages.get(category, "Preflight failed; details suppressed.")}
            budget = payload.get("connection_budget") if isinstance(payload, dict) else None
            if isinstance(budget, dict):
                number_keys = {"runtime_role_connection_limit", "configured_pool_size", "configured_max_overflow",
                    "api_process_count", "api_pool_connection_budget", "other_runtime_pool_budget",
                    "other_concurrent_runtime_connections", "reserved_connection_budget", "planned_connection_budget",
                    "remaining_connection_budget", "configured_pool_timeout_seconds",
                    "configured_connect_timeout_seconds", "observed_other_runtime_connections",
                    "api_labeled_runtime_connections", "api_owned_runtime_connections",
                    "api_connections_included_in_pool_budget", "unverified_api_label_connections",
                    "additional_runtime_labeled_connections", "additional_runtime_owned_connections",
                    "additional_connections_in_pool_budget", "unverified_additional_runtime_connections",
                    "preflight_pool_wait_ms", "initial_external_session_count",
                    "maximum_external_session_count_over_window", "initial_planned_connection_budget",
                    "final_planned_connection_budget", "budget_observation_samples", "budget_observation_window_ms",
                    "preflight_connection_checkouts", "preflight_physical_connections_created"}
                clean_budget = {key: value for key, value in budget.items() if key in number_keys
                    and isinstance(value, (int, float)) and not isinstance(value, bool)}
                for key in ("within_role_limit", "preflight_connection_excluded_from_observed_count",
                            "preflight_client_engine_disposed", "preflight_connection_reused",
                            "budget_wait_resolved", "write_performed"):
                    if isinstance(budget.get(key), bool):
                        clean_budget[key] = budget[key]
                session_counts = budget.get("runtime_sessions_by_process_label")
                labels = {"cloud_api", "cloud_api_unverified", "opcua_e2e", "opcua_e2e_unverified",
                    "cloud_preflight", "unlabelled", "other"}
                states = {"active", "idle", "idle in transaction", "fastpath function call", "disabled", "other"}
                if isinstance(session_counts, dict):
                    clean_budget["runtime_sessions_by_process_label"] = {
                        label: {state: count for state, count in values.items() if state in states
                            and isinstance(count, int) and not isinstance(count, bool) and 0 <= count <= 100000}
                        for label, values in session_counts.items() if label in labels and isinstance(values, dict)}
                counts_over_window = budget.get("external_session_counts_over_window")
                if isinstance(counts_over_window, list) and len(counts_over_window) <= 5:
                    clean_budget["external_session_counts_over_window"] = [count for count in counts_over_window
                        if isinstance(count, int) and not isinstance(count, bool) and 0 <= count <= 100000]
                age_buckets = budget.get("other_idle_session_age_buckets")
                age_keys = {"under_5_seconds", "5_to_30_seconds", "30_to_120_seconds",
                    "120_seconds_or_more", "unknown"}
                if isinstance(age_buckets, dict):
                    clean_budget["other_idle_session_age_buckets"] = {key: count for key, count in age_buckets.items()
                        if key in age_keys and isinstance(count, int) and not isinstance(count, bool)
                        and 0 <= count <= 100000}
                result["connection_budget"] = clean_budget
            return result
    return {"stage": "preflight_cli", "category": "subprocess_failed",
            "error": f"Read-only preflight exited with status {returncode}; connection details suppressed."}


def repair_runtime_sequence_grant(conn) -> bool:
    """Idempotently add only telemetry sequence USAGE within caller's transaction."""
    from psycopg import sql

    current_user, is_superuser = conn.execute("""
        SELECT current_user,r.rolsuper FROM pg_roles r WHERE r.rolname=current_user
    """).fetchone()
    identity = conn.execute("""
        SELECT rolsuper,rolbypassrls,rolinherit,rolcreatedb,rolcreaterole,rolreplication
        FROM pg_roles WHERE rolname='erp_cloud_ci_runtime'
    """).fetchone()
    membership_count = conn.execute("""
        SELECT count(*) FROM pg_auth_members m
        JOIN pg_roles r ON r.oid=m.member WHERE r.rolname='erp_cloud_ci_runtime'
    """).fetchone()[0]
    if identity is None or any(identity) or membership_count:
        raise SetupBlocked("Existing CI runtime identity is missing or has unsafe attributes/membership; no repair made.")
    sequence = conn.execute("SELECT pg_get_serial_sequence('public.telemetry','id')").fetchone()[0]
    if sequence != "public.telemetry_id_seq":
        raise SetupBlocked("Telemetry's actual serial sequence differs from public.telemetry_id_seq; no repair made.")
    owner = conn.execute("""
        SELECT pg_get_userbyid(c.relowner) FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relname='telemetry_id_seq' AND c.relkind='S'
    """).fetchone()
    if owner is None or (not is_superuser and owner[0] != current_user):
        raise SetupBlocked("Elevated identity must own the exact telemetry sequence or be a database administrator; no repair made.")
    select_grant, update_grant, usage_grant = conn.execute("""
        SELECT has_sequence_privilege('erp_cloud_ci_runtime','public.telemetry_id_seq','SELECT'),
               has_sequence_privilege('erp_cloud_ci_runtime','public.telemetry_id_seq','UPDATE'),
               has_sequence_privilege('erp_cloud_ci_runtime','public.telemetry_id_seq','USAGE')
    """).fetchone()
    if select_grant or update_grant:
        raise SetupBlocked("CI runtime has broader telemetry sequence privileges than USAGE; no automatic revoke or repair performed.")
    if not usage_grant:
        conn.execute(sql.SQL("GRANT USAGE ON SEQUENCE {} TO {}").format(
            sql.Identifier("public", "telemetry_id_seq"), sql.Identifier("erp_cloud_ci_runtime")))
    verified = conn.execute("""
        SELECT has_sequence_privilege('erp_cloud_ci_runtime','public.telemetry_id_seq','USAGE')
    """).fetchone()[0]
    if not verified:
        raise SetupBlocked("Post-repair verification did not observe sequence USAGE; transaction rolled back.")
    return not usage_grant


def repair_runtime_sequence() -> int:
    """Idempotently add only telemetry sequence USAGE; never create/alter/rotate a role."""
    _fixture, expected_host, ca_path = load_local_configuration()
    confirm_ref("This repair may grant only USAGE on public.telemetry_id_seq to the existing erp_cloud_ci_runtime role")
    from sqlalchemy.engine import make_url

    admin_raw = getpass.getpass("Elevated database-owner DSN (hidden; local use only): ")
    try:
        admin_url = make_url(admin_raw)
    except Exception as exc:
        raise SetupBlocked("Elevated DSN could not be parsed; its value was not displayed.") from exc
    admin_query = dict(admin_url.query)
    if (not admin_url.drivername.startswith("postgresql") or admin_url.host != expected_host
            or admin_query.get("sslmode") != "verify-full"
            or Path(str(admin_query.get("sslrootcert", ""))).expanduser() != ca_path):
        raise SetupBlocked("Elevated DSN must use the exact project host and same verify-full CA; no connection attempted.")

    import psycopg
    conninfo = psycopg_conninfo_from_url(admin_url)
    with psycopg.connect(conninfo) as conn:
        with conn.transaction():
            changed = repair_runtime_sequence_grant(conn)
    print("Sequence USAGE added to erp_cloud_ci_runtime." if changed else
          "Sequence check passed; erp_cloud_ci_runtime already has USAGE only on public.telemetry_id_seq.")
    print("No role/password, other grant, row, or fixture was changed.")
    return 0


def verify_runtime() -> int:
    _fixture, expected_host, _ca = load_local_configuration()
    dsn = read_private("runtime_dsn")
    env = os.environ.copy()
    env.update({
        "ERPSON_CLOUD_TEST_ENABLE": "1", "ERPSON_SUPABASE_PROJECT_REF": PROJECT_REF,
        "ERPSON_EXPECTED_DB_HOST": expected_host, "SUPABASE_URL": f"https://{PROJECT_REF}.supabase.co",
        "ERPSON_EXPECTED_RUNTIME_ROLE": "erp_cloud_ci_runtime", "DATABASE_URL": dsn,
        "ERPSON_DB_POOL_SIZE": "3", "ERPSON_DB_MAX_OVERFLOW": "0",
        "ERPSON_DB_POOL_TIMEOUT_SECONDS": "30", "ERPSON_DB_CONNECT_TIMEOUT_SECONDS": "10",
        "ERPSON_DB_API_PROCESS_COUNT": "1", "ERPSON_DB_RESERVED_CONNECTIONS": "1",
        "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "0",
    })
    result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/cloud_preflight.py")],
        cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
    if result.returncode:
        diagnostic = safe_preflight_diagnostic(result.stdout, result.stderr, result.returncode)
        print(json.dumps({"ok": False, **diagnostic, "writes_performed": False}, indent=2), file=sys.stderr)
        return result.returncode
    print("Dedicated CI runtime role passed its read-only schema/RLS/grant/sequence preflight.")
    return 0


def verify_cleanup() -> int:
    """Read-only cleanup verification with safe, stage/category-specific diagnostics."""
    keys = ("ERPSON_EXPECTED_DB_HOST", "ERPSON_FIXTURE_DATABASE_URL", "ERPSON_FIXTURE_DB_ROLE")
    old = {key: os.environ.get(key) for key in keys}
    checker = None
    try:
        _fixture, expected_host, _ca = load_local_configuration()
        token = read_private("gateway_token")
        cleanup_dsn = read_private("cleanup_dsn")
        os.environ.update({
            "ERPSON_EXPECTED_DB_HOST": expected_host,
            "ERPSON_FIXTURE_DATABASE_URL": cleanup_dsn,
            "ERPSON_FIXTURE_DB_ROLE": "erp_cloud_ci_cleanup",
        })
        import importlib.util
        path = ROOT / "scripts/phase231_mac_benchmark.py"
        spec = importlib.util.spec_from_file_location("phase231_ci_cleanup_preflight", path)
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
        profile = module.FIXTURE_PROFILES["phase231_ci"]
        config = {"tenant_id": profile["tenant_id"], "factory_id": profile["factory_id"],
                  "gateway_id": profile["gateway_id"], "machines": [{"machine_id": item, "tags": []}
                  for item in sorted(profile["machines"])]}
        checker = module.FixtureCleanup(config, token, "phase231_ci", preflight_only=True)
        verification = checker.preflight_result
        checker.close()  # Verification owns no run IDs and never calls the cleanup DML path.
        checker = None
        print(json.dumps({
            "ok": True,
            "stage": "cleanup_readonly_verification",
            "category": "passed",
            "read_only_transaction": bool(verification["read_only_transaction"]),
            "writes_performed": False,
        }, indent=2))
        return 0
    except Exception as exc:
        safe_categories = {
            "tls_or_connection_error", "role_attributes_mismatch", "effective_grants_mismatch",
            "rls_policy_name_mismatch", "rls_predicate_mismatch", "fixture_missing",
            "gateway_token_mismatch", "machine_ownership_mismatch", "recent_gateway_heartbeat",
            "readonly_transaction_failed",
        }
        category = getattr(exc, "category", "tls_or_connection_error")
        if category not in safe_categories:
            category = "tls_or_connection_error"
        stage = getattr(exc, "stage", "cleanup_configuration")
        if not isinstance(stage, str) or not stage.replace("_", "").isalnum():
            stage = "cleanup_preflight"
        safe_message = getattr(exc, "safe_message", "Cleanup verification failed; connection details were suppressed.")
        print(json.dumps({
            "ok": False,
            "stage": stage[:80],
            "category": category,
            "error": safe_message,
            "read_only_transaction": bool(getattr(exc, "read_only_transaction", False)),
            "writes_performed": False,
        }, indent=2), file=sys.stderr)
        return 2
    finally:
        if checker is not None:
            try:
                checker.close()
            except Exception:
                pass
        for key, value in old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def main() -> int:
    parser = argparse.ArgumentParser(description="Interactive, staged setup for the isolated Phase 2.3.1 CI fixture and database roles. Default mode performs only the read-only Supabase preflight.")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--preflight-only", action="store_true", help="Read-only project/TLS/runtime preflight; this is the default.")
    group.add_argument("--prepare-secrets", action="store_true", help="Create owner-only local token/password/DSN files; no database connection or write.")
    group.add_argument("--apply-runtime-role", action="store_true", help="Interactively create only erp_cloud_ci_runtime for read-only preflight and bounded API writes; cleanup role remains uncreated.")
    group.add_argument("--apply-cleanup-role", action="store_true", help="Later, after explicit owner approval, create only the fixed CI cleanup identity/policies.")
    group.add_argument("--seed-fixture", action="store_true", help="Explicitly run the additive fixed-ID CI fixture seed under tenant A.")
    group.add_argument("--verify-runtime", action="store_true", help="Read-only preflight for the dedicated CI runtime role; prints a safe failed stage/category on error.")
    group.add_argument("--repair-runtime-sequence", action="store_true", help="Explicit, idempotent repair of USAGE only on public.telemetry_id_seq for the existing CI runtime login.")
    group.add_argument("--verify-cleanup", action="store_true", help="Read-only cleanup-scope/grant/fixture verification; no rows are deleted.")
    args = parser.parse_args()
    try:
        if args.prepare_secrets:
            return prepare_secrets()
        if args.apply_runtime_role:
            return apply_role("erp_cloud_ci_runtime")
        if args.apply_cleanup_role:
            return apply_role("erp_cloud_ci_cleanup")
        if args.seed_fixture:
            return seed_fixture()
        if args.verify_runtime:
            return verify_runtime()
        if args.repair_runtime_sequence:
            return repair_runtime_sequence()
        if args.verify_cleanup:
            return verify_cleanup()
        result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/cloud_preflight.py")], cwd=ROOT, check=False)
        return result.returncode
    except SetupBlocked as exc:
        print(f"CI setup stopped safely: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        # Do not expose driver errors, connection strings, SQL fragments or credentials.
        print(f"CI setup stopped safely ({type(exc).__name__}); connection details were suppressed.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
