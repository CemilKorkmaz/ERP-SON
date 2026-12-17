"""Prepare only a new, explicitly selected Supabase candidate; no activation."""
from __future__ import annotations

import argparse
from getpass import getpass
import json
import os
import sys
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
import psycopg
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from backend.scripts import supabase_candidate as candidate
from backend.scripts.supabase_runtime_policy import classify_runtime_policies
from backend.scripts.supabase_vault import Vault

# The original deployment is permanently excluded from this fresh-install tool.
PROTECTED_REF = "dycumykhciwzplyiqftz"
VERSION = "alembic_version"
POLICY_TABLES = frozenset("""profiles tenants tenant_memberships factory_access factories
production_lines machines telemetry machine_latest_values alarm_events
alarm_acknowledgements notifications""".split())
FUNCTION_NAMES = frozenset(("erp_is_platform_admin", "erp_has_active_membership",
                            "erp_can_access_factory"))
ROOT = Path(__file__).resolve().parents[2]


class PreparationError(ValueError):
    """Fixed, non-secret diagnostic codes."""


def verify_target(config, admin_dsn, confirmation, apply):
    ref = config.project_ref
    if ref == PROTECTED_REF or any(ref in os.getenv(key, "") for key in (
            "SUPABASE_URL", "SUPABASE_PROJECT_REF", "VITE_SUPABASE_URL",
            "DATABASE_URL", "SUPABASE_DB_URL", "ERPSON_ACTIVE_SUPABASE_REF")):
        raise PreparationError("active_project_protected")
    if any(os.getenv(key) for key in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE")):
        raise PreparationError("libpq_routing_overrides_not_allowed")
    if confirmation != f"{'PREPARE' if apply else 'PLAN'} {ref}":
        raise PreparationError("explicit_project_confirmation_required")
    try:
        url = make_url(admin_dsn)
    except Exception:
        raise PreparationError("invalid_admin_database_url") from None
    direct = config.db_host == f"db.{ref}.supabase.co"
    expected_user = "postgres" if direct else f"postgres.{ref}"
    if (url.drivername not in ("postgresql", "postgresql+psycopg", "postgres")
            or url.host != config.db_host or url.port != 5432
            or url.database != "postgres" or url.username != expected_user
            or not url.password):
        raise PreparationError("admin_connection_must_match_candidate")
    if (set(url.query) - {"sslmode"}
            or url.query.get("sslmode", "verify-full") != "verify-full"):
        raise PreparationError("unsafe_admin_database_parameters")
    return url


def _execute(conn, statement):
    return conn.execute(text(statement))


def _inspect(conn):
    rows = _execute(conn, """SELECT c.relname, c.relkind, c.relrowsecurity
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public'""").all()
    tables = {r[0]: r[2] for r in rows if r[1] in ("r", "p")}
    # Extension-owned routines/types may be present on a pristine Supabase project,
    # but any user-defined routine (or ERP name collision) prevents a fresh install.
    routines = set(_execute(conn, """SELECT p.proname FROM pg_catalog.pg_proc p
        JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
        WHERE n.nspname='public' AND (p.proname LIKE 'erp_%' OR NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid='pg_proc'::regclass
          AND d.objid=p.oid AND d.deptype='e'))""").scalars())
    custom_types = _execute(conn, """SELECT count(*) FROM pg_catalog.pg_type t
        JOIN pg_catalog.pg_namespace n ON n.oid=t.typnamespace
        WHERE n.nspname='public' AND t.typtype IN ('e','d','r','m')
        AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
          WHERE d.classid='pg_type'::regclass AND d.objid=t.oid AND d.deptype='e')""").scalar_one()
    if not rows and not routines and not custom_types:
        return "empty"
    if (set(tables) != candidate.TABLES | {VERSION}
            or not all(tables[t] for t in candidate.TABLES)
            or routines != FUNCTION_NAMES or custom_types
            or any(r[1] not in ("r", "p", "i", "I", "S") for r in rows)):
        raise PreparationError("nonempty_or_unrecognized_public_schema")
    versions = _execute(conn, "SELECT version_num FROM public.alembic_version").scalars().all()
    policies = _execute(conn, """SELECT tablename, policyname, roles::text[], cmd, permissive, qual, with_check FROM pg_catalog.pg_policies
        WHERE schemaname='public'""").all()
    baseline, runtime_state = classify_runtime_policies(policies)
    if (versions != [candidate.EXPECTED_REVISION]
            or runtime_state == "unrecognized"
            or len(baseline) != len(POLICY_TABLES)
            or {r[0] for r in baseline} != POLICY_TABLES
            or any(r[2] != ["authenticated"] or r[3] != "SELECT"
                   or r[4] != "PERMISSIVE" for r in baseline)):
        raise PreparationError("existing_schema_revision_or_policies_unrecognized")
    return "prepared"


def _migrate(conn):
    cfg = Config()
    cfg.set_main_option("script_location", str(ROOT / "backend" / "alembic").replace("%", "%%"))
    if ScriptDirectory.from_config(cfg).get_heads() != [candidate.EXPECTED_REVISION]:
        raise PreparationError("unexpected_migration_head")
    cfg.attributes["connection"] = conn
    command.upgrade(cfg, candidate.EXPECTED_REVISION)


def _prepare(conn, *, apply, expected_database="postgres"):
    """Caller owns transaction. This function never commits or opens a new connection."""
    if conn.dialect.name != "postgresql" or not conn.in_transaction():
        raise PreparationError("explicit_postgresql_transaction_required")
    if not apply:
        _execute(conn, "SET TRANSACTION READ ONLY")
    if _execute(conn, "SELECT current_database()").scalar_one() != expected_database:
        raise PreparationError("unexpected_admin_database")
    _execute(conn, "SET LOCAL search_path TO public")
    _execute(conn, "SET LOCAL statement_timeout TO '60s'")
    _execute(conn, "SET LOCAL lock_timeout TO '3s'")
    # Serialize attempts from this tool on the same database. Other DB administrators
    # must still stop concurrent DDL before applying; this is not a global DDL lock.
    if apply and not _execute(conn, "SELECT pg_try_advisory_xact_lock(689792103, 53)").scalar_one():
        raise PreparationError("preparation_already_running")
    role = _execute(conn, """SELECT current_user, session_user,
        has_schema_privilege(current_user,'public','CREATE'),
        to_regprocedure('auth.uid()') IS NOT NULL,
        (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('anon','authenticated'))
        """).one()
    if tuple(role) != ("postgres", "postgres", True, True, 2):
        raise PreparationError("supabase_admin_or_auth_prerequisites_missing")
    state = _inspect(conn)
    if state == "prepared":
        return {"state": "already_prepared", "application_tables": len(candidate.TABLES),
                "migrations_run": False}
    if not apply:
        return {"state": "ready_to_prepare", "application_tables": 0, "migrations_run": False}
    _migrate(conn)
    if _inspect(conn) != "prepared":
        raise PreparationError("post_migration_verification_failed")
    return {"state": "prepared", "application_tables": len(candidate.TABLES), "migrations_run": True}


def prepare(raw, admin_dsn, confirmation, *, apply=False):
    """Public entrypoint: validate target and credentials, then isolated transaction."""
    report = {"ok": False, "active_configuration_changed": False,
              "credentials_saved": False, "activation_performed": False,
              "commit_status": "not_attempted"}
    engine = None
    stage = "configuration"
    try:
        config = candidate.validate(raw)
        url = verify_target(config, admin_dsn, confirmation, apply)
        stage = "candidate_preflight"
        candidate.probe_api(config)
        candidate.probe_database(config)
        stage = "admin_database"
        # Do not forward user query parameters, use an explicit TLS-verified
        # connection and the CA from the already validated candidate profile.
        def connect():
            return psycopg.connect(host=config.db_host, port=5432, dbname="postgres",
                user=url.username, password=url.password, sslmode="verify-full",
                sslrootcert=config.ca, connect_timeout=8,
                options=("-c search_path=public -c statement_timeout=60000 -c lock_timeout=3000"
                         + (" -c default_transaction_read_only=on" if not apply else "")),
                application_name="erp-candidate-schema-preparation")

        engine = create_engine("postgresql+psycopg://", creator=connect, poolclass=NullPool,
                               hide_parameters=True, echo=False)
        with engine.connect() as conn:
            with conn.begin() as transaction:
                stage = "schema_preparation"
                result = _prepare(conn, apply=apply)
                if result["migrations_run"]:
                    report["commit_status"] = "unknown"
                    transaction.commit()
                    report["commit_status"] = "committed"
                else:
                    transaction.rollback()
                    report["commit_status"] = "no_changes"
        report.update(result, ok=True, stage="complete")
    except (PreparationError, candidate.InvalidCandidate) as exc:
        report.update(stage=stage, error=str(exc))
    except Exception:
        report.update(stage=stage, error="preparation_failed_check_target_before_retry")
    finally:
        if engine is not None:
            engine.dispose()
    return report


def main():
    parser = argparse.ArgumentParser(description="Inspect or prepare a saved candidate project only")
    parser.add_argument("profile")
    parser.add_argument("--apply", action="store_true", help="apply fresh schema (default is plan)")
    args = parser.parse_args()
    try:
        if not sys.stdin.isatty() or not sys.stderr.isatty():
            raise PreparationError("interactive_terminal_required")
        vault = Vault()
        payload = vault.load(args.profile, getpass("Profile passphrase: "))
        with vault.materialize(payload) as raw:
            ref = raw["project_ref"]
            print(f"Target candidate: {ref}. Active configuration will not change.")
            confirm = input(f"Type {'PREPARE' if args.apply else 'PLAN'} {ref}: ")
            admin = getpass("Temporary postgres connection URL (not saved): ")
            result = prepare(raw, admin, confirm, apply=args.apply)
    except (Exception, KeyboardInterrupt):
        result = {"ok": False, "stage": "profile", "error": "profile_or_input_failed"}
    print(json.dumps(result, sort_keys=True))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
