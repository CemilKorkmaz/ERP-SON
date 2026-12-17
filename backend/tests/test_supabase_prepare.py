"""No cloud credentials or network: guards and disposable PostgreSQL schema acceptance."""
import json
import os
import uuid

import pytest
from sqlalchemy import create_engine, text

from backend.scripts import supabase_candidate as candidate
from backend.scripts import supabase_prepare as prep

REF = "abcdefghijklmnopqrst"
OTHER = "zyxwvutsrqponmlkjihg"
HOST = f"db.{REF}.supabase.co"
ADMIN = f"postgresql://postgres:admin-fixture-password@{HOST}:5432/postgres"
CI_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/erp_phase231"


@pytest.fixture
def raw(tmp_path, monkeypatch):
    for key in ("SUPABASE_URL", "SUPABASE_PROJECT_REF", "VITE_SUPABASE_URL",
                "SUPABASE_DB_URL", "ERPSON_ACTIVE_SUPABASE_REF",
                "PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DATABASE_URL", "sqlite:///active-must-not-be-used.sqlite3")
    ca = tmp_path / "ca.pem"
    ca.write_text("synthetic")
    return dict(project_ref=REF, url=f"https://{REF}.supabase.co", db_host=HOST,
                publishable="sb_publishable_synthetic_test_only",
                secret="sb_secret_synthetic_test_only", ca=str(ca),
                database_url=f"postgresql://erp_runtime:runtime-fixture-password@{HOST}:5432/postgres")


@pytest.mark.parametrize("admin,confirmation", [
    (ADMIN, ""),
    (ADMIN, f"PLAN {REF}"),
    (ADMIN.replace(HOST, f"db.{OTHER}.supabase.co"), f"PREPARE {REF}"),
    (ADMIN.replace(":5432", ":6543"), f"PREPARE {REF}"),
    (ADMIN.replace("postgres:", "erp_runtime:", 1), f"PREPARE {REF}"),
    (ADMIN + "?sslmode=require", f"PREPARE {REF}"),
    (ADMIN + "?hostaddr=127.0.0.1", f"PREPARE {REF}"),
    (ADMIN + "?sslrootcert=foo", f"PREPARE {REF}"),
])
def test_invalid_target_never_connects(raw, monkeypatch, admin, confirmation):
    monkeypatch.setattr(candidate, "probe_api", lambda _: pytest.fail("unexpected network"))
    monkeypatch.setattr(prep, "create_engine", lambda *a, **k: pytest.fail("unexpected engine"))
    result = prep.prepare(raw, admin, confirmation, apply=True)
    assert not result["ok"] and result["stage"] == "configuration"
    assert result["commit_status"] == "not_attempted"


def test_protect_original_and_environment_project(raw, monkeypatch):
    monkeypatch.setattr(candidate, "probe_api", lambda _: pytest.fail("unexpected network"))
    cfg = candidate.validate(raw)
    monkeypatch.setenv("SUPABASE_URL", cfg.url)
    assert prep.prepare(raw, ADMIN, f"PREPARE {REF}", apply=True)["error"] == "active_project_protected"
    raw = {key: value.replace(REF, prep.PROTECTED_REF) for key, value in raw.items()}
    assert prep.prepare(raw, ADMIN.replace(REF, prep.PROTECTED_REF),
                        f"PREPARE {prep.PROTECTED_REF}", apply=True)["error"] == "active_project_protected"


def test_pooler_admin_bound_to_project(raw):
    host = "aws-0-eu-west-1.pooler.supabase.com"
    raw.update(db_host=host,
               database_url=f"postgresql://erp_runtime.{REF}:fixture@{host}:5432/postgres")
    cfg = candidate.validate(raw)
    admin = f"postgresql://postgres.{REF}:fixture@{host}:5432/postgres"
    assert prep.verify_target(cfg, admin, f"PLAN {REF}", False).username == f"postgres.{REF}"
    with pytest.raises(prep.PreparationError, match="admin_connection_must_match_candidate"):
        prep.verify_target(cfg, admin.replace(REF, OTHER), f"PLAN {REF}", False)


def test_libpq_routing_overrides_rejected(raw, monkeypatch):
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    monkeypatch.setattr(candidate, "probe_api", lambda _: pytest.fail("unexpected network"))
    assert prep.prepare(raw, ADMIN, f"PLAN {REF}")["error"] == "libpq_routing_overrides_not_allowed"


def test_driver_parameters_and_redaction(raw, monkeypatch):
    monkeypatch.setattr(candidate, "probe_api", lambda _: {})
    monkeypatch.setattr(candidate, "probe_database", lambda _: {})
    def connection(**kwargs):
        assert kwargs["host"] == HOST and kwargs["user"] == "postgres"
        assert kwargs["sslmode"] == "verify-full" and kwargs["sslrootcert"] == raw["ca"]
        assert "default_transaction_read_only=on" in kwargs["options"]
        raise RuntimeError("admin-fixture-password " + raw["secret"])
    monkeypatch.setattr(prep.psycopg, "connect", connection)
    before = dict(os.environ)
    result = prep.prepare(raw, ADMIN, f"PLAN {REF}")
    assert not result["ok"] and result["stage"] == "admin_database"
    assert "admin-fixture-password" not in json.dumps(result) and raw["secret"] not in json.dumps(result)
    assert dict(os.environ) == before


@pytest.fixture
def disposable():
    # Accept only the hard-coded CI service, never a developer/customer DSN.
    if os.getenv("ERPSON_PG_TEST_ENABLE") != "1":
        pytest.skip("requires disposable CI PostgreSQL")
    if os.getenv("ERPSON_PG_TEST_URL") != CI_URL:
        pytest.skip("requires exact disposable CI service configuration")
    name = "erp_schema53_" + uuid.uuid4().hex
    admin = create_engine(CI_URL, isolation_level="AUTOCOMMIT")
    engine = None
    existed = False
    new_roles = []
    try:
        with admin.connect() as conn:
            for role in ("anon", "authenticated"):
                if not conn.execute(text("SELECT 1 FROM pg_roles WHERE rolname=:r"), {"r": role}).scalar():
                    conn.exec_driver_sql(f'CREATE ROLE "{role}" NOLOGIN')
                    new_roles.append(role)
            conn.exec_driver_sql(f'CREATE DATABASE "{name}"')
            existed = True
        engine = create_engine(CI_URL.rsplit("/", 1)[0] + "/" + name)
        with engine.begin() as conn:
            conn.exec_driver_sql("CREATE SCHEMA auth")
            conn.exec_driver_sql("CREATE FUNCTION auth.uid() RETURNS uuid LANGUAGE sql STABLE AS $$ SELECT NULL::uuid $$")
        yield engine, name
    finally:
        if engine is not None:
            engine.dispose()
        with admin.connect() as conn:
            if existed:
                conn.exec_driver_sql(f'DROP DATABASE "{name}" WITH (FORCE)')
            for role in new_roles:
                conn.exec_driver_sql(f'DROP ROLE "{role}"')
        admin.dispose()


@pytest.mark.integration
def test_real_postgres_plan_apply_repeat_and_no_active_engine(disposable, monkeypatch):
    engine, name = disposable
    # Deliberately invalid active DSN: explicit Alembic connection must bypass it.
    monkeypatch.setenv("DATABASE_URL", "must-not-be-parsed")
    with engine.connect() as conn, conn.begin() as tx:
        assert prep._prepare(conn, apply=False, expected_database=name)["state"] == "ready_to_prepare"
        assert conn.exec_driver_sql("SHOW transaction_read_only").scalar_one() == "on"
        tx.rollback()
    with engine.begin() as conn:
        assert prep._inspect(conn) == "empty"
        result = prep._prepare(conn, apply=True, expected_database=name)
        assert result == {"state": "prepared", "application_tables": 29, "migrations_run": True}
    with engine.begin() as conn:
        assert prep._prepare(conn, apply=True, expected_database=name)["state"] == "already_prepared"
        assert conn.exec_driver_sql("SELECT count(*) FROM public.telemetry").scalar_one() == 0
        assert conn.exec_driver_sql("SELECT version_num FROM public.alembic_version").scalar_one() == candidate.EXPECTED_REVISION
        assert conn.exec_driver_sql("SELECT count(*) FROM pg_policies WHERE schemaname='public'").scalar_one() == 12
        assert conn.exec_driver_sql("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relrowsecurity").scalar_one() == 29


@pytest.mark.integration
def test_real_postgres_rejects_unrelated_schema(disposable):
    engine, name = disposable
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE public.unrelated (id integer)")
        conn.exec_driver_sql("INSERT INTO public.unrelated VALUES (42)")
    with pytest.raises(prep.PreparationError, match="nonempty_or_unrecognized_public_schema"):
        with engine.begin() as conn:
            prep._prepare(conn, apply=True, expected_database=name)
    with engine.begin() as conn:
        assert conn.exec_driver_sql("SELECT id FROM public.unrelated").scalar_one() == 42
        assert conn.exec_driver_sql("SELECT to_regclass('public.alembic_version')").scalar_one() is None


@pytest.mark.integration
def test_real_postgres_migrations_rollback_as_one_transaction(disposable, monkeypatch):
    engine, name = disposable
    actual = prep._migrate
    def fail_after_migration(conn):
        actual(conn)
        raise prep.PreparationError("forced_post_migration_failure")
    monkeypatch.setattr(prep, "_migrate", fail_after_migration)
    with pytest.raises(prep.PreparationError, match="forced_post_migration_failure"):
        with engine.begin() as conn:
            prep._prepare(conn, apply=True, expected_database=name)
    with engine.begin() as conn:
        assert prep._inspect(conn) == "empty"
