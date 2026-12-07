from __future__ import annotations

import os
import secrets
import subprocess
import uuid
from pathlib import Path

import pytest


@pytest.mark.skipif(
    os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1",
    reason="requires the explicitly enabled disposable PostgreSQL role-test service",
)
def test_runtime_setup_cli_full_catalog_rls_and_serial_ingestion(tmp_path, monkeypatch):
    """Run real role DDL, the setup-cloud-ci --verify-runtime CLI, and fixture-scope probes."""
    from psycopg import connect, sql
    from sqlalchemy import create_engine
    from sqlalchemy.engine import URL, make_url

    from backend.app import models as _models  # register the complete application schema
    from backend.app.database import Base
    from backend.scripts.cloud_ci_roles import (
        CLEANUP_DELETE,
        CLEANUP_INSERT,
        CLEANUP_POLICIES,
        CLEANUP_SELECT,
        CLEANUP_UPDATE,
        PROJECT_REF,
        RUNTIME_POLICIES,
        expected_privileges,
        normalize_policy_expression,
    )
    from backend.scripts.setup_cloud_ci import (
        postgres_scram_verifier,
        provision_role,
        repair_runtime_sequence_grant,
        psycopg_conninfo_from_url,
        target_tables,
    )

    del _models
    raw_test_url = os.environ["ERPSON_CI_ROLE_TEST_URL"]
    base_url = make_url(raw_test_url)
    assert base_url.drivername.startswith("postgresql")
    assert base_url.host in {"127.0.0.1", "localhost", "::1"}
    assert base_url.database == "erp_phase231"
    assert base_url.username == "postgres"

    runtime_role = "erp_cloud_ci_runtime"
    cleanup_role = "erp_cloud_ci_cleanup"
    test_db = f"ci_role_e2e_{uuid.uuid4().hex[:12]}"
    created_roles: list[str] = []
    admin_conninfo = psycopg_conninfo_from_url(base_url)
    with connect(admin_conninfo, autocommit=True) as server:
        existing = {row[0] for row in server.execute(
            "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", ([runtime_role, cleanup_role],)
        ).fetchall()}
        assert not existing, "Disposable PostgreSQL service unexpectedly contains fixed CI role names."
        server.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(test_db)))

    try:
        db_url = base_url.set(database=test_db)
        runtime_targets = target_tables(RUNTIME_POLICIES)
        cleanup_targets = target_tables(CLEANUP_POLICIES)
        assert runtime_targets == set(RUNTIME_POLICIES)
        assert cleanup_targets == set(CLEANUP_POLICIES)

        admin_db_conninfo = psycopg_conninfo_from_url(db_url)
        with connect(admin_db_conninfo) as owner:
            columns = "id text, email varchar(320), tenant_id text, factory_id text, gateway_id text, machine_id text, message_id text"
            all_app_tables = set(Base.metadata.tables)
            policy_tables = runtime_targets | cleanup_targets
            for table in sorted(all_app_tables):
                if table == "telemetry":
                    owner.execute("""
                        CREATE TABLE public.telemetry (
                            id serial PRIMARY KEY, message_id text, tenant_id text, factory_id text,
                            gateway_id text, machine_id text
                        )
                    """)
                else:
                    owner.execute(sql.SQL("CREATE TABLE public.{} ({})").format(
                        sql.Identifier(table), sql.SQL(columns)))
                if table in policy_tables:
                    owner.execute(sql.SQL("ALTER TABLE public.{} ENABLE ROW LEVEL SECURITY").format(
                        sql.Identifier(table)))
            owner.execute("CREATE TABLE public.alembic_version (version_num varchar(32) NOT NULL)")
            owner.execute("INSERT INTO public.alembic_version VALUES ('91485b87d171')")
            owner.execute("""
                INSERT INTO public.telemetry (message_id,tenant_id,factory_id,gateway_id,machine_id) VALUES
                ('ci-seed-msg','phase22-int-tenant-a','phase231-ci-factory-a','phase231-ci-gateway-a','phase231-ci-furnace-melt-01'),
                ('mac-seed-msg','phase22-int-tenant-a','phase22-int-factory-a','phase22-sim-gateway-a','furnace-melt-01')
            """)

        runtime_password = secrets.token_urlsafe(48)
        cleanup_password = secrets.token_urlsafe(48)
        assert postgres_scram_verifier(runtime_password).startswith("SCRAM-SHA-256$4096:")
        assert postgres_scram_verifier(cleanup_password).startswith("SCRAM-SHA-256$4096:")

        # Apply separately as each interactive wizard operation does; the policy mapping is role-specific.
        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, runtime_role, runtime_password)
        created_roles.append(runtime_role)
        with connect(admin_conninfo) as server:
            assert server.execute("SELECT 1 FROM pg_roles WHERE rolname=%s", (cleanup_role,)).fetchone() is None

        runtime_url = URL.create(
            "postgresql+psycopg", username=runtime_role, password=runtime_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"},
        )
        runtime_conninfo = psycopg_conninfo_from_url(runtime_url)
        secret_dir = tmp_path / "ci-private"
        ca_path = tmp_path / "ci-only-ca.pem"
        ca_path.write_text("isolated CI placeholder; not used for this loopback-only test", encoding="utf-8")
        monkeypatch.setenv("ERPSON_CLOUD_CI_SECRET_DIR", str(secret_dir))
        from backend.scripts import setup_cloud_ci as setup
        setup.write_private(setup.secret_path("runtime_dsn"), runtime_url.render_as_string(hide_password=False))

        fixture_url = URL.create(
            "postgresql", username=f"erp_fixture.{PROJECT_REF}", password="fixture-placeholder",
            host=base_url.host, port=base_url.port, database=base_url.database,
            query={"sslmode": "verify-full", "sslrootcert": str(ca_path)},
        )
        cli_env = os.environ.copy()
        cli_env.update({
            "ERPSON_CLOUD_CI_SECRET_DIR": str(secret_dir),
            "ERPSON_CI_ROLE_SETUP_E2E": "1",
            "ERPSON_CI_ROLE_TEST_URL": raw_test_url,
            "ERPSON_SUPABASE_PROJECT_REF": PROJECT_REF,
            "ERPSON_EXPECTED_DB_HOST": base_url.host,
            "ERPSON_FIXTURE_DB_ROLE": "erp_fixture",
            "ERPSON_FIXTURE_DATABASE_URL": fixture_url.render_as_string(hide_password=False),
        })
        # Exercise the exact setup-cloud-ci CLI failure report, then the narrow repair twice.
        with connect(admin_db_conninfo) as owner:
            owner.execute("REVOKE USAGE ON SEQUENCE public.telemetry_id_seq FROM erp_cloud_ci_runtime")
        cli_path = str(Path(__file__).resolve().parents[1] / "setup-cloud-ci.sh")
        failed_cli = subprocess.run(
            [cli_path, "--verify-runtime"], cwd=Path(__file__).resolve().parents[1],
            env=cli_env, capture_output=True, text=True, check=False,
        )
        assert failed_cli.returncode != 0
        assert '"stage": "runtime_sequence_grants"' in failed_cli.stderr
        assert '"category": "sequence_privileges_mismatch"' in failed_cli.stderr
        assert runtime_password not in failed_cli.stdout + failed_cli.stderr
        assert "postgresql+psycopg://" not in failed_cli.stdout + failed_cli.stderr

        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                assert repair_runtime_sequence_grant(owner) is True
            with owner.transaction():
                assert repair_runtime_sequence_grant(owner) is False

        cli = subprocess.run(
            [cli_path, "--verify-runtime"], cwd=Path(__file__).resolve().parents[1],
            env=cli_env, capture_output=True, text=True, check=False,
        )
        assert cli.returncode == 0, cli.stderr
        assert "passed its read-only schema/RLS/grant/sequence preflight" in cli.stdout

        # Real role login and scoped synthetic fixture visibility.
        with connect(runtime_conninfo) as runtime:
            assert runtime.info.user == runtime_role
            assert runtime.execute("SELECT message_id FROM public.telemetry ORDER BY message_id").fetchall() == [("ci-seed-msg",)]
            assert runtime.execute("SELECT 1 FROM public.telemetry WHERE message_id='mac-seed-msg'").fetchall() == []
            # This exercises nextval on the actual PostgreSQL serial sequence, not just catalog grants.
            inserted_id = runtime.execute("""
                INSERT INTO public.telemetry (message_id,tenant_id,factory_id,gateway_id,machine_id)
                VALUES ('ci-ingest-msg','phase22-int-tenant-a','phase231-ci-factory-a',
                        'phase231-ci-gateway-a','phase231-ci-furnace-melt-01') RETURNING id
            """).fetchone()[0]
            assert inserted_id > 0
            assert runtime.execute("""
                SELECT has_sequence_privilege(current_user,'public.telemetry_id_seq','USAGE'),
                       has_sequence_privilege(current_user,'public.telemetry_id_seq','SELECT'),
                       has_sequence_privilege(current_user,'public.telemetry_id_seq','UPDATE')
            """).fetchone() == (True, False, False)

        # Cleanup role is created only in its separate transaction and cannot see/delete Mac rows.
        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, cleanup_role, cleanup_password)
        created_roles.append(cleanup_role)
        cleanup_url = URL.create(
            "postgresql+psycopg", username=cleanup_role, password=cleanup_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"},
        )
        with connect(psycopg_conninfo_from_url(cleanup_url)) as cleanup:
            assert cleanup.info.user == cleanup_role
            assert cleanup.execute("SELECT message_id FROM public.telemetry ORDER BY message_id").fetchall() == [
                ("ci-ingest-msg",), ("ci-seed-msg",)
            ]
            assert cleanup.execute("DELETE FROM public.telemetry WHERE message_id='mac-seed-msg'").rowcount == 0
            assert cleanup.execute("""
                SELECT has_sequence_privilege(current_user,'public.telemetry_id_seq','USAGE'),
                       has_sequence_privilege(current_user,'public.telemetry_id_seq','SELECT'),
                       has_sequence_privilege(current_user,'public.telemetry_id_seq','UPDATE')
            """).fetchone() == (False, False, False)

            expected_cleanup_privileges = expected_privileges(
                set(CLEANUP_POLICIES), CLEANUP_INSERT, CLEANUP_UPDATE, CLEANUP_DELETE)
            actual = cleanup.execute("""
                SELECT c.relname,p.privilege
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                CROSS JOIN (VALUES ('SELECT'),('INSERT'),('UPDATE'),('DELETE')) AS p(privilege)
                WHERE n.nspname='public' AND c.relkind IN ('r','p')
                  AND has_table_privilege(current_user,format('%I.%I',n.nspname,c.relname),p.privilege)
            """).fetchall()
            assert {(row[0], row[1]) for row in actual} == expected_cleanup_privileges

            policies = cleanup.execute("""
                SELECT tablename,policyname,cmd,qual,with_check,roles
                FROM pg_policies WHERE schemaname='public' AND tablename=ANY(%s)
                  AND current_user::name=ANY(roles)
            """, (list(CLEANUP_POLICIES),)).fetchall()
            assert len(policies) == len(CLEANUP_POLICIES)
            for table, policy_name, command, qual, check, roles in policies:
                expected = normalize_policy_expression(CLEANUP_POLICIES[table])
                assert policy_name == "cleanup_scope"
                assert command == "ALL"
                assert set(roles) == {cleanup_role}
                assert normalize_policy_expression(qual) == expected
                assert normalize_policy_expression(check) == expected

        with connect(admin_db_conninfo) as owner:
            assert owner.execute("SELECT message_id FROM public.telemetry WHERE message_id='mac-seed-msg'").fetchone() == ("mac-seed-msg",)
    finally:
        with connect(admin_conninfo, autocommit=True) as server:
            server.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(test_db)))
            for role in created_roles:
                server.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))
