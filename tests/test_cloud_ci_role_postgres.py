from __future__ import annotations

import os
import secrets
import uuid

import pytest


@pytest.mark.skipif(
    os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1",
    reason="requires the explicitly enabled disposable PostgreSQL role-test service",
)
def test_role_setup_wizard_provisions_scram_roles_and_enforces_fixed_rls():
    """Exercise the same role provisioner and SQLAlchemy→libpq adapter against CI PostgreSQL."""
    from psycopg import connect, sql
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import URL, make_url

    from backend.scripts.cloud_ci_roles import (
        CLEANUP_POLICIES,
        PROJECT_REF,
        RUNTIME_POLICIES,
        expected_privileges,
        normalize_policy_expression,
    )
    from backend.scripts.cloud_preflight import verify_ci_runtime_scope
    from backend.scripts.setup_cloud_ci import (
        postgres_scram_verifier,
        provision_role,
        psycopg_conninfo_from_url,
        target_tables,
    )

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
        target = target_tables(RUNTIME_POLICIES)
        assert target == set(RUNTIME_POLICIES)
        assert target_tables(CLEANUP_POLICIES) == set(CLEANUP_POLICIES)

        admin_db_conninfo = psycopg_conninfo_from_url(db_url)
        with connect(admin_db_conninfo) as owner:
            columns = "id text, email text, tenant_id text, factory_id text, gateway_id text, machine_id text, message_id text"
            all_tables = set(RUNTIME_POLICIES) | set(CLEANUP_POLICIES)
            for table in sorted(all_tables):
                owner.execute(sql.SQL("CREATE TABLE public.{} ({})").format(
                    sql.Identifier(table), sql.SQL(columns)))
                owner.execute(sql.SQL("ALTER TABLE public.{} ENABLE ROW LEVEL SECURITY").format(
                    sql.Identifier(table)))
            owner.execute("CREATE TABLE public.alembic_version (version_num varchar(32) NOT NULL)")
            owner.execute("INSERT INTO public.alembic_version VALUES ('91485b87d171')")
            owner.execute("""
                INSERT INTO public.telemetry (id,tenant_id,factory_id,gateway_id,machine_id,message_id) VALUES
                ('ci-row','phase22-int-tenant-a','phase231-ci-factory-a','phase231-ci-gateway-a','phase231-ci-furnace-melt-01','ci-msg'),
                ('mac-row','phase22-int-tenant-a','phase22-int-factory-a','phase22-sim-gateway-a','furnace-melt-01','mac-msg')
            """)

        runtime_password = secrets.token_urlsafe(48)
        cleanup_password = secrets.token_urlsafe(48)
        for password in (runtime_password, cleanup_password):
            assert postgres_scram_verifier(password).startswith("SCRAM-SHA-256$4096:")

        # Provision one role per transaction, as the interactive wizard does. The URL deliberately
        # retains SQLAlchemy's +psycopg dialect marker; the adapter must produce valid libpq conninfo.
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
        # Successful login validates PostgreSQL's acceptance of the locally generated SCRAM verifier.
        with connect(runtime_conninfo) as runtime:
            assert runtime.info.user == runtime_role
            visible = runtime.execute("SELECT id FROM public.telemetry ORDER BY id").fetchall()
            assert visible == [("ci-row",)]

        runtime_engine = create_engine(runtime_url)
        try:
            with runtime_engine.connect() as runtime:
                assert verify_ci_runtime_scope(runtime) is None
        finally:
            runtime_engine.dispose()

        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, cleanup_role, cleanup_password)
        created_roles.append(cleanup_role)

        cleanup_url = URL.create(
            "postgresql+psycopg", username=cleanup_role, password=cleanup_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"},
        )
        cleanup_conninfo = psycopg_conninfo_from_url(cleanup_url)
        with connect(cleanup_conninfo) as cleanup:
            assert cleanup.info.user == cleanup_role
            assert cleanup.execute("SELECT id FROM public.telemetry ORDER BY id").fetchall() == [("ci-row",)]
            deleted = cleanup.execute("DELETE FROM public.telemetry WHERE id='mac-row'")
            assert deleted.rowcount == 0

            expected_cleanup_privileges = expected_privileges(
                set(CLEANUP_POLICIES),
                {"machine_latest_values"},
                {"machine_latest_values"},
                {"telemetry", "telemetry_ingestion_receipts", "machine_latest_values", "gateway_health"},
            )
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
            assert owner.execute("SELECT id FROM public.telemetry WHERE id='mac-row'").fetchone() == ("mac-row",)
    finally:
        with connect(admin_conninfo, autocommit=True) as server:
            server.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(test_db)))
            for role in created_roles:
                server.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))
