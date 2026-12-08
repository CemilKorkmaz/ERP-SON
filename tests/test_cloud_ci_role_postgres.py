from __future__ import annotations

import hashlib
import json
import os
import secrets
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest


@pytest.mark.skipif(
    os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1",
    reason="requires the explicitly enabled disposable PostgreSQL role-test service",
)
def test_full_ci_cleanup_preflight_cli_benchmark_profile_and_fixture_isolation(tmp_path, monkeypatch):
    """Exercise provisioning, fixture seed, both verification CLIs and scoped cleanup on PG 17."""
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
        FACTORY,
        GATEWAY,
        MACHINES,
        PROJECT_REF,
        ROLE_POLICY_NAMES,
        RUNTIME_POLICIES,
        TENANT_A,
        expected_privileges,
    )
    import sys
    if str(Path(__file__).resolve().parents[1]) not in sys.path:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

    from backend.scripts.setup_cloud_ci import (
        postgres_scram_verifier,
        provision_role,
        psycopg_conninfo_from_url,
        secret_path,
        write_private,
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
    fixture_role = "erp_fixture"
    test_db = f"ci_role_e2e_{uuid.uuid4().hex[:12]}"
    created_roles: list[str] = []
    admin_conninfo = psycopg_conninfo_from_url(base_url)
    with connect(admin_conninfo, autocommit=True) as server:
        fixed_roles = {row[0] for row in server.execute(
            "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)",
            ([runtime_role, cleanup_role, fixture_role],),
        ).fetchall()}
        assert not fixed_roles, "Disposable PostgreSQL service unexpectedly contains fixed CI roles."
        server.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(test_db)))

    try:
        db_url = base_url.set(database=test_db)
        admin_db_conninfo = psycopg_conninfo_from_url(db_url)
        schema_engine = create_engine(db_url)
        Base.metadata.create_all(schema_engine)
        with schema_engine.begin() as schema:
            schema.exec_driver_sql("CREATE TABLE public.alembic_version (version_num varchar(32) NOT NULL)")
            schema.exec_driver_sql("INSERT INTO public.alembic_version VALUES ('91485b87d171')")
            schema.exec_driver_sql("""
                INSERT INTO public.tenants (id,name,slug,is_active,created_at)
                VALUES ('phase22-int-tenant-a','Synthetic tenant A','phase22-int-tenant-a',TRUE,now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.factories (id,tenant_id,name,timezone,is_active,created_at)
                VALUES ('phase22-int-factory-a','phase22-int-tenant-a','Mac Phase 2.2 fixture','Europe/Istanbul',TRUE,now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.gateways (id,tenant_id,factory_id,name,credential_hash,created_at)
                VALUES ('phase22-sim-gateway-a','phase22-int-tenant-a','phase22-int-factory-a',
                        'Mac Phase 2.2 gateway',repeat('a',64),now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.machines
                    (id,tenant_id,factory_id,gateway_id,name,machine_type,is_active,created_at)
                VALUES ('furnace-melt-01','phase22-int-tenant-a','phase22-int-factory-a',
                        'phase22-sim-gateway-a','Mac Phase 2.2 furnace','aluminum_melting_furnace',TRUE,now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.telemetry
                    (message_id,tenant_id,factory_id,gateway_id,machine_id,timestamp,received_at,
                     source,quality,values_json)
                VALUES ('mac-fixture-message','phase22-int-tenant-a','phase22-int-factory-a',
                        'phase22-sim-gateway-a','furnace-melt-01',now(),now(),'simulation','GOOD','{"fixture":"Mac Phase 2.2"}'::jsonb)
            """)
        schema_engine.dispose()

        runtime_targets = set(RUNTIME_POLICIES)
        cleanup_targets = set(CLEANUP_POLICIES)
        seed_targets = {"tenants", "factories", "gateways", "plc_devices", "machines", "tags", "tag_mappings"}
        policy_targets = runtime_targets | cleanup_targets | seed_targets
        fixture_password = secrets.token_urlsafe(36)
        runtime_password = secrets.token_urlsafe(48)
        cleanup_password = secrets.token_urlsafe(48)
        token = secrets.token_urlsafe(48)
        assert postgres_scram_verifier(runtime_password).startswith("SCRAM-SHA-256$4096:")
        assert postgres_scram_verifier(cleanup_password).startswith("SCRAM-SHA-256$4096:")

        with connect(admin_db_conninfo) as owner:
            for table in sorted(policy_targets):
                owner.execute(sql.SQL("ALTER TABLE public.{} ENABLE ROW LEVEL SECURITY").format(sql.Identifier(table)))
            owner.execute(sql.SQL("""
                CREATE ROLE erp_fixture LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE
                    NOINHERIT NOREPLICATION NOBYPASSRLS
            """).format(sql.Literal(fixture_password)))
            created_roles.append(fixture_role)
            owner.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO erp_fixture").format(sql.Identifier(test_db)))
            owner.execute("GRANT USAGE ON SCHEMA public TO erp_fixture")
            owner.execute("GRANT SELECT ON TABLE public.alembic_version TO erp_fixture")
            seed_privileges = ("tenants", "factories", "gateways", "plc_devices", "machines", "tags", "tag_mappings")
            for table in seed_privileges:
                owner.execute(sql.SQL("GRANT SELECT,INSERT,UPDATE ON TABLE public.{} TO erp_fixture").format(sql.Identifier(table)))
                predicate = ("id='phase22-int-tenant-a'" if table == "tenants"
                             else "tenant_id='phase22-int-tenant-a'")
                owner.execute(sql.SQL("CREATE POLICY erp_fixture_phase22_scope ON public.{} FOR ALL TO erp_fixture USING ({}) WITH CHECK ({})").format(
                    sql.Identifier(table), sql.SQL(predicate), sql.SQL(predicate)))
        # The role setup's existing provisioner builds the fixed allowlists/policies in separate transactions.
        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, runtime_role, runtime_password)
        created_roles.append(runtime_role)
        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, cleanup_role, cleanup_password)
        created_roles.append(cleanup_role)

        runtime_url = URL.create("postgresql+psycopg", username=runtime_role, password=runtime_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"})
        cleanup_url = URL.create("postgresql+psycopg", username=cleanup_role, password=cleanup_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"})
        fixture_login_url = URL.create("postgresql+psycopg", username=fixture_role, password=fixture_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"})
        ca_path = tmp_path / "test-root-ca.pem"
        ca_path.write_text("disposable local regression placeholder; TLS disabled only under guarded E2E override", encoding="utf-8")
        secret_dir = tmp_path / "ci-private"
        monkeypatch.setenv("ERPSON_CLOUD_CI_SECRET_DIR", str(secret_dir))
        write_private(secret_path("gateway_token"), token)
        write_private(secret_path("runtime_dsn"), runtime_url.render_as_string(hide_password=False))
        write_private(secret_path("cleanup_dsn"), cleanup_url.render_as_string(hide_password=False))

        # load_local_configuration needs a syntactically valid, CA-verified fixture DSN;
        # it is never connected to in this isolated workflow. Seed itself uses the guarded loopback DSN.
        fixture_config_url = URL.create("postgresql+psycopg", username=fixture_role, password=fixture_password,
            host=base_url.host, port=base_url.port, database=test_db,
            query={"sslmode": "verify-full", "sslrootcert": str(ca_path)})
        cli_env = os.environ.copy()
        cli_env.update({
            "ERPSON_CLOUD_CI_SECRET_DIR": str(secret_dir),
            "ERPSON_CI_ROLE_SETUP_E2E": "1",
            "ERPSON_CI_ROLE_TEST_URL": raw_test_url,
            "ERPSON_CLOUD_TEST_ENABLE": "1",
            "ERPSON_SUPABASE_PROJECT_REF": PROJECT_REF,
            "SUPABASE_URL": f"https://{PROJECT_REF}.supabase.co",
            "ERPSON_EXPECTED_DB_HOST": base_url.host,
            "ERPSON_FIXTURE_DB_ROLE": fixture_role,
            "ERPSON_FIXTURE_DATABASE_URL": fixture_config_url.render_as_string(hide_password=False),
        })
        repo = Path(__file__).resolve().parents[1]
        setup_cli = str(repo / "setup-cloud-ci.sh")

        # The actual --seed-fixture setup CLI runs the additive fixture seeder against only this PG DB.
        seed_env = dict(cli_env)
        seed_env["ERPSON_FIXTURE_DATABASE_URL"] = fixture_login_url.render_as_string(hide_password=False)
        seeded = subprocess.run([setup_cli, "--seed-fixture"], cwd=repo, env=seed_env,
                                input=f"{PROJECT_REF}\n", capture_output=True, text=True, check=False)
        assert seeded.returncode == 0, seeded.stderr
        assert token not in seeded.stdout + seeded.stderr
        assert "CI fixture seed completed" in seeded.stdout

        # Verify the runtime CLI and actual PostgreSQL login/serial sequence.
        verified_runtime = subprocess.run([setup_cli, "--verify-runtime"], cwd=repo, env=cli_env,
                                          capture_output=True, text=True, check=False)
        assert verified_runtime.returncode == 0, verified_runtime.stderr
        assert "passed its read-only schema/RLS/grant/sequence preflight" in verified_runtime.stdout
        assert runtime_password not in verified_runtime.stdout + verified_runtime.stderr
        assert "postgresql+psycopg://" not in verified_runtime.stdout + verified_runtime.stderr

        cleanup_cli = subprocess.run([setup_cli, "--verify-cleanup"], cwd=repo, env=cli_env,
                                     capture_output=True, text=True, check=False)
        assert cleanup_cli.returncode == 0, cleanup_cli.stderr
        cleanup_report = json.loads(cleanup_cli.stdout)
        assert cleanup_report == {
            "ok": True, "stage": "cleanup_readonly_verification", "category": "passed",
            "read_only_transaction": True, "writes_performed": False,
        }
        assert token not in cleanup_cli.stdout + cleanup_cli.stderr
        assert cleanup_password not in cleanup_cli.stdout + cleanup_cli.stderr
        assert "postgresql+psycopg://" not in cleanup_cli.stdout + cleanup_cli.stderr

        # Each failure class is produced by the real --verify-cleanup CLI and contains no secrets.
        cleanup_secret_path = secret_path("cleanup_dsn")
        cleanup_dsn_saved = cleanup_secret_path.read_text(encoding="utf-8")

        def expect_cleanup_category(category: str):
            result = subprocess.run([setup_cli, "--verify-cleanup"], cwd=repo, env=cli_env,
                                    capture_output=True, text=True, check=False)
            assert result.returncode != 0, result.stdout
            report = json.loads(result.stderr)
            assert report["category"] == category, report
            assert report["writes_performed"] is False
            for secret in (token, cleanup_password, runtime_password, fixture_password):
                assert secret not in result.stdout + result.stderr
            assert "postgresql+psycopg://" not in result.stdout + result.stderr
            assert "credential_hash" not in result.stdout + result.stderr
            return report

        # TLS/host mismatch.
        wrong_host_url = cleanup_url.set(host="wrong.invalid").render_as_string(hide_password=False)
        cleanup_secret_path.write_text(wrong_host_url, encoding="utf-8")
        cleanup_secret_path.chmod(0o600)
        assert expect_cleanup_category("tls_or_connection_error")["read_only_transaction"] is False
        cleanup_secret_path.write_text(cleanup_dsn_saved, encoding="utf-8")
        cleanup_secret_path.chmod(0o600)

        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER ROLE erp_cloud_ci_cleanup BYPASSRLS")
        assert expect_cleanup_category("role_attributes_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER ROLE erp_cloud_ci_cleanup NOBYPASSRLS")

        with connect(admin_db_conninfo) as owner:
            owner.execute("REVOKE SELECT ON TABLE public.tenants FROM erp_cloud_ci_cleanup")
        assert expect_cleanup_category("effective_grants_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("GRANT SELECT ON TABLE public.tenants TO erp_cloud_ci_cleanup")

        # Deployed legacy cleanup_scope remains accepted; only a deliberate test mutation fails.
        with connect(admin_db_conninfo) as owner:
            owner.execute("DROP POLICY cleanup_scope ON public.tenants")
            owner.execute("CREATE POLICY wrong_cleanup_scope ON public.tenants FOR ALL TO erp_cloud_ci_cleanup USING (id='phase22-int-tenant-a') WITH CHECK (id='phase22-int-tenant-a')")
        assert expect_cleanup_category("rls_policy_name_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("DROP POLICY wrong_cleanup_scope ON public.tenants")
            owner.execute("CREATE POLICY cleanup_scope ON public.tenants FOR ALL TO erp_cloud_ci_cleanup USING (id='phase22-int-tenant-a') WITH CHECK (id='phase22-int-tenant-a')")

        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER POLICY cleanup_scope ON public.tenants USING (id='phase22-int-tenant-b') WITH CHECK (id='phase22-int-tenant-b')")
        assert expect_cleanup_category("rls_predicate_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER POLICY cleanup_scope ON public.tenants USING (id='phase22-int-tenant-a') WITH CHECK (id='phase22-int-tenant-a')")

        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.factories SET is_active=FALSE WHERE id='phase231-ci-factory-a'")
        assert expect_cleanup_category("fixture_missing")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.factories SET is_active=TRUE WHERE id='phase231-ci-factory-a'")

        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.gateways SET credential_hash=%s WHERE id=%s", ("0"*64, GATEWAY))
        assert expect_cleanup_category("gateway_token_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.gateways SET credential_hash=%s WHERE id=%s",
                          (hashlib.sha256(token.encode()).hexdigest(), GATEWAY))

        ci_machine = MACHINES[0]
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.machines SET is_active=FALSE WHERE id=%s", (ci_machine,))
        assert expect_cleanup_category("machine_ownership_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.machines SET is_active=TRUE WHERE id=%s", (ci_machine,))

        with connect(admin_db_conninfo) as owner:
            owner.execute("""
                INSERT INTO public.gateway_health
                    (id,tenant_id,gateway_id,observed_at,online,pending_count,details_json)
                VALUES (%s,%s,%s,now(),TRUE,0,'{}'::jsonb)
            """, (str(uuid.uuid4()), TENANT_A, GATEWAY))
        assert expect_cleanup_category("recent_gateway_heartbeat")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("DELETE FROM public.gateway_health WHERE tenant_id=%s AND gateway_id=%s",
                          (TENANT_A, GATEWAY))

        # Successful read-only CLI again after restoring the isolated fixture state.
        verified_cleanup = subprocess.run([setup_cli, "--verify-cleanup"], cwd=repo, env=cli_env,
                                          capture_output=True, text=True, check=False)
        assert verified_cleanup.returncode == 0, verified_cleanup.stderr
        assert json.loads(verified_cleanup.stdout)["read_only_transaction"] is True

        # The cleanup verifier's OPC UA config uses the same canonical fixture machine catalog.
        import importlib.util
        opcua_spec = importlib.util.spec_from_file_location(
            "cloud_opcua_e2e_cleanup_test", repo / "scripts/cloud_opcua_gateway_e2e.py")
        opcua_e2e = importlib.util.module_from_spec(opcua_spec)
        assert opcua_spec.loader is not None
        opcua_spec.loader.exec_module(opcua_e2e)
        opcua_config_path = tmp_path / "e2e-gateway.json"
        opcua_queue_path = tmp_path / "e2e-gateway.sqlite3"
        opcua_e2e.gateway_config("opc.tcp://127.0.0.1:4849/freeopcua/server/",
                                 opcua_queue_path, opcua_config_path)
        opcua_config = json.loads(opcua_config_path.read_text(encoding="utf-8"))
        assert {machine["machine_id"] for machine in opcua_config["machines"]} == set(MACHINES)
        assert ROLE_POLICY_NAMES[cleanup_role] == "cleanup_scope"
        assert len(CLEANUP_POLICIES) == 8

        benchmark_spec = importlib.util.spec_from_file_location(
            "phase231_benchmark_cleanup_test", repo / "scripts/phase231_mac_benchmark.py")
        benchmark = importlib.util.module_from_spec(benchmark_spec)
        assert benchmark_spec.loader is not None
        benchmark_spec.loader.exec_module(benchmark)
        FixtureCleanup = benchmark.FixtureCleanup
        generate_profile_rows = benchmark.generate_profile_rows
        benchmark_profile = {
            "tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY,
            "machines": [{"machine_id": machine, "tags": []} for machine in MACHINES],
        }
        normal_batch = generate_profile_rows(benchmark_profile, tuple(MACHINES), "ci-normal", datetime.now(timezone.utc), 0)
        burst_rows = generate_profile_rows(benchmark_profile, tuple(MACHINES), "ci-burst", datetime.now(timezone.utc), 3,
                                           count=600, interval_ms=1)
        assert {row["machine_id"] for row in normal_batch} == set(MACHINES)
        assert {row["machine_id"] for row in burst_rows} == set(MACHINES)
        assert all(not row["machine_id"].startswith("furnace-") for row in normal_batch + burst_rows)

        # Construct the read-checked cleanup guard before the synthetic runtime insert so it
        # can compensate only this run's IDs and restore the previously empty snapshots.
        monkeypatch.setenv("ERPSON_EXPECTED_DB_HOST", base_url.host)
        monkeypatch.setenv("ERPSON_FIXTURE_DATABASE_URL", cleanup_url.render_as_string(hide_password=False))
        monkeypatch.setenv("ERPSON_FIXTURE_DB_ROLE", cleanup_role)
        guard = FixtureCleanup(benchmark_profile, token, "phase231_ci")
        assert guard.preflight_result["read_only_transaction"] is True
        assert guard.machine_ids == sorted(MACHINES)
        test_message_id = "ci-owned-test-message"
        receipt_hash = hashlib.sha256(b"disposable synthetic payload").hexdigest()
        with connect(psycopg_conninfo_from_url(runtime_url)) as runtime:
            visible = runtime.execute("SELECT message_id FROM public.telemetry WHERE message_id='mac-fixture-message'").fetchall()
            assert visible == []
            with pytest.raises(Exception) as denied_delete:
                runtime.execute("DELETE FROM public.telemetry WHERE message_id='mac-fixture-message'")
            assert "InsufficientPrivilege" in type(denied_delete.value).__name__
            runtime.rollback()
        with connect(psycopg_conninfo_from_url(runtime_url)) as runtime:
            runtime.execute("""
                INSERT INTO public.telemetry
                    (message_id,tenant_id,factory_id,gateway_id,machine_id,timestamp,gateway_received_at,
                     received_at,source,quality,values_json)
                VALUES (%s,%s,%s,%s,%s,now(),now(),now(),'simulation','GOOD',%s::jsonb)
            """, (test_message_id,TENANT_A,FACTORY,GATEWAY,MACHINES[0],'{"temperature_actual":701}'))
            runtime.execute("""
                INSERT INTO public.telemetry_ingestion_receipts
                    (message_id,tenant_id,factory_id,gateway_id,payload_hash,accepted_at,disposition)
                VALUES (%s,%s,%s,%s,%s,now(),'inserted')
            """, (test_message_id,TENANT_A,FACTORY,GATEWAY,receipt_hash))
            runtime.execute("""
                INSERT INTO public.machine_latest_values
                    (tenant_id,machine_id,factory_id,gateway_id,timestamp,message_id,quality,source,values_json)
                VALUES (%s,%s,%s,%s,now(),%s,'GOOD','simulation','{"temperature_actual":701}'::jsonb)
            """, (TENANT_A,MACHINES[0],FACTORY,GATEWAY,test_message_id))

        with connect(psycopg_conninfo_from_url(cleanup_url)) as cleanup:
            assert cleanup.execute("SELECT message_id FROM public.telemetry WHERE message_id='mac-fixture-message'").fetchall() == []
            assert cleanup.execute("SELECT id FROM public.machines WHERE id='furnace-melt-01'").fetchall() == []
            assert cleanup.execute("DELETE FROM public.telemetry WHERE message_id='mac-fixture-message'").rowcount == 0
            with pytest.raises(Exception) as denied_update:
                cleanup.execute("UPDATE public.telemetry SET quality='BAD' WHERE message_id='mac-fixture-message'")
            assert "InsufficientPrivilege" in type(denied_update.value).__name__
            cleanup.rollback()

        guard.record([{"message_id": test_message_id}])
        assert guard.cleanup() is True
        with connect(admin_db_conninfo) as owner:
            assert owner.execute("SELECT 1 FROM public.telemetry WHERE message_id=%s", (test_message_id,)).fetchall() == []
            assert owner.execute("SELECT 1 FROM public.telemetry_ingestion_receipts WHERE message_id=%s", (test_message_id,)).fetchall() == []
            assert owner.execute("SELECT 1 FROM public.machine_latest_values WHERE tenant_id=%s AND machine_id=%s",
                                 (TENANT_A,MACHINES[0])).fetchall() == []
            mac_row = owner.execute("SELECT message_id,quality FROM public.telemetry WHERE message_id='mac-fixture-message'").fetchone()
            assert mac_row == ("mac-fixture-message", "GOOD")
            assert owner.execute("SELECT id FROM public.machines WHERE id='furnace-melt-01'").fetchone() == ("furnace-melt-01",)

    finally:
        with connect(admin_conninfo, autocommit=True) as server:
            server.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(test_db)))
            for role in reversed(created_roles):
                server.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))
