"""Read-only preflight for an explicitly authorized ERP-SON Supabase runtime DSN.

This script never runs migrations or writes rows. It fails closed unless the operator
sets the exact project ref, expected database host, TLS verification mode and root cert.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

EXPECTED_REF = "dycumykhciwzplyiqftz"
EXPECTED_REVISION = "91485b87d171"
def write_connection_budget_report(report: dict) -> None:
    """Write only bounded numeric connection-budget fields to a protected runner-temp file."""
    import stat
    target = os.getenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", "").strip()
    if not target:
        return
    encoded = json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    if len(encoded) > 16 * 1024:
        raise ValueError("Connection budget report exceeded its fixed size limit")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(target, flags, stat.S_IRUSR | stat.S_IWUSR)
    try:
        os.fchmod(fd, stat.S_IRUSR | stat.S_IWUSR)
        os.write(fd, encoded)
    finally:
        os.close(fd)


def fail(message: str, code: int = 2, *, stage: str = "configuration", category: str = "configuration_error",
         connection_budget: dict | None = None) -> int:
    """Emit only an allowlisted diagnostic; never include driver exception text or DSNs."""
    payload = {"ok": False, "stage": stage, "category": category, "error": message}
    if connection_budget is not None:
        payload["connection_budget"] = connection_budget
        try:
            write_connection_budget_report(connection_budget)
        except OSError:
            pass
    print(json.dumps(payload, indent=2), file=sys.stderr)
    return code


def _read_runtime_sessions(conn) -> list[tuple[int, str | None, str | None, float | None]]:
    """Read private server PID/app/state data; callers publish only safe aggregates."""
    from sqlalchemy import text
    rows = conn.execute(text("""
        SELECT pid, application_name, state,
               CASE WHEN state = 'idle' AND state_change IS NOT NULL
                    THEN GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - state_change)))
                    ELSE NULL END AS idle_age_seconds
        FROM pg_stat_activity
        WHERE usename = current_user AND pid <> pg_backend_pid()
        ORDER BY pid
    """)).all()
    return [(int(row[0]), row[1], row[2], float(row[3]) if row[3] is not None else None)
        for row in rows]


def _age_buckets_for_external_sessions(rows, *, api_application_name, additional_application_name,
        api_backend_pids, additional_backend_pids, api_pool_capacity, additional_pool_budget):
    from backend.app.runtime_connection_registry import application_name_matches
    verified_api = sorted(pid for pid, app, _state, _age in rows
        if pid in api_backend_pids and application_name_matches(app, api_application_name))
    verified_additional = sorted(pid for pid, app, _state, _age in rows
        if pid in additional_backend_pids and application_name_matches(app, additional_application_name))
    credited = set(verified_api[:api_pool_capacity]) | set(verified_additional[:additional_pool_budget])
    buckets = {"under_5_seconds": 0, "5_to_30_seconds": 0,
        "30_to_120_seconds": 0, "120_seconds_or_more": 0, "unknown": 0}
    for pid, _app, state, age in rows:
        if pid in credited or state != "idle":
            continue
        if age is None:
            key = "unknown"
        elif age < 5:
            key = "under_5_seconds"
        elif age < 30:
            key = "5_to_30_seconds"
        elif age < 120:
            key = "30_to_120_seconds"
        else:
            key = "120_seconds_or_more"
        buckets[key] += 1
    return buckets


def _build_budget_snapshot(rows, *, role_connection_limit, pool_size, max_overflow,
        api_process_count, reserved_connections, additional_pool_budget,
        api_application_name, additional_application_name, api_backend_pids, additional_backend_pids):
    from backend.app.connection_budget import attribute_runtime_sessions, calculate_connection_budget
    api_pool_capacity = api_process_count * (pool_size + max_overflow)
    ownership = attribute_runtime_sessions(
        [(pid, app, state) for pid, app, state, _age in rows],
        api_application_name=api_application_name, api_pool_budget=api_pool_capacity,
        additional_application_name=additional_application_name,
        additional_pool_budget=additional_pool_budget,
        api_backend_pids=api_backend_pids, additional_backend_pids=additional_backend_pids)
    budget = calculate_connection_budget(role_connection_limit=role_connection_limit,
        pool_size=pool_size, max_overflow=max_overflow, api_process_count=api_process_count,
        reserved_connections=reserved_connections, other_runtime_pool_budget=additional_pool_budget,
        other_runtime_connections=ownership["other_concurrent_runtime_connections"])
    budget.update(ownership)
    budget["other_idle_session_age_buckets"] = _age_buckets_for_external_sessions(
        rows, api_application_name=api_application_name,
        additional_application_name=additional_application_name,
        api_backend_pids=api_backend_pids, additional_backend_pids=additional_backend_pids,
        api_pool_capacity=api_pool_capacity, additional_pool_budget=additional_pool_budget)
    return budget


def _finalize_budget_observation(snapshots: list[dict], window_ms: float) -> dict:
    """Use two consecutive safe tail samples; keep initial/max counts for auditability."""
    if len(snapshots) < 2:
        raise ValueError("budget observation requires at least two samples")
    initial, final = snapshots[0], snapshots[-1]
    stable_after_initial = all(item.get("within_role_limit") is True for item in snapshots[1:])
    result = dict(final)
    result["within_role_limit"] = stable_after_initial
    result.update({
        "initial_external_session_count": initial["other_concurrent_runtime_connections"],
        "external_session_counts_over_window": [item["other_concurrent_runtime_connections"]
            for item in snapshots],
        "maximum_external_session_count_over_window": max(
            item["other_concurrent_runtime_connections"] for item in snapshots),
        "initial_planned_connection_budget": initial["planned_connection_budget"],
        "final_planned_connection_budget": final["planned_connection_budget"],
        "budget_wait_resolved": (initial.get("within_role_limit") is False and stable_after_initial),
        "budget_observation_samples": len(snapshots),
        "budget_observation_window_ms": round(max(0.0, window_ms), 3),
    })
    return result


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


def main(*, dispose_engine: bool = True, preserve_api_identity: bool = False) -> int:
    """Run read-only checks; optionally leave the shared API engine warm for serving."""
    from backend.scripts.local_env import load_cloud_local_env
    load_cloud_local_env(ROOT)
    if not preserve_api_identity:
        # Standalone CLI preflight labels its own connection. The integrated API
        # launcher preserves the API label and uses this same engine for serving.
        os.environ["ERPSON_DB_APPLICATION_NAME"] = "erp-son-cloud-preflight"
        os.environ["ERPSON_DB_PROCESS_LABEL"] = "cloud_preflight"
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
    from backend.app.database import (Base, engine, POOL_SIZE, MAX_OVERFLOW,
        POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)

    expected_tables = set(Base.metadata.tables)
    required_tables = expected_tables | {"alembic_version"}
    stage = "postgresql_connection"
    from backend.app.database_diagnostics import pool_snapshot
    pool_metrics_before = pool_snapshot(engine.pool, POOL_SIZE, MAX_OVERFLOW,
        POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)
    try:
        pool_wait_started = time.perf_counter()
        with engine.connect() as conn:
            preflight_pool_wait_ms = round((time.perf_counter() - pool_wait_started) * 1000, 3)
            version, role, superuser, bypass_rls, role_connection_limit = conn.execute(text("""
                SELECT current_setting('server_version'), current_user,
                       r.rolsuper, r.rolbypassrls, r.rolconnlimit
                FROM pg_roles r WHERE r.rolname = current_user
            """)).one()
            if role != expected_role:
                return fail(f"Connected as role '{role}', expected the configured dedicated {expected_role} role.",
                            stage="runtime_identity", category="unexpected_database_role")
            if superuser or bypass_rls:
                return fail("Runtime identity must be neither superuser nor BYPASSRLS.",
                            stage="runtime_identity", category="unsafe_role_attribute")

            stage = "connection_budget_preflight"
            connection_budget = None
            if role == "erp_cloud_ci_runtime":
                from backend.app.connection_budget import ConnectionBudgetError
                from backend.app.database_diagnostics import pool_snapshot
                from backend.app.runtime_connection_registry import active_backend_pids
                api_process_count = int(os.getenv("ERPSON_DB_API_PROCESS_COUNT", "1"))
                additional_pool_budget = int(os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET", "0"))
                reserved_connections = int(os.getenv("ERPSON_DB_RESERVED_CONNECTIONS", "1"))
                api_application_name = os.getenv("ERPSON_DB_API_APPLICATION_NAME", "")
                additional_application_name = os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME", "")
                registry_path = os.getenv("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", "")
                api_backend_pids = active_backend_pids(registry_path, "cloud_api")
                additional_backend_pids = active_backend_pids(registry_path, "opcua_e2e")
                try:
                    observation_started = time.monotonic()
                    sampled_rows = [_read_runtime_sessions(conn)]
                    # One warm engine connection serves all checks and the bounded,
                    # read-only observation window; no temporary pooler client is opened.
                    for _ in range(2):
                        time.sleep(0.25)
                        sampled_rows.append(_read_runtime_sessions(conn))
                    snapshots = [_build_budget_snapshot(rows,
                        role_connection_limit=int(role_connection_limit), pool_size=int(POOL_SIZE),
                        max_overflow=int(MAX_OVERFLOW), api_process_count=api_process_count,
                        reserved_connections=reserved_connections, additional_pool_budget=additional_pool_budget,
                        api_application_name=api_application_name,
                        additional_application_name=additional_application_name,
                        api_backend_pids=api_backend_pids, additional_backend_pids=additional_backend_pids)
                        for rows in sampled_rows]
                    connection_budget = _finalize_budget_observation(
                        snapshots, (time.monotonic() - observation_started) * 1000)
                    connection_budget.update({
                        "configured_pool_timeout_seconds": float(POOL_TIMEOUT_SECONDS),
                        "configured_connect_timeout_seconds": int(CONNECT_TIMEOUT_SECONDS),
                        "preflight_connection_excluded_from_observed_count": True,
                        "preflight_connection_reused": not dispose_engine,
                        "preflight_client_engine_disposed": bool(dispose_engine),
                        "preflight_connection_checkouts": 1,
                        "preflight_physical_connections_created": max(0,
                            int(pool_snapshot(engine.pool, POOL_SIZE, MAX_OVERFLOW,
                                POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)["new_connection_count"])
                            - int(pool_metrics_before["new_connection_count"])),
                        "write_performed": False,
                    })
                except (ValueError, TypeError, ConnectionBudgetError):
                    return fail("Runtime connection budget configuration is invalid or the CI role has no finite connection limit.",
                        stage=stage, category="connection_budget_invalid")
                if not connection_budget["within_role_limit"]:
                    connection_budget["block_reason"] = "connection_budget_exceeded"
                    try:
                        write_connection_budget_report(connection_budget)
                    except OSError:
                        pass
                    return fail("Configured concurrent runtime connection budget exceeds the actual PostgreSQL role CONNECTION LIMIT; no write performed.",
                        stage=stage, category="connection_budget_exceeded", connection_budget=connection_budget)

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
            pool_probe = conn.execute(text("SELECT 1")).scalar_one()
        if connection_budget is not None:
            pool_metrics_after = pool_snapshot(engine.pool, POOL_SIZE, MAX_OVERFLOW,
                POOL_TIMEOUT_SECONDS, CONNECT_TIMEOUT_SECONDS)
            connection_budget["preflight_pool_wait_ms"] = preflight_pool_wait_ms
            connection_budget["preflight_physical_connections_created"] = max(0,
                int(pool_metrics_after["new_connection_count"]) - int(pool_metrics_before["new_connection_count"]))
            connection_budget["preflight_connection_checkouts"] = 1
            write_connection_budget_report(connection_budget)
        print(json.dumps({
            "ok": True,
            "project_ref": EXPECTED_REF,
            "database_host": expected_host,
            "server_version": version,
            "runtime_role": role,
            "runtime_profile": "ci_bounded" if role == "erp_cloud_ci_runtime" else "legacy_app_runtime",
            "runtime_role_connection_limit": int(role_connection_limit),
            "connection_budget": connection_budget,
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
        if dispose_engine:
            engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
