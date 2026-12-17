"""Guarded candidate runtime grants plus first administrator/tenant bootstrap."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from getpass import getpass
import json
import re
import sys
from uuid import UUID, uuid4

import httpx
import psycopg
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

from backend.scripts import supabase_candidate as candidate
from backend.scripts import supabase_prepare as prepare
from backend.scripts import supabase_runtime_policy as policy
from backend.scripts.supabase_vault import Vault

# Existing UserContext.can() recognizes these exact role codes. The initial
# catalog is created only on a completely empty candidate; no demo users/data.
ROLES = {
    "tenant_admin": "Müşteri Yöneticisi", "owner": "Şirket Sahibi",
    "factory_manager": "Fabrika Yöneticisi", "production_manager": "Üretim Yöneticisi",
    "automation_engineer": "Otomasyon Mühendisi", "maintenance": "Bakım",
    "operator": "Operatör", "viewer": "İzleyici",
}
OPERATIONS = ("grants", "invite", "bootstrap")


class AccessError(ValueError):
    """Only fixed diagnostic codes; never raw exceptions or credentials."""


def _query(conn, sql, **params):
    return conn.execute(text(sql), params)


def _role_and_schema(conn, expected_database, apply):
    if conn.dialect.name != "postgresql" or not conn.in_transaction():
        raise AccessError("explicit_postgresql_transaction_required")
    if not apply:
        _query(conn, "SET TRANSACTION READ ONLY")
    if _query(conn, "SELECT current_database()").scalar_one() != expected_database:
        raise AccessError("unexpected_admin_database")
    _query(conn, "SET LOCAL search_path TO public")
    _query(conn, "SET LOCAL statement_timeout TO '60s'")
    _query(conn, "SET LOCAL lock_timeout TO '3s'")
    if apply and not _query(conn, "SELECT pg_try_advisory_xact_lock(689792103, 53)").scalar_one():
        raise AccessError("candidate_setup_already_running")
    if tuple(_query(conn, "SELECT current_user, session_user").one()) != ("postgres", "postgres"):
        raise AccessError("supabase_admin_required")
    if prepare._inspect(conn) != "prepared":
        raise AccessError("prepare_candidate_schema_first")
    role = _query(conn, """SELECT rolcanlogin, rolsuper, rolbypassrls, rolcreatedb,
        rolcreaterole, rolreplication,
        EXISTS (SELECT 1 FROM pg_auth_members WHERE member=r.oid),
        has_schema_privilege(r.oid, 'public', 'CREATE'),
        has_database_privilege(r.oid, current_database(), 'CREATE'),
        EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='public' AND c.relowner=r.oid)
        FROM pg_roles r WHERE rolname='erp_runtime'""").one_or_none()
    if role is None or not role[0] or any(role[1:]):
        raise AccessError("unsafe_runtime_role_or_membership")
    if _query(conn, """SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN ('anon','authenticated')
        AND (has_schema_privilege(oid,'public','CREATE') OR has_database_privilege(oid,current_database(),'CREATE')
        OR pg_has_role(oid,'erp_runtime'::name,'MEMBER')))""").scalar_one():
        raise AccessError("unsafe_data_api_role")


def _runtime_policy_state(conn):
    rows = _query(conn, """SELECT tablename, policyname, roles::text[], cmd, permissive, qual, with_check
        FROM pg_policies WHERE schemaname='public'""").all()
    _, state = policy.classify_runtime_policies(rows)
    return state


def _empty(conn):
    # Identifiers are fixed constants, never operator input.
    query = " UNION ALL ".join(f'SELECT 1 FROM public."{t}"' for t in sorted(candidate.TABLES))
    return not _query(conn, "SELECT EXISTS (" + query + ")").scalar_one()


def _privileges(conn, *, exact):
    """Check effective ACLs including column grants, inherited PUBLIC ACLs and grant options."""
    table_privileges = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"]
    if int(_query(conn, "SHOW server_version_num").scalar_one()) >= 170000:
        table_privileges.append("MAINTAIN")
    rows = _query(conn, """SELECT r.role, c.relname, p.priv,
        has_table_privilege(r.role, c.oid, p.priv),
        has_table_privilege(r.role, c.oid, p.priv || ' WITH GRANT OPTION')
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN unnest(ARRAY['erp_runtime','anon','authenticated']::name[]) r(role)
        CROSS JOIN unnest(CAST(:privileges AS text[])) p(priv)
        WHERE n.nspname='public' AND c.relkind IN ('r','p')""", privileges=table_privileges).all()
    for role, table, privilege, actual, grantable in rows:
        expected = ((role == policy.ROLE and (privilege == "SELECT" and table in policy.SELECT
                     or privilege == "INSERT" and table in policy.INSERT))
                    or (role == "authenticated" and privilege == "SELECT" and table in prepare.POLICY_TABLES))
        if grantable or actual and not expected or (expected and not actual and (exact or role != policy.ROLE)):
            raise AccessError("unexpected_effective_table_privilege")
    column_rows = _query(conn, """SELECT r.role, c.relname, a.attname, p.priv,
        has_column_privilege(r.role,c.oid,a.attnum,p.priv),
        has_column_privilege(r.role,c.oid,a.attnum,p.priv || ' WITH GRANT OPTION')
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
        CROSS JOIN unnest(ARRAY['erp_runtime','anon','authenticated']::name[]) r(role)
        CROSS JOIN unnest(ARRAY['SELECT','INSERT','UPDATE','REFERENCES']::text[]) p(priv)
        WHERE n.nspname='public' AND c.relkind IN ('r','p')""").all()
    for role, table, column, privilege, actual, grantable in column_rows:
        expected = ((role == policy.ROLE and (privilege == "SELECT" and table in policy.SELECT
                    or privilege == "INSERT" and table in policy.INSERT
                    or privilege == "UPDATE" and column in policy.UPDATE.get(table, ())))
                    or (role == "authenticated" and privilege == "SELECT" and table in prepare.POLICY_TABLES))
        if grantable or actual and not expected or (expected and not actual and (exact or role != policy.ROLE)):
            raise AccessError("unexpected_effective_column_privilege")
    sequence_rows = _query(conn, """SELECT r.role,c.relname,p.priv,
        has_sequence_privilege(r.role,c.oid,p.priv),
        has_sequence_privilege(r.role,c.oid,p.priv || ' WITH GRANT OPTION')
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN unnest(ARRAY['erp_runtime','anon','authenticated']::name[]) r(role)
        CROSS JOIN unnest(ARRAY['USAGE','SELECT','UPDATE']::text[]) p(priv)
        WHERE n.nspname='public' AND c.relkind='S'""").all()
    if {r[1] for r in sequence_rows} != {policy.SEQUENCE}:
        raise AccessError("unexpected_public_sequences")
    for role, sequence, privilege, actual, grantable in sequence_rows:
        expected = role == policy.ROLE and sequence == policy.SEQUENCE and privilege == "USAGE"
        if grantable or actual and not expected or expected and not actual and exact:
            raise AccessError("unexpected_effective_sequence_privilege")
    if exact and not _query(conn, "SELECT has_schema_privilege('erp_runtime','public','USAGE')").scalar_one():
        raise AccessError("runtime_schema_usage_missing")


def _grant(conn):
    _query(conn, "GRANT USAGE ON SCHEMA public TO erp_runtime")
    for privilege, tables in (("SELECT", policy.SELECT), ("INSERT", policy.INSERT)):
        names = ", ".join(f'public."{table}"' for table in sorted(tables))
        _query(conn, f"GRANT {privilege} ON TABLE {names} TO erp_runtime")
    for table, columns in sorted(policy.UPDATE.items()):
        names = ", ".join(f'"{column}"' for column in sorted(columns))
        _query(conn, f'GRANT UPDATE ({names}) ON TABLE public."{table}" TO erp_runtime')
    _query(conn, 'GRANT USAGE ON SEQUENCE public.telemetry_id_seq TO erp_runtime')
    for table, name, operation, using, check in policy.policy_specs():
        parts = [f'CREATE POLICY "{name}" ON public."{table}" FOR {operation} TO erp_runtime']
        if using is not None:
            parts.append(f"USING ({using})")
        if check is not None:
            parts.append(f"WITH CHECK ({check})")
        _query(conn, " ".join(parts))


def _grants(conn, apply):
    state = _runtime_policy_state(conn)
    if state == "installed":
        _privileges(conn, exact=True)
        return {"state": "runtime_ready", "changed": False}
    if state != "absent" or not _empty(conn):
        raise AccessError("runtime_setup_requires_empty_candidate")
    _privileges(conn, exact=False)
    if not apply:
        return {"state": "ready_to_grant", "changed": False}
    _grant(conn)
    if _runtime_policy_state(conn) != "installed":
        raise AccessError("runtime_policy_postcheck_failed")
    _privileges(conn, exact=True)
    return {"state": "runtime_ready", "changed": True}


def _email(value):
    value = value.strip().lower()
    if len(value) > 320 or any(ord(c) < 32 for c in value) or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", value):
        raise AccessError("valid_email_required")
    return value


def _subject(value):
    try:
        return str(UUID(value))
    except (ValueError, TypeError, AttributeError):
        raise AccessError("valid_auth_user_uuid_required") from None


def _auth_request(config, method, path, payload=None):
    # The URL is bound to the candidate ref and only these two internal paths are used.
    with httpx.Client(timeout=15, trust_env=False, follow_redirects=False) as client:
        with client.stream(method, config.url+path, headers={"apikey": config.secret},
                           **({"json": payload} if payload is not None else {})) as response:
            if response.status_code not in (200, 201):
                raise AccessError("auth_request_rejected_check_dashboard")
            body = bytearray()
            for chunk in response.iter_bytes():
                body.extend(chunk)
                if len(body) > 256*1024:
                    raise AccessError("auth_response_too_large")
            data = json.loads(body)
            if not isinstance(data, dict):
                raise AccessError("unexpected_auth_response")
            return data


def _confirmed_user(config, subject, email):
    data = _auth_request(config, "GET", f"/auth/v1/admin/users/{subject}")
    if (_subject(data.get("id")) != subject or _email(data.get("email") or "") != email
            or not data.get("email_confirmed_at") or data.get("deleted_at")
            or data.get("is_anonymous") is True or data.get("role") != "authenticated"):
        raise AccessError("auth_user_not_confirmed_or_mismatched")
    if data.get("banned_until"):
        try:
            banned = datetime.fromisoformat(data["banned_until"].replace("Z", "+00:00"))
            if banned > datetime.now(timezone.utc):
                raise AccessError("auth_user_banned")
        except (TypeError, ValueError) as exc:
            if isinstance(exc, AccessError):
                raise
            raise AccessError("unexpected_auth_ban_timestamp") from None
    return subject


def _bootstrap_values(values):
    result = {k: str(values.get(k, "")).strip() for k in ("subject","email","name","tenant","slug","factory")}
    result["subject"] = _subject(result["subject"])
    result["email"] = _email(result["email"])
    if (not 1 <= len(result["name"]) <= 200 or not 2 <= len(result["tenant"]) <= 200
            or not 2 <= len(result["factory"]) <= 200
            or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", result["slug"])
            or not 2 <= len(result["slug"]) <= 80
            or any(ord(c) < 32 for k in ("name","tenant","factory") for c in result[k])):
        raise AccessError("invalid_bootstrap_names_or_slug")
    return result


def _bootstrap(conn, values):
    # This is not an authorization escalation/update utility. Only create the first
    # platform administrator and customer registry in a blank, prepared project.
    if not _empty(conn):
        raise AccessError("first_admin_requires_empty_candidate")
    subject, email = values["subject"], values["email"]
    tenant_id, factory_id, audit_id = map(str, (uuid4(), uuid4(), uuid4()))
    _query(conn, """INSERT INTO public.profiles(id,email,display_name,is_active,is_platform_admin,created_at)
        VALUES (:id,:email,:name,true,true,now())""", id=subject,email=email,name=values["name"])
    _query(conn, """INSERT INTO public.tenants(id,name,slug,is_active,created_at)
        VALUES (:id,:name,:slug,true,now())""", id=tenant_id,name=values["tenant"],slug=values["slug"])
    _query(conn, """INSERT INTO public.factories(id,tenant_id,name,timezone,is_active,created_at)
        VALUES (:id,:tenant,:name,'Europe/Istanbul',true,now())""",id=factory_id,tenant=tenant_id,name=values["factory"])
    for code, title in ROLES.items():
        _query(conn, """INSERT INTO public.roles(id,tenant_id,code,name,is_system)
            VALUES (:id,:tenant,:code,:name,true)""",id=str(uuid4()),tenant=tenant_id,code=code,name=title)
    _query(conn, """INSERT INTO public.audit_logs(id,tenant_id,user_id,action,resource_type,resource_id,occurred_at,details_json)
        VALUES (:id,:tenant,:user,'candidate.first_admin_created','profile',:user,now(),'{}'::jsonb)""",
        id=audit_id,tenant=tenant_id,user=subject)
    return {"state": "first_admin_and_customer_created", "changed": True,
            "tenant_id":tenant_id, "factory_id":factory_id, "role_count":len(ROLES)}


def setup(raw, admin_dsn, confirmation, *, operation="grants", apply=False, values=None):
    """Isolated operator action; plan by default. Never activates a deployment."""
    report = {"ok":False,"active_configuration_changed":False,"activation_performed":False,
              "credentials_saved":False,"commit_status":"not_attempted","invite_status":"not_attempted"}
    stage, engine = "configuration", None
    try:
        if operation not in OPERATIONS:
            raise AccessError("invalid_access_operation")
        config = candidate.validate(raw)
        values = dict(values or {})
        if operation == "invite":
            values = {"email": _email(values.get("email",""))}
        elif operation == "bootstrap":
            values = _bootstrap_values(values)
        expected = f"{operation.upper() if apply else 'PLAN '+operation.upper()} {config.project_ref}"
        if operation in ("invite","bootstrap"):
            expected += " " + values["email"]
        if confirmation != expected:
            raise AccessError("explicit_operation_and_project_confirmation_required")
        # Reuse same protected-ref, TLS and DSN binding checks as Phase 5.3.
        url = prepare.verify_target(config, admin_dsn,
                                   f"{'PREPARE' if apply else 'PLAN'} {config.project_ref}", apply)
        stage = "candidate_preflight"
        candidate.probe_api(config)
        candidate.probe_database(config)
        stage = "admin_database"
        def connect():
            return psycopg.connect(host=config.db_host,port=5432,dbname="postgres",
                user=url.username,password=url.password,sslmode="verify-full",sslrootcert=config.ca,
                connect_timeout=8,application_name="erp-candidate-access",
                options=("-c search_path=public -c statement_timeout=60000 -c lock_timeout=3000"
                    + (" -c default_transaction_read_only=on" if not apply else "")))
        engine = create_engine("postgresql+psycopg://",creator=connect,poolclass=NullPool,hide_parameters=True,echo=False)
        with engine.connect() as conn:
            with conn.begin() as tx:
                stage = "access_preparation"
                _role_and_schema(conn,"postgres",apply)
                if operation == "grants":
                    result = _grants(conn,apply)
                else:
                    if _runtime_policy_state(conn) != "installed":
                        raise AccessError("runtime_grants_required_first")
                    _privileges(conn,exact=True)
                    if not _empty(conn):
                        raise AccessError("first_admin_requires_empty_candidate")
                    stage = "auth_identity"
                    if operation == "invite":
                        if apply:
                            # Auth is outside the PostgreSQL transaction. Never retry an
                            # ambiguous invite automatically or delete a remote user on failure.
                            report["invite_status"] = "unknown"
                            user = _auth_request(config,"POST","/auth/v1/invite",{"email":values["email"]})
                            subject = _subject(user.get("id"))
                            if _email(user.get("email") or "") != values["email"]:
                                raise AccessError("invite_identity_mismatch")
                            report["invite_status"] = "sent"
                            result = {"state":"invitation_sent","changed":False,"auth_user_id":subject}
                        else:
                            result = {"state":"ready_to_invite","changed":False}
                    else:
                        _confirmed_user(config,values["subject"],values["email"])
                        result = _bootstrap(conn,values) if apply else {"state":"ready_to_bootstrap","changed":False}
                if result["changed"]:
                    report["commit_status"] = "unknown"
                    tx.commit()
                    report["commit_status"] = "committed"
                else:
                    tx.rollback()
                    report["commit_status"] = "no_changes"
        report.update(result,ok=True,stage="complete")
    except (AccessError,prepare.PreparationError,candidate.InvalidCandidate) as exc:
        report.update(stage=stage,error=str(exc))
    except Exception:
        report.update(stage=stage,error="access_setup_failed_check_target_before_retry")
    finally:
        if engine is not None:
            engine.dispose()
    return report


def main():
    parser = argparse.ArgumentParser(description="Prepare candidate runtime access and first customer admin")
    parser.add_argument("profile")
    parser.add_argument("operation",choices=OPERATIONS)
    parser.add_argument("--apply",action="store_true")
    args = parser.parse_args()
    try:
        if not sys.stdin.isatty() or not sys.stderr.isatty():
            raise AccessError("interactive_terminal_required")
        vault = Vault()
        payload = vault.load(args.profile,getpass("Profile passphrase: "))
        with vault.materialize(payload) as raw:
            values = {}
            ref = raw["project_ref"]
            if args.operation in ("invite","bootstrap"):
                values["email"] = _email(input("First administrator email: "))
            if args.operation == "bootstrap":
                for key, prompt in (("subject","Confirmed Auth user UUID"),("name","Administrator name"),
                        ("tenant","Customer name"),("slug","Customer slug"),("factory","First factory name")):
                    values[key] = input(prompt+": ")
            phrase = f"{args.operation.upper() if args.apply else 'PLAN '+args.operation.upper()} {ref}"
            if args.operation in ("invite","bootstrap"):
                phrase += " " + values["email"]
            confirmation = input(f"Type {phrase}: ")
            admin_dsn = getpass("Temporary postgres connection URL (not saved): ")
            result = setup(raw,admin_dsn,confirmation,operation=args.operation,apply=args.apply,values=values)
    except (Exception,KeyboardInterrupt):
        result = {"ok":False,"error":"profile_or_input_failed"}
    print(json.dumps(result,sort_keys=True))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
