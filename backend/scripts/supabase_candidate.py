"""Isolated, read-only candidate Supabase preflight. Never imports the active ERP engine."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import re

import httpx
import psycopg
from sqlalchemy.engine import make_url

EXPECTED_REVISION = "bc419ad67e21"
TABLES = frozenset("""tenants profiles permissions roles role_permissions tenant_memberships
factories factory_access production_lines gateways plc_devices machines tags tag_mappings
telemetry telemetry_ingestion_receipts machine_latest_values machine_status_history alarm_rules
alarm_events alarm_acknowledgements production_orders production_batches energy_readings
maintenance_orders maintenance_records notifications audit_logs gateway_health""".split())


class InvalidCandidate(ValueError):
    """Only fixed messages; no user input or driver errors in diagnostics."""


@dataclass(frozen=True)
class Candidate:
    project_ref: str
    url: str
    db_host: str
    publishable: str = field(repr=False)
    secret: str = field(repr=False)
    database_url: str = field(repr=False)
    ca: str = field(repr=False)


def validate(raw):
    ref=raw.get("project_ref","").strip()
    if not re.fullmatch(r"[a-z0-9]{20}",ref):
        raise InvalidCandidate("project_ref_invalid")
    url=raw.get("url","").strip().rstrip("/")
    if url!=f"https://{ref}.supabase.co":
        raise InvalidCandidate("project_url_mismatch")
    public=raw.get("publishable","").strip()
    secret=raw.get("secret","").strip()
    if not re.fullmatch(r"sb_publishable_[A-Za-z0-9_-]{12,512}",public):
        raise InvalidCandidate("publishable_key_required")
    if not re.fullmatch(r"sb_secret_[A-Za-z0-9_-]{12,512}",secret):
        raise InvalidCandidate("server_secret_key_required")
    raw_dsn=raw.get("database_url","").strip()
    try:
        dsn=make_url(raw_dsn)
    except Exception:
        raise InvalidCandidate("invalid_database_url") from None
    host=raw.get("db_host","").strip()
    if dsn.drivername not in ("postgresql","postgresql+psycopg","postgres") or dsn.host!=host:
        raise InvalidCandidate("database_host_mismatch")
    direct=host==f"db.{ref}.supabase.co"
    pooler=bool(re.fullmatch(r"(?:aws|gcp|azure)-\d+-[a-z0-9-]+\.pooler\.supabase\.com",host))
    if not (direct or pooler):
        raise InvalidCandidate("unsupported_database_host")
    if dsn.port!=5432 or dsn.database!="postgres":
        raise InvalidCandidate("session_port_and_database_required")
    if dsn.username!=("erp_runtime" if direct else f"erp_runtime.{ref}") or not dsn.password:
        raise InvalidCandidate("dedicated_project_runtime_role_required")
    if set(dsn.query)-{"sslmode","sslrootcert"} or dsn.query.get("sslmode","verify-full")!="verify-full":
        raise InvalidCandidate("unsafe_database_parameters")
    ca=raw.get("ca","").strip()
    if not Path(ca).is_absolute() or not Path(ca).is_file():
        raise InvalidCandidate("ca_file_required")
    if "sslrootcert" in dsn.query and dsn.query["sslrootcert"]!=ca:
        raise InvalidCandidate("ca_mismatch")
    return Candidate(ref,url,host,public,secret,raw_dsn,ca)


def probe_api(candidate):
    # Never send secrets to arbitrary URLs, redirects, proxies, or logs.
    # The admin read returns at most one user; no user content is retained/reported.
    with httpx.Client(timeout=8,trust_env=False,follow_redirects=False) as client:
        def get(path,key=None):
            headers={"apikey":key} if key else {}
            with client.stream("GET",candidate.url+path,headers=headers) as response:
                if response.status_code!=200:
                    raise InvalidCandidate("api_key_or_project_rejected")
                raw=bytearray()
                for chunk in response.iter_bytes():
                    raw.extend(chunk)
                    if len(raw)>256*1024:
                        raise InvalidCandidate("api_response_too_large")
                import json
                return json.loads(raw)
        settings=get("/auth/v1/settings",candidate.publishable)
        if not isinstance(settings,dict) or "external" not in settings:
            raise InvalidCandidate("unexpected_auth_settings")
        keys=get("/auth/v1/.well-known/jwks.json")
        if not isinstance(keys,dict) or not isinstance(keys.get("keys"),list):
            raise InvalidCandidate("unexpected_jwks")
        if not any(isinstance(k,dict) and k.get("kid") and (
                (k.get("kty")=="EC" and k.get("crv")=="P-256" and k.get("x") and k.get("y"))
                or (k.get("kty")=="RSA" and k.get("n") and k.get("e"))) for k in keys["keys"]):
            raise InvalidCandidate("asymmetric_signing_key_required")
        admin=get("/auth/v1/admin/users?page=1&per_page=1",candidate.secret)
        if not isinstance(admin,dict) or not isinstance(admin.get("users"),list):
            raise InvalidCandidate("unexpected_admin_response")
    return {"auth_settings_read":True,"asymmetric_jwks_present":True,"admin_read_authorized":True}


def probe_database(candidate):
    dsn=make_url(candidate.database_url)
    # Construct explicit libpq parameters instead of forwarding arbitrary DSN options.
    # Explicit read-only transaction and short statement/connection deadlines.
    with psycopg.connect(host=candidate.db_host,port=5432,dbname="postgres",
            user=dsn.username,password=dsn.password,sslmode="verify-full",sslrootcert=candidate.ca,
            connect_timeout=8,options="-c default_transaction_read_only=on -c statement_timeout=8000 -c lock_timeout=3000",
            application_name="erp-candidate-preflight") as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute("""SELECT current_user,rolsuper,rolbypassrls,rolcreatedb,rolcreaterole,rolreplication,
                has_schema_privilege(current_user,'public','CREATE'),
                has_database_privilege(current_user,current_database(),'CREATE')
                FROM pg_roles WHERE rolname=current_user""")
            role=cur.fetchone()
            if role is None or role[0]!="erp_runtime" or any(role[1:]):
                raise InvalidCandidate("unsafe_runtime_role")
            cur.execute("""SELECT c.relname,c.relrowsecurity,c.relowner=(SELECT oid FROM pg_roles WHERE rolname=current_user),
                has_table_privilege(current_user,c.oid,'SELECT')
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='public' AND c.relkind IN ('r','p')""")
            rows={row[0]:row[1:] for row in cur.fetchall()}
            missing=TABLES-set(rows)
            revision=None
            if "alembic_version" in rows and rows["alembic_version"][2]:
                cur.execute("SELECT version_num FROM public.alembic_version")
                revisions=cur.fetchall()
                if revisions==[(EXPECTED_REVISION,)]:
                    revision=EXPECTED_REVISION
            rls_ok=not missing and all(rows[t][0] and not rows[t][1] for t in TABLES)
            select_ok=not missing and all(rows[t][2] for t in TABLES)
            cur.execute("SELECT to_regclass('public.telemetry_id_seq')")
            seq=cur.fetchone()[0]
            seq_ok=False
            if seq:
                cur.execute("SELECT has_sequence_privilege(current_user,'public.telemetry_id_seq','USAGE')")
                seq_ok=bool(cur.fetchone()[0])
            conn.rollback()
    return {"tls_verify_full":True,"restricted_runtime_role":True,
            "application_tables_present":len(TABLES&set(rows)),"application_tables_expected":len(TABLES),
            "expected_revision_present":revision==EXPECTED_REVISION,
            "rls_enabled_and_runtime_not_owner":rls_ok,"runtime_select":select_ok,
            "runtime_sequence_usage":seq_ok,
            "schema_checks_passed":bool(revision and rls_ok and select_ok and seq_ok)}


def check(raw):
    report={"ok":False,"active_configuration_changed":False,"writes_performed":False,
            "migrations_run":False,"credentials_saved":False}
    stage="configuration"
    try:
        candidate=validate(raw)
        stage="supabase_api"
        report.update(probe_api(candidate))
        stage="database"
        report.update(probe_database(candidate))
        report["ok"]=report["schema_checks_passed"]
        report["stage"]="complete" if report["ok"] else "schema_preparation_required"
    except InvalidCandidate as exc:
        report.update(stage=stage,error=str(exc))
    except Exception:
        # No exception strings, response bodies, DSNs, keys, usernames or user rows.
        report.update(stage=stage,error="connection_or_validation_failed")
    return report
