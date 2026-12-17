"""Isolated production-profile launcher; never rewrites active .env or starts demo."""
from __future__ import annotations

import argparse
from getpass import getpass
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

import psycopg
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from backend.scripts import supabase_access as access
from backend.scripts import supabase_candidate as candidate
from backend.scripts import supabase_prepare as prepare
from backend.scripts.supabase_vault import Vault

ROOT = Path(__file__).resolve().parents[2]
POOL_SIZE = 3
RESERVE = 1
SYSTEM_ENV = frozenset("PATH PATHEXT SYSTEMROOT WINDIR HOME USERPROFILE APPDATA LOCALAPPDATA TEMP TMP TMPDIR LANG LC_ALL COMSPEC".split())
FRONTEND_FILES = ("package.json", "package-lock.json", "index.html", "vite.config.ts", "tsconfig.json", "tsconfig.node.json")


class ActivationError(ValueError):
    """Fixed sanitized diagnostic codes."""


def validate_origin(value):
    try:
        url = urlsplit(value)
        host = url.hostname or ""
        if (url.scheme != "https" or url.username or url.password or url.port not in (None,443)
                or url.path not in ("","/") or url.query or url.fragment
                or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)+",host)
                or host.endswith((".local",".localhost")) or host.endswith(".supabase.co")
                or re.fullmatch(r"[0-9.]+",host)):
            raise ValueError
    except (TypeError,ValueError,AttributeError):
        raise ActivationError("public_https_dns_origin_required") from None
    return f"https://{host}"


def validate_port(value):
    if type(value) is not int or not 1024 <= value <= 65535:
        raise ActivationError("loopback_port_1024_to_65535_required")
    return value


def guard(config, *, parent=True):
    ref = config.project_ref
    if ref == prepare.PROTECTED_REF:
        raise ActivationError("original_test_project_protected")
    if parent and any(ref in os.getenv(k,"") for k in (
            "SUPABASE_URL","SUPABASE_PROJECT_REF","VITE_SUPABASE_URL","DATABASE_URL",
            "ERPSON_SUPABASE_PROJECT_REF","SUPABASE_DB_URL","ERPSON_ACTIVE_SUPABASE_REF")):
        raise ActivationError("active_project_protected")
    if any(os.getenv(k) for k in ("PGHOSTADDR","PGSERVICE","PGSERVICEFILE")):
        raise ActivationError("libpq_routing_overrides_not_allowed")


def _query(conn, sql):
    return conn.execute(text(sql))


def verify_runtime(conn, expected_database="postgres"):
    """Read-only checks, using the actual restricted runtime connection."""
    if conn.dialect.name != "postgresql" or not conn.in_transaction():
        raise ActivationError("explicit_postgresql_transaction_required")
    _query(conn,"SET TRANSACTION READ ONLY")
    if tuple(_query(conn,"SELECT current_database(),current_user,session_user").one()) != (
            expected_database,"erp_runtime","erp_runtime"):
        raise ActivationError("unexpected_runtime_identity")
    _query(conn,"SET LOCAL search_path TO public")
    _query(conn,"SET LOCAL statement_timeout TO '15s'")
    _query(conn,"SET LOCAL lock_timeout TO '3s'")
    role = _query(conn, """SELECT rolcanlogin,rolsuper,rolbypassrls,rolcreatedb,rolcreaterole,rolreplication,
        EXISTS (SELECT 1 FROM pg_auth_members WHERE member=r.oid),
        has_schema_privilege(r.oid,'public','CREATE'),
        has_database_privilege(r.oid,current_database(),'CREATE'),rolconnlimit,
        EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='public' AND c.relowner=r.oid)
        FROM pg_roles r WHERE rolname=current_user""").one_or_none()
    if role is None or not role[0] or any(role[1:9]) or role[10]:
        raise ActivationError("unsafe_runtime_role_or_membership")
    if _query(conn, """SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN ('anon','authenticated')
        AND (has_schema_privilege(oid,'public','CREATE') OR has_database_privilege(oid,current_database(),'CREATE')
        OR pg_has_role(oid,'erp_runtime'::name,'MEMBER')))""").scalar_one():
        raise ActivationError("unsafe_data_api_role")
    if prepare._inspect(conn) != "prepared" or access._runtime_policy_state(conn) != "installed":
        raise ActivationError("candidate_schema_and_runtime_grants_required")
    access._privileges(conn,exact=True)
    limit = int(role[9])
    other = int(_query(conn,"SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND pid<>pg_backend_pid()").scalar_one())
    if limit < POOL_SIZE + RESERVE or other + POOL_SIZE + RESERVE > limit:
        raise ActivationError("runtime_role_connection_budget_insufficient")
    # Bootstrap never fabricates user credentials. Exactly one active platform
    # administrator is expected at first deployment, plus real company/factory.
    admins = _query(conn,"SELECT id,email FROM public.profiles WHERE is_active AND is_platform_admin LIMIT 2").all()
    if len(admins)!=1 or not admins[0][1]:
        raise ActivationError("first_admin_required_or_ambiguous")
    if not _query(conn,"""SELECT EXISTS(SELECT 1 FROM public.factories f JOIN public.tenants t
                        ON t.id=f.tenant_id WHERE f.is_active AND t.is_active)""").scalar_one():
        raise ActivationError("active_customer_factory_required")
    return (str(admins[0][0]),str(admins[0][1])),{
        "runtime_connection_limit":limit,"observed_other_sessions":other,
        "pool_size":POOL_SIZE,"reserved_connections":RESERVE,
        "runtime_policies_verified":True,"first_admin_profile_present":True}


def runtime_preflight(config):
    candidate.probe_api(config)
    db = candidate.probe_database(config)
    if not db.get("schema_checks_passed"):
        raise ActivationError("candidate_schema_checks_failed")
    url = make_url(config.database_url)
    def connect():
        return psycopg.connect(host=config.db_host,port=5432,dbname="postgres",user=url.username,
            password=url.password,sslmode="verify-full",sslrootcert=config.ca,connect_timeout=8,
            options="-c default_transaction_read_only=on -c search_path=public -c statement_timeout=15000 -c lock_timeout=3000",
            application_name="erp-candidate-activation-preflight")
    engine = create_engine("postgresql+psycopg://",creator=connect,poolclass=NullPool,hide_parameters=True)
    try:
        with engine.connect() as conn, conn.begin() as transaction:
            (subject,email),report = verify_runtime(conn)
            transaction.rollback()
        access._confirmed_user(config,access._subject(subject),access._email(email))
    finally:
        engine.dispose()
    return {**report,"auth_admin_confirmed":True,"schema_checks_passed":True}


def system_env(source=None):
    source = os.environ if source is None else source
    return {key:value for key,value in source.items() if key.upper() in SYSTEM_ENV}


def frontend_env(config, source=None):
    return {**system_env(source),"VITE_APP_ENV":"cloud","VITE_SIM_CONTROL_ENABLED":"false",
            "VITE_SUPABASE_URL":config.url,"VITE_SUPABASE_PUBLISHABLE_KEY":config.publishable}


def backend_env(config, *, origin,port,dist,ready_file,source=None):
    url = make_url(config.database_url).set(drivername="postgresql+psycopg").update_query_dict({
        "sslmode":"verify-full","sslrootcert":config.ca})
    return {**system_env(source),"APP_ENV":"production","DATABASE_URL":url.render_as_string(hide_password=False),
        "SUPABASE_URL":config.url,"SUPABASE_JWT_ISSUER":config.url+"/auth/v1","SUPABASE_JWT_AUDIENCE":"authenticated",
        "SUPABASE_SECRET_KEY":config.secret,"SUPABASE_AUTH_INVITE_REDIRECT_URL":origin,
        "ERPSON_CANDIDATE_REF":config.project_ref,"ERPSON_CANDIDATE_DB_HOST":config.db_host,
        "ERPSON_CANDIDATE_CA":config.ca,"ERPSON_CANDIDATE_PUBLISHABLE_KEY":config.publishable,
        "ERPSON_CANDIDATE_ORIGIN":origin,"ERPSON_CANDIDATE_PORT":str(port),
        "ERPSON_CANDIDATE_DIST":str(dist),"ERPSON_CANDIDATE_READY_FILE":str(ready_file),
        "ERPSON_DB_POOL_SIZE":str(POOL_SIZE),"ERPSON_DB_MAX_OVERFLOW":"0",
        "ERPSON_DB_CONNECT_TIMEOUT_SECONDS":"8","ERPSON_DB_POOL_TIMEOUT_SECONDS":"15",
        "SIM_CONTROL_ENABLED":"false","MQTT_INGESTION_ENABLED":"false",
        "PYTHONUNBUFFERED":"1","PYTHONNOUSERSITE":"1"}


def stage_frontend(source,dest):
    """Copy only trusted tracked frontend sources, never root/frontend .env files."""
    source,dest=Path(source),Path(dest)
    dest.mkdir()
    for name in FRONTEND_FILES:
        path=source/name
        if path.is_symlink() or not path.is_file():
            raise ActivationError("frontend_source_missing_or_redirected")
        shutil.copy2(path,dest/name)
    for name in ("src","public"):
        root=source/name
        if not root.exists() and not root.is_symlink() and name=="public":
            continue
        if root.is_symlink() or not root.is_dir():
            raise ActivationError("frontend_source_missing_or_redirected")
        for path in root.rglob("*"):
            if path.is_symlink() or path.name.lower().startswith(".env"):
                raise ActivationError("unsafe_frontend_source")
        shutil.copytree(root,dest/name)


def verify_frontend(config,dist):
    dist=Path(dist)
    if not dist.is_dir() or dist.is_symlink() or not (dist/"index.html").is_file():
        raise ActivationError("frontend_build_missing")
    url_found = public_found = False
    for path in dist.rglob("*"):
        if path.is_symlink() or path.name.lower().startswith(".env"):
            raise ActivationError("unsafe_frontend_output")
        if not path.is_file():
            continue
        body=path.read_bytes()
        if config.secret.encode() in body or config.database_url.encode() in body:
            raise ActivationError("server_credential_in_frontend_output")
        url_found |= config.url.encode() in body
        public_found |= config.publishable.encode() in body
    if not url_found or not public_found:
        raise ActivationError("frontend_candidate_binding_missing")


def build_frontend(config,work):
    stage=Path(work)/"frontend"
    stage_frontend(ROOT/"frontend",stage)
    npm=shutil.which("npm")
    if not npm:
        raise ActivationError("npm_not_installed")
    env=frontend_env(config)
    for command,timeout in (([npm,"ci","--no-audit","--no-fund"],300),([npm,"run","build"],180)):
        try:
            subprocess.run(command,cwd=stage,env=env,check=True,timeout=timeout,
                           stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        except (OSError,subprocess.SubprocessError):
            raise ActivationError("isolated_frontend_build_failed") from None
    dist=stage/"dist"
    verify_frontend(config,dist)
    return dist


def _stop(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def serve(config,origin,port):
    """Foreground: stop only the spawned process, clean temporary public build/CA."""
    with tempfile.TemporaryDirectory(prefix="forgeos-deployment-") as work:
        dist=build_frontend(config,work)
        ready_file=Path(work)/"started"
        env=backend_env(config,origin=origin,port=port,dist=dist,ready_file=ready_file)
        process=subprocess.Popen([sys.executable,"-m","backend.scripts.candidate_server"],
            cwd=ROOT,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        try:
            deadline=time.monotonic()+120
            while not ready_file.is_file():
                if process.poll() is not None or time.monotonic()>=deadline:
                    raise ActivationError("candidate_server_startup_failed")
                time.sleep(.2)
            if process.poll() is not None:
                raise ActivationError("candidate_server_startup_failed")
            print(json.dumps({"state":"candidate_running","loopback_port":port,
                "public_origin":origin,"profile_ref":config.project_ref,"active_configuration_changed":False,
                "https_reverse_proxy_required":True}),flush=True)
            return process.wait(), True
        except KeyboardInterrupt:
            return 0, ready_file.is_file()
        finally:
            _stop(process)


def activate(raw,origin,port,confirmation,*,run=False):
    report={"ok":False,"active_configuration_changed":False,"credentials_saved":False,
            "writes_performed_by_preflight":False,"migrations_run":False,"server_reached_readiness":False}
    stage="configuration"
    try:
        config=candidate.validate(raw)
        guard(config)
        origin=validate_origin(origin)
        port=validate_port(port)
        expected=f"{'ACTIVATE' if run else 'PLAN'} {config.project_ref} {origin} {port}"
        if confirmation!=expected:
            raise ActivationError("explicit_candidate_origin_port_confirmation_required")
        stage="runtime_preflight"
        report.update(runtime_preflight(config))
        if not run:
            report.update(ok=True,stage="complete",state="ready_for_isolated_launch")
            return report
        stage="launch"
        # serve() prints a separate readiness record only after child startup.
        status,started=serve(config,origin,port)
        report.update(ok=status==0 and started,stage="complete",state="candidate_stopped",
                      process_exit_code=status,server_reached_readiness=started)
    except (ActivationError,candidate.InvalidCandidate,prepare.PreparationError,access.AccessError) as exc:
        report.update(stage=stage,error=str(exc))
    except Exception:
        report.update(stage=stage,error="candidate_activation_failed")
    return report


def main():
    parser=argparse.ArgumentParser(description="Plan or launch a separate candidate deployment")
    parser.add_argument("profile")
    parser.add_argument("--origin",required=True,help="public HTTPS reverse proxy origin")
    parser.add_argument("--port",type=int,default=8100,help="local loopback port")
    parser.add_argument("--run",action="store_true")
    args=parser.parse_args()
    try:
        if not sys.stdin.isatty() or not sys.stderr.isatty():
            raise ActivationError("interactive_terminal_required")
        vault=Vault()
        payload=vault.load(args.profile,getpass("Profile passphrase: "))
        with vault.materialize(payload) as raw:
            origin=validate_origin(args.origin)
            ref=raw["project_ref"]
            phrase=f"{'ACTIVATE' if args.run else 'PLAN'} {ref} {origin} {args.port}"
            confirmation=input(f"Type {phrase}: ")
            result=activate(raw,origin,args.port,confirmation,run=args.run)
    except (Exception,KeyboardInterrupt):
        result={"ok":False,"error":"profile_or_input_failed"}
    print(json.dumps(result,sort_keys=True))
    return 0 if result["ok"] else 1


if __name__=="__main__":
    raise SystemExit(main())
