#!/usr/bin/env python3
"""One-command, bounded Supabase benchmark scoped to existing Phase 2.2 synthetic fixtures.

It never opens the Gateway SQLite queue. It sends only generated telemetry for the isolated
phase22-int-tenant-a fixture, then removes exactly the generated message IDs and restores
snapshots only when they still point at this run's own records. Use the shell wrapper locally.
"""
from __future__ import annotations
import argparse, concurrent.futures, hashlib, json, os, subprocess, sys, time, uuid
from concurrent.futures import as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit
import importlib.util
import httpx
from sqlalchemy import create_engine, delete, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

ROOT=Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
_runner_spec=importlib.util.spec_from_file_location("phase231_benchmark_runner",ROOT/"scripts"/"phase231_benchmark_runner.py")
if _runner_spec is None or _runner_spec.loader is None:raise RuntimeError("Benchmark runner module is unavailable")
_runner=importlib.util.module_from_spec(_runner_spec);_runner_spec.loader.exec_module(_runner)
aggregate_batch_results=_runner.aggregate_batch_results
metric_summary=_runner.metric_summary
performance_summaries=_runner.performance_summaries
reconcile_generated_ids=_runner.reconcile_generated_ids
run_concurrent_batches=_runner.run_concurrent_batches
run_bounded_normal_producer=_runner.run_bounded_normal_producer
send_batch_with_retry=_runner.send_batch_with_retry
EXPECTED_REF="dycumykhciwzplyiqftz"
HTTP_BURST_DIAGNOSTIC_MESSAGES=600
HTTP_BURST_DIAGNOSTIC_BATCH_SIZE=50
HTTP_BURST_DIAGNOSTIC_WORKERS=6
SAFE_TENANT="phase22-int-tenant-a"
SAFE_FACTORY="phase22-int-factory-a"
SAFE_GATEWAY="phase22-sim-gateway-a"
SAFE_MACHINES={"furnace-melt-01","furnace-hold-01","furnace-homo-01"}
FIXTURE_PROFILES={
    "phase22": {"tenant_id":SAFE_TENANT,"factory_id":SAFE_FACTORY,"gateway_id":SAFE_GATEWAY,"machines":SAFE_MACHINES},
    "phase231_ci": {"tenant_id":"phase22-int-tenant-a","factory_id":"phase231-ci-factory-a",
        "gateway_id":"phase231-ci-gateway-a","machines":{"phase231-ci-furnace-melt-01",
        "phase231-ci-furnace-hold-01","phase231-ci-furnace-homo-01"}},
}
SNAPSHOT_FIELDS=("factory_id","gateway_id","timestamp","message_id","quality","source","values_json")


def wait_for_server_settlement(client, target, headers, config, run_id, expected_requests,
                               timeout_seconds=60.0, poll_interval_seconds=0.25):
    """Wait for API-side requests, including work surviving a client-side timeout."""
    endpoint=target.rstrip("/")+"/api/telemetry/ingest/benchmark-settlement"
    settlement_headers={**headers,"Tenant-Id":str(config["tenant_id"]),
        "Factory-Id":str(config["factory_id"]),"Gateway-Id":str(config["gateway_id"])}
    deadline=time.monotonic()+timeout_seconds
    started_at=time.monotonic()
    latest={"started":0,"completed":0,"active":0}
    while True:
        try:
            response=client.get(endpoint,params={"run_id":run_id,"expected_requests":expected_requests},
                                headers=settlement_headers)
        except httpx.RequestError as exc:
            return {"available":False,"settled":False,"error_category":type(exc).__name__,
                "waited_ms":round((time.monotonic()-started_at)*1000,2),**latest}
        if response.status_code == 404:
            return {"available":False,"settled":False,"error_category":"settlement_endpoint_unavailable",
                "waited_ms":round((time.monotonic()-started_at)*1000,2),**latest}
        if response.status_code != 200:
            return {"available":True,"settled":False,"error_category":f"settlement_http_{response.status_code}",
                "waited_ms":round((time.monotonic()-started_at)*1000,2),**latest}
        try: body=response.json()
        except ValueError: body={}
        for key in ("started","completed","active"):
            value=body.get(key)
            if isinstance(value,int) and not isinstance(value,bool):latest[key]=value
        if body.get("settled") is True:
            return {"available":True,"settled":True,"error_category":None,
                "waited_ms":round((time.monotonic()-started_at)*1000,2),**latest}
        if time.monotonic() >= deadline:
            return {"available":True,"settled":False,"error_category":"server_settlement_timeout",
                "waited_ms":round((time.monotonic()-started_at)*1000,2),**latest}
        time.sleep(poll_interval_seconds)


def percentile(values:list[float],p:float)->float:
    if not values:return 0.0
    ordered=sorted(values)
    return round(ordered[min(len(ordered)-1,int((len(ordered)-1)*p))],2)


def generated_row(config,machine_id,run_id,stamp,sequence):
    return {"schema_version":1,"message_id":str(uuid.uuid4()),"tenant_id":config["tenant_id"],
        "factory_id":config["factory_id"],"gateway_id":config["gateway_id"],"machine_id":machine_id,
        "timestamp":stamp.isoformat(),"gateway_received_at":datetime.now(timezone.utc).isoformat(),
        "source":"simulation","quality":"GOOD","values":{"temperature_actual":700+sequence%40,
        "temperature_target":750,"phase231_run_id":run_id}}


def generate_profile_rows(config,machine_ids,run_id,stamp,start_sequence,count=None,interval_ms=0):
    """Generate only for the already-validated fixture's machines (normal or burst)."""
    machine_ids=tuple(machine_ids)
    if not machine_ids:
        raise ValueError("validated fixture has no machine IDs")
    count=len(machine_ids) if count is None else count
    return [generated_row(config,machine_ids[index % len(machine_ids)],run_id,
                          stamp+timedelta(milliseconds=index*interval_ms),start_sequence+index)
            for index in range(count)]


class FixtureCleanup:
    """Validates one synthetic fixture and compensates only rows this run inserted."""
    def __init__(self,config,token,profile,preflight_only=False):
        from backend.app.models import (AlarmEvent,Factory,Gateway,GatewayHealth,Machine,MachineLatestValue,
            Telemetry,TelemetryIngestionReceipt,Tenant)
        self.models=(AlarmEvent,Factory,Gateway,GatewayHealth,Machine,MachineLatestValue,Telemetry,TelemetryIngestionReceipt,Tenant)
        self.AlarmEvent,self.Factory,self.Gateway,self.Health,self.Machine,self.Snapshot,self.Telemetry,self.Receipt,self.Tenant=self.models
        self.profile=profile
        import importlib.util
        cleanup_path=ROOT/"scripts"/"cloud_cleanup_preflight.py"
        cleanup_spec=importlib.util.spec_from_file_location("phase231_cleanup_preflight",cleanup_path)
        if cleanup_spec is None or cleanup_spec.loader is None:
            raise RuntimeError("Cleanup preflight module is unavailable.")
        cleanup_module=importlib.util.module_from_spec(cleanup_spec)
        cleanup_spec.loader.exec_module(cleanup_module)
        CleanupPreflightError=cleanup_module.CleanupPreflightError
        verify_cleanup_readonly=cleanup_module.verify_cleanup_readonly
        expected=FIXTURE_PROFILES.get(profile)
        if profile!="phase231_ci" or expected is None:
            raise CleanupPreflightError("cleanup_fixture","fixture_missing")
        if (config.get("tenant_id"),config.get("factory_id"),config.get("gateway_id"))!=(expected["tenant_id"],expected["factory_id"],expected["gateway_id"]):
            raise CleanupPreflightError("cleanup_fixture","fixture_missing")
        machine_ids={str(m.get("machine_id")) for m in config.get("machines",[]) if m.get("machine_id")}
        if machine_ids!=expected["machines"]:raise CleanupPreflightError("cleanup_fixture","fixture_missing")
        self.preflight_result=verify_cleanup_readonly(
            config,token,os.getenv("ERPSON_FIXTURE_DATABASE_URL",""),
            os.getenv("ERPSON_EXPECTED_DB_HOST","").strip(),
            os.getenv("ERPSON_FIXTURE_DB_ROLE","").strip())
        if preflight_only:
            self.tenant_id=expected["tenant_id"]
            self.factory_id=expected["factory_id"]
            self.gateway_id=expected["gateway_id"]
            self.machine_ids=sorted(machine_ids)
            self.backup={};self.message_ids=set();self.health_ids=set();self.cleaned=True
            self.engine=None;self.Session=None
            return
        raw=os.getenv("ERPSON_FIXTURE_DATABASE_URL","")
        expected_host=os.getenv("ERPSON_EXPECTED_DB_HOST","").strip()
        expected_role=os.getenv("ERPSON_FIXTURE_DB_ROLE","").strip()
        if not raw or not expected_host or not expected_role:
            raise RuntimeError("Cloud cleanup DSN/expected host/fixture role are not configured; no write was sent.")
        parsed=make_url(raw);query=dict(parsed.query)
        if not parsed.drivername.startswith("postgresql") or parsed.host!=expected_host:
            raise RuntimeError("Cleanup DSN does not match the explicitly expected PostgreSQL host.")
        ca=query.get("sslrootcert")
        tls_verified=query.get("sslmode")=="verify-full" and bool(ca) and Path(str(ca)).is_file()
        from backend.scripts.local_pg_test_security import is_disposable_ci_pg_url
        if not tls_verified and not is_disposable_ci_pg_url(parsed,expected_role):
            raise RuntimeError("Cleanup DSN requires sslmode=verify-full and an existing CA file.")
        # The disposable CI cleanup role has CONNECTION LIMIT 2; retain one safety slot.
        self.engine=create_engine(raw,connect_args={"connect_timeout":10},pool_size=1,max_overflow=0,
            pool_timeout=30,pool_pre_ping=True,pool_recycle=1800,pool_reset_on_return="rollback")
        self.Session=sessionmaker(bind=self.engine,expire_on_commit=False)
        from backend.scripts.cloud_ci_roles import CLEANUP_POLICIES, ROLE_POLICY_NAMES, normalize_policy_expression
        with self.engine.connect() as conn:
            role,is_superuser,bypass_rls,can_create_db,can_create_role,can_replicate,can_inherit,*permissions=conn.execute(text("""
                SELECT current_user, r.rolsuper, r.rolbypassrls, r.rolcreatedb, r.rolcreaterole,
                       r.rolreplication, r.rolinherit,
                    has_table_privilege(current_user,'public.telemetry','SELECT'),
                    has_table_privilege(current_user,'public.tenants','SELECT'),
                    has_table_privilege(current_user,'public.factories','SELECT'),
                    has_table_privilege(current_user,'public.gateways','SELECT'),
                    has_table_privilege(current_user,'public.machines','SELECT'),
                    has_table_privilege(current_user,'public.telemetry','DELETE'),
                    has_table_privilege(current_user,'public.telemetry_ingestion_receipts','SELECT'),
                    has_table_privilege(current_user,'public.telemetry_ingestion_receipts','DELETE'),
                    has_table_privilege(current_user,'public.machine_latest_values','SELECT'),
                    has_table_privilege(current_user,'public.machine_latest_values','INSERT'),
                    has_table_privilege(current_user,'public.machine_latest_values','UPDATE'),
                    has_table_privilege(current_user,'public.machine_latest_values','DELETE'),
                    has_table_privilege(current_user,'public.gateway_health','SELECT'),
                    has_table_privilege(current_user,'public.gateway_health','DELETE')
                FROM pg_roles r WHERE r.rolname=current_user
            """)).one()
            policies=conn.execute(text("""
                SELECT tablename, policyname, cmd, qual, with_check, roles
                FROM pg_policies
                WHERE schemaname='public'
                  AND tablename IN ('tenants','factories','gateways','machines','gateway_health','telemetry','telemetry_ingestion_receipts','machine_latest_values')
                  AND (current_user::name = ANY(roles) OR 'public'::name = ANY(roles))
            """)).all()
            rls=conn.execute(text("""
                SELECT c.relname, c.relrowsecurity,
                       (c.relowner = (SELECT oid FROM pg_roles WHERE rolname=current_user))
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='public' AND c.relname IN
                    ('tenants','factories','gateways','machines','gateway_health','telemetry','telemetry_ingestion_receipts','machine_latest_values')
            """)).all()
            role_dml=conn.execute(text("""
                SELECT c.relname, p.privilege
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                CROSS JOIN (VALUES ('SELECT'),('INSERT'),('UPDATE'),('DELETE')) AS p(privilege)
                WHERE n.nspname='public' AND c.relkind IN ('r','p')
                  AND has_table_privilege(current_user, format('%I.%I',n.nspname,c.relname),p.privilege)
            """)).all()
            inherited=conn.execute(text("""
                SELECT count(*) FROM pg_auth_members m
                JOIN pg_roles r ON r.oid=m.roleid
                JOIN pg_roles u ON u.oid=m.member
                WHERE u.rolname=current_user
            """)).scalar_one()
            can_create_schema=conn.execute(text("""
                SELECT has_database_privilege(current_user,current_database(),'CREATE'),
                       has_schema_privilege(current_user,'public','CREATE')
            """)).one()
        if role!=expected_role or is_superuser or bypass_rls or can_create_db or can_create_role or can_replicate or can_inherit:
            self.engine.dispose();raise RuntimeError("Cleanup DB role must be the configured non-superuser, non-BYPASSRLS, NOINHERIT restricted role without DB/role creation or replication rights.")
        if not all(permissions):
            self.engine.dispose();raise RuntimeError("Cleanup role lacks one or more narrowly required SELECT/DELETE/snapshot compensation grants; no write sent.")
        if inherited:
            self.engine.dispose();raise RuntimeError("Cleanup role inherits other database roles; refusing broad inherited privileges.")
        if any(can_create_schema):
            self.engine.dispose();raise RuntimeError("Cleanup role can create database/schema objects; refusing to use it for bounded cleanup.")
        allowed_privileges={(table,'SELECT') for table in (
            'tenants','factories','gateways','machines','gateway_health','telemetry',
            'telemetry_ingestion_receipts','machine_latest_values')}
        allowed_privileges |= {
            ('telemetry','DELETE'),('telemetry_ingestion_receipts','DELETE'),
            ('machine_latest_values','INSERT'),('machine_latest_values','UPDATE'),('machine_latest_values','DELETE'),
            ('gateway_health','DELETE')}
        if {(table,privilege) for table,privilege in role_dml} != allowed_privileges:
            self.engine.dispose();raise RuntimeError("Cleanup role has unexpected or missing effective table grants; require only fixture reads, telemetry/receipt deletes and snapshot compensation.")
        if len(rls)!=8 or any(not enabled or is_owner for _table,enabled,is_owner in rls):
            self.engine.dispose();raise RuntimeError("Cleanup tables must have RLS enabled and the cleanup role must not own them.")
        if len(policies)!=8:
            self.engine.dispose();raise RuntimeError("Cleanup role must have exactly one applicable RLS policy per fixture/compensation table.")
        policy_map={table:(name,cmd,(qual or '').lower(),(check or '').lower(),set(roles or []))
                    for table,name,cmd,qual,check,roles in policies}
        for table,expected_predicate in CLEANUP_POLICIES.items():
            row=policy_map.get(table)
            if (not row or row[0]!=ROLE_POLICY_NAMES[expected_role] or row[1]!='ALL'
                or set(row[4])!={expected_role}
                or normalize_policy_expression(row[2])!=normalize_policy_expression(expected_predicate)
                or normalize_policy_expression(row[3])!=normalize_policy_expression(expected_predicate)):
                self.engine.dispose();raise RuntimeError("Cleanup RLS policy differs from the exact fixed synthetic fixture predicate; no write sent.")
        self.tenant_id=config["tenant_id"];self.factory_id=config["factory_id"];self.gateway_id=config["gateway_id"]
        self.machine_ids=sorted(machine_ids);self.backup={};self.message_ids=set();self.health_ids=set();self.cleaned=False
        with self.Session() as db:
            tenant=db.get(self.Tenant,self.tenant_id);factory=db.get(self.Factory,self.factory_id);gateway=db.get(self.Gateway,self.gateway_id)
            if not (tenant and tenant.is_active and factory and factory.is_active and factory.tenant_id==self.tenant_id
                and gateway and gateway.tenant_id==self.tenant_id and gateway.factory_id==self.factory_id and gateway.revoked_at is None
                and gateway.credential_hash and gateway.credential_hash==hashlib.sha256(token.encode()).hexdigest()):
                raise RuntimeError("Configured synthetic tenant/factory/gateway is absent, inactive, or token-mismatched; no write sent.")
            machines=db.scalars(select(self.Machine).where(self.Machine.id.in_(self.machine_ids),
                self.Machine.tenant_id==self.tenant_id,self.Machine.factory_id==self.factory_id,
                self.Machine.gateway_id==self.gateway_id,self.Machine.is_active.is_(True))).all()
            if {m.id for m in machines}!=machine_ids:raise RuntimeError("Synthetic fixture machine ownership check failed; no write sent.")
            for mid in self.machine_ids:
                row=db.get(self.Snapshot,(self.tenant_id,mid))
                self.backup[mid]=({field:getattr(row,field) for field in SNAPSHOT_FIELDS} if row else None)
            # Avoid racing an already-running simulator/gateway on the same synthetic fixture.
            latest=db.scalar(select(text("max(observed_at)")).select_from(text("gateway_health"))
                .where(text("tenant_id=:tenant AND gateway_id=:gateway")).params(tenant=self.tenant_id,gateway=self.gateway_id))
            if latest is not None and (datetime.now(timezone.utc)-latest.replace(tzinfo=timezone.utc)
                if latest.tzinfo is None else datetime.now(timezone.utc)-latest).total_seconds()<120:
                raise RuntimeError("Synthetic fixture heartbeat is recent; stop its gateway before this isolated benchmark.")

    def record(self,rows):self.message_ids.update(str(row["message_id"]) for row in rows)
    def record_health_ids(self,ids):self.health_ids.update(str(value) for value in ids)
    def close(self):
        if self.engine is not None:self.engine.dispose()

    def cleanup(self):
        if self.cleaned:return True
        self.cleaned=True
        if not self.message_ids and not self.health_ids:
            self.engine.dispose();return True
        ids=sorted(self.message_ids);health_ids=sorted(self.health_ids)
        try:
            with self.Session.begin() as db:
                if ids:
                    db.execute(delete(self.Receipt).where(self.Receipt.message_id.in_(ids)))
                    db.execute(delete(self.Telemetry).where(self.Telemetry.message_id.in_(ids)))
                if health_ids:
                    db.execute(delete(self.Health).where(self.Health.id.in_(health_ids),
                        self.Health.tenant_id==self.tenant_id,self.Health.gateway_id==self.gateway_id))
                if ids:
                    for machine_id,previous in self.backup.items():
                        current=db.get(self.Snapshot,(self.tenant_id,machine_id))
                        # Never overwrite an intervening real/newer snapshot from another producer.
                        if current is not None and current.message_id not in self.message_ids:continue
                        if previous is None:
                            if current is not None:db.delete(current)
                        elif current is None:
                            db.add(self.Snapshot(tenant_id=self.tenant_id,machine_id=machine_id,**previous))
                        else:
                            for field,value in previous.items():setattr(current,field,value)
            with self.Session() as db:
                left=(db.scalar(select(text("count(*)")).select_from(self.Telemetry).where(self.Telemetry.message_id.in_(ids))) if ids else 0)
                receipts=(db.scalar(select(text("count(*)")).select_from(self.Receipt).where(self.Receipt.message_id.in_(ids))) if ids else 0)
                health_left=(db.scalar(select(text("count(*)")).select_from(self.Health).where(self.Health.id.in_(health_ids))) if health_ids else 0)
            if left or receipts or health_left:raise RuntimeError("Scoped cleanup verification found generated rows remaining.")
            self.engine.dispose();return True
        except Exception as exc:
            self.engine.dispose()
            raise RuntimeError(f"Automatic cleanup failed ({type(exc).__name__}); report the run ID for manual scoped cleanup.") from None


def main():
    from backend.scripts.local_env import load_cloud_local_env
    parser=argparse.ArgumentParser(description="10-minute capped benchmark on the isolated existing Supabase synthetic fixture")
    parser.add_argument("--config",default=os.getenv("GATEWAY_CONFIG","gateway/config.phase22-cloud.json"))
    parser.add_argument("--fixture-profile",choices=tuple(FIXTURE_PROFILES),default="phase22",
        help="Fixed synthetic fixture profile; CI profile is separate from the Mac Phase 2.2 fixture")
    parser.add_argument("--url",default=None,help="Local API URL; defaults to backend_url in the synthetic gateway config")
    parser.add_argument("--duration-seconds",type=int,default=600)
    parser.add_argument("--sample-interval-seconds",type=float,default=2)
    parser.add_argument("--diagnostic-burst-only",action="store_true",
        help="Run only the fixed 600-message/12x50/six-worker HTTP burst on the dedicated CI fixture; never full acceptance")
    parser.add_argument("--normal-drain-timeout-seconds",type=float,default=180,
        help="Bounded post-generation delivery drain; queued but unsent IDs are reported explicitly")
    parser.add_argument("--server-settlement-timeout-seconds",type=float,default=60,
        help="Bounded wait for server-side requests after client workers finish")
    parser.add_argument("--confirm-cloud-project-ref",required=True)
    parser.add_argument("--write",action="store_true",help="Explicitly authorize bounded synthetic writes; cleanup is automatic")
    parser.add_argument("--report",default=None,help="JSON report path; default .demo-logs/phase231-report-<run>.json")
    args=parser.parse_args()
    load_cloud_local_env(ROOT)
    if not args.write:parser.error("No requests sent. Invoke the wrapper which explicitly opts in with --write.")
    if args.confirm_cloud_project_ref!=EXPECTED_REF or os.getenv("ERPSON_SUPABASE_PROJECT_REF")!=EXPECTED_REF:
        parser.error("Cloud write blocked: project confirmation/environment do not match the existing ERP-SON project.")
    if args.diagnostic_burst_only and args.fixture_profile!="phase231_ci":
        parser.error("Burst diagnostic requires the dedicated phase231_ci fixture profile.")
    if not args.diagnostic_burst_only and (not 1<=args.duration_seconds<=600 or args.duration_seconds<600):
        parser.error("Acceptance mode is fixed to a full 600-second normal-load window; shorter runs are not accepted.")
    if not args.diagnostic_burst_only and not 2<=args.sample_interval_seconds<=2:
        parser.error("Normal polling interval is fixed at two seconds for this acceptance run.")
    config_path=Path(args.config)
    if not config_path.is_absolute():config_path=ROOT/config_path
    if not config_path.is_file():parser.error("Existing synthetic gateway config is missing; no config/wizard will be generated.")
    try:config=json.loads(config_path.read_text(encoding="utf-8"))
    except Exception:parser.error("Synthetic gateway config is invalid; no request sent.")
    token=os.getenv("GATEWAY_TOKEN","")
    if not token:parser.error("Gateway token is not configured locally; no request sent.")
    target=(args.url or config.get("backend_url","http://127.0.0.1:8000")).rstrip("/")
    parsed=urlsplit(target)
    if parsed.scheme not in {"http","https"} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        parser.error("API URL must be a clean http(s) base URL without credentials/query/fragment.")
    if parsed.hostname not in {"localhost","127.0.0.1","::1"}:
        parser.error("Benchmark sends through the local authorized API only; direct remote URLs are refused.")
    if os.getenv("ERPSON_CLOUD_STARTUP_PREFLIGHT") != "1":
        preflight=subprocess.run([sys.executable,str(ROOT/"backend/scripts/cloud_preflight.py")],cwd=ROOT,
            env=os.environ.copy(),capture_output=True,text=True,check=False)
        if preflight.returncode:parser.error("Read-only exact-project/TLS preflight failed; no benchmark request was sent.")
    try:guard=FixtureCleanup(config,token,args.fixture_profile)
    except Exception as exc:parser.error(f"Synthetic fixture/cleanup preflight failed ({type(exc).__name__}); no request sent.")
    run_id=uuid.uuid4().hex[:12]
    all_ids=[];normal_ids=set();burst_ids=set();normal_chunks=[];burst_chunks=[]
    normal_batch_results=[];burst_batch_results=[]
    normal_sample_delays_ms=[];normal_sample_intervals_ms=[]
    report_path=Path(args.report) if args.report else ROOT/".demo-logs"/f"phase231-report-{run_id}.json"
    started=None;normal_elapsed=0.0;burst_elapsed=0.0;cleanup_ok=False
    cleanup_error=None;run_error=None;reconciliation=None;combined=None
    normal_producer=None;server_settlement={"available":False,"settled":False,"error_category":"not_checked"}
    normal_ack_by_id={};burst_ack_by_id={};burst_generated_by_id={}
    client=httpx.Client(timeout=30,limits=httpx.Limits(max_connections=8,max_keepalive_connections=8))
    headers={"X-Gateway-Token":token,"X-Benchmark-Run-ID":run_id}
    try:
        health=client.get(target+"/ready")
        if health.status_code!=200:raise RuntimeError("Local API is not ready; no synthetic message sent.")
        started=time.monotonic()
        base=datetime.now(timezone.utc)
        machine_ids=tuple(guard.machine_ids)
        normal_sequence=0
        if not args.diagnostic_burst_only:
            normal_started=started
            def normal_batch_factory(tick, scheduled_at, generated_at):
                nonlocal normal_sequence
                source_stamp=base+timedelta(seconds=tick*args.sample_interval_seconds)
                batch=generate_profile_rows(config,machine_ids,run_id,source_stamp,normal_sequence)
                normal_sequence+=len(batch)
                return batch
            def record_normal_batch(_tick,batch,_scheduled_at,_generated_at):
                batch_ids={str(row["message_id"]) for row in batch}
                guard.record(batch);all_ids.extend(batch_ids);normal_ids.update(batch_ids)
            def send_normal_batch(batch_index,batch):
                return send_batch_with_retry(client,target+"/api/telemetry/ingest/batch",batch,headers,
                    batch_index=batch_index)
            normal_producer=run_bounded_normal_producer(normal_batch_factory,send_normal_batch,
                duration_seconds=args.duration_seconds,interval_seconds=args.sample_interval_seconds,
                max_workers=6,queue_capacity=int(args.duration_seconds/args.sample_interval_seconds),
                drain_timeout_seconds=args.normal_drain_timeout_seconds,on_generated=record_normal_batch)
            normal_chunks=normal_producer["generated_batches"]
            normal_batch_results=normal_producer["results"]
            normal_elapsed=normal_producer["generation_window_seconds"]
            normal_sample_delays_ms=normal_producer["generation_schedule_delays"]
            normal_sample_intervals_ms=[max(0.0,args.sample_interval_seconds*1000+current-prior)
                for prior,current in zip(normal_sample_delays_ms,normal_sample_delays_ms[1:])]

        # Preserve the acceptance burst exactly: 600 IDs, twelve 50-row batches, six workers.
        burst_stamp=datetime.now(timezone.utc)
        burst=generate_profile_rows(config,machine_ids,run_id,burst_stamp,normal_sequence,
            count=HTTP_BURST_DIAGNOSTIC_MESSAGES,interval_ms=1)
        burst_chunks=[burst[i:i+HTTP_BURST_DIAGNOSTIC_BATCH_SIZE]
            for i in range(0,len(burst),HTTP_BURST_DIAGNOSTIC_BATCH_SIZE)]
        burst_ids={str(row["message_id"]) for row in burst}
        burst_generated_monotonic=time.monotonic()
        burst_generated_by_id={mid:burst_generated_monotonic for mid in burst_ids}
        guard.record(burst);all_ids.extend(burst_ids)
        burst_started=time.perf_counter()
        burst_batch_results=run_concurrent_batches(
            client,target+"/api/telemetry/ingest/batch",burst_chunks,headers,
            max_workers=HTTP_BURST_DIAGNOSTIC_WORKERS)
        burst_elapsed=max(time.perf_counter()-burst_started,0.001)
    except Exception as exc:
        # Preserve a safe category; never put exception text, DSNs, headers or IDs in the report.
        run_error=type(exc).__name__
    finally:
        # All client workers have returned. The cloud-test API barrier also covers server threads
        # that may outlive an HTTP timeout; never reconcile or clean before this settles.
        normal_aggregate=aggregate_batch_results(normal_batch_results)
        burst_aggregate=aggregate_batch_results(burst_batch_results)
        combined=aggregate_batch_results(normal_batch_results+burst_batch_results)
        generated_set=set(all_ids)
        # Count every possibly-sent request attempt, not only responses: a transport failure may
        # have reached the API and must not be reconciled until that handler is observed complete.
        expected_requests=combined["attempt_count"]
        server_settlement=wait_for_server_settlement(client,target,headers,config,run_id,expected_requests,
            timeout_seconds=args.server_settlement_timeout_seconds)
        transport_errors=sum(combined["transport_errors"].values())
        if (not server_settlement["available"] and not transport_errors
                and not combined["worker_unknown_ids"]
                and len(combined["response_ms"])==expected_requests):
            # Non-cloud-test API modes lack the barrier; complete HTTP responses prove handlers returned.
            server_settlement["settled"]=True
            server_settlement["error_category"]="client_responses_complete"
        try:client.close()
        except Exception as exc:
            run_error=run_error or type(exc).__name__
        if server_settlement["settled"]:
            reconciliation=reconcile_generated_ids(guard,generated_set,combined["attempted_ids"],
                combined["acknowledged_ids"],combined["worker_unknown_ids"])
            try:cleanup_ok=guard.cleanup()
            except Exception as exc:cleanup_error=type(exc).__name__
        else:
            # No DB reads or cleanup while an API transaction may still commit; unknown is not loss.
            reconciliation={"available":False,"telemetry_ids":set(),"receipt_ids":set(),
                "confirmed_missing_ids":set(),"persisted_but_ack_missing_ids":set(),
                "acknowledged_but_not_persisted_ids":set(),"partial_persistence_ids":set(),
                "unverified_ids":set(generated_set),"duplicate_telemetry_record_count":None,
                "duplicate_receipt_record_count":None,"error_category":"server_transactions_unsettled"}
            cleanup_error="server_transactions_unsettled"

    normal_acked=set(normal_aggregate["acknowledged_ids"])
    burst_acked=set(burst_aggregate["acknowledged_ids"])
    normal_ack_ms=[float(result["completion_ms"]) for result,chunk in zip(normal_batch_results,normal_chunks)
        if result.get("completion_ms") is not None
        and result.get("acknowledged_ids")=={str(row["message_id"]) for row in chunk}]
    burst_ack_ms=[float(result["completion_ms"]) for result,chunk in zip(burst_batch_results,burst_chunks)
        if result.get("completion_ms") is not None
        and result.get("acknowledged_ids")=={str(row["message_id"]) for row in chunk}]
    normal_ack_by_id=normal_aggregate["acknowledged_at_by_id"]
    burst_ack_by_id=burst_aggregate["acknowledged_at_by_id"]
    normal_generated_at=normal_producer["generated_monotonic_by_id"] if normal_producer else {}
    normal_source_ack=[(ack_at-normal_generated_at[mid])*1000
        for mid,ack_at in normal_ack_by_id.items() if mid in normal_generated_at]
    burst_source_ack=[(ack_at-burst_generated_by_id[mid])*1000
        for mid,ack_at in burst_ack_by_id.items() if mid in burst_generated_by_id]
    persisted_both=reconciliation["telemetry_ids"] & reconciliation["receipt_ids"]
    unsent_ids=generated_set-combined["attempted_ids"]-combined["worker_unknown_ids"]
    duplicate_db_records=(reconciliation["duplicate_telemetry_record_count"] or 0)+(
        reconciliation["duplicate_receipt_record_count"] or 0)
    integrity_ok=bool(generated_set) and reconciliation["available"] and (
        generated_set==reconciliation["telemetry_ids"]==reconciliation["receipt_ids"]==combined["acknowledged_ids"]
        and not unsent_ids and not combined["unresolved_ids"] and not combined["rejected_ids"]
        and not combined["worker_unknown_ids"] and not reconciliation["unverified_ids"]
        and duplicate_db_records==0)
    normal_capacity_rate=len(normal_acked)/(normal_elapsed or 1)
    burst_capacity_rate=len(burst_acked)/(burst_elapsed or 1)
    successful_batch_count=sum(bool(result.get("acknowledged_ids")) and not result.get("unresolved_ids")
        and not result.get("rejected_ids") for result in normal_batch_results+burst_batch_results)
    total_batches=len(normal_batch_results)+len(burst_batch_results)
    diagnostic_passed=bool(args.diagnostic_burst_only and cleanup_ok and integrity_ok
        and reconciliation["available"] and server_settlement["settled"]
        and len(burst_ids)==HTTP_BURST_DIAGNOSTIC_MESSAGES
        and len(combined["attempted_ids"])==HTTP_BURST_DIAGNOSTIC_MESSAGES
        and len(combined["acknowledged_ids"])==HTTP_BURST_DIAGNOSTIC_MESSAGES
        and len(reconciliation["telemetry_ids"])==HTTP_BURST_DIAGNOSTIC_MESSAGES
        and len(reconciliation["receipt_ids"])==HTTP_BURST_DIAGNOSTIC_MESSAGES
        and len(burst_chunks)==HTTP_BURST_DIAGNOSTIC_MESSAGES//HTTP_BURST_DIAGNOSTIC_BATCH_SIZE
        and all(len(chunk)==HTTP_BURST_DIAGNOSTIC_BATCH_SIZE for chunk in burst_chunks)
        and len(burst_batch_results)==HTTP_BURST_DIAGNOSTIC_MESSAGES//HTTP_BURST_DIAGNOSTIC_BATCH_SIZE
        and not normal_ids and not normal_batch_results and not combined["http_error_ids"]
        and not combined["retry_count"] and not combined["rejected_ids"]
        and not combined["unresolved_ids"] and not combined["worker_unknown_ids"]
        and not duplicate_db_records and not combined["duplicate_ack_ids"] and not run_error)

    def lane_report(aggregate, ack_ms, group_ids, elapsed):
        return {"generated":len(group_ids),"attempted":len(aggregate["attempted_ids"]),
            "acknowledged":len(aggregate["acknowledged_ids"]),"inserted_acknowledgements":len(aggregate["inserted_ids"]),
            "idempotent_duplicate_acks":len(aggregate["duplicate_ack_ids"]),"rejected":len(aggregate["rejected_ids"]),
            "unresolved_http_errors":len(aggregate["http_error_ids"]),
            "server_failure_categories":aggregate["server_failure_categories"],
            "server_failure_diagnostics":aggregate["server_failure_diagnostics"],
            "retry_count":aggregate["retry_count"],"failed_attempt_count":aggregate["failed_attempt_count"],
            "throughput_generated_per_second":round(len(group_ids)/(elapsed or 1),3),
            "throughput_acknowledged_per_second":round(len(aggregate["acknowledged_ids"])/(elapsed or 1),3),
            "api_ack_ms":metric_summary(ack_ms),
            "request_response_ms":metric_summary(aggregate["response_ms"]),
            "batch_completion_ms":metric_summary(aggregate["completion_ms"]),
            "retry_scheduling_delay_ms":{"total":round(aggregate["retry_delay_ms"],2),
                "per_batch":metric_summary([float(result["retry_delay_ms"]) for result in
                    (normal_batch_results if aggregate is normal_aggregate else burst_batch_results)])},
            "database_metrics":performance_summaries(aggregate),
            "database_query_counts":{name:int(sum(aggregate.get("server_metrics",{}).get(key,[])))
                for name,key in (("all_sql_statements","sql_statements"),
                    ("authentication_sql_statements","authentication_sql_statements"),
                    ("ingestion_sql_statements","ingestion_sql_statements"))}}

    normal_report=lane_report(normal_aggregate,normal_ack_ms,normal_ids,normal_elapsed)
    if normal_producer:
        normal_report.update({"generation_window_seconds":normal_producer["generation_window_seconds"],
            "delivery_window_seconds":normal_producer["delivery_window_seconds"],
            "queue_wait_ms":normal_producer["queue_wait_ms"],
            "generation_schedule_delay_ms":normal_producer["generation_schedule_delay_ms"],
            "queue_capacity_batches":normal_producer["queue_capacity_batches"],
            "queue_peak_batches":normal_producer["queue_peak_batches"],
            "queue_depth_at_window_end":normal_producer["queue_depth_at_window_end"],
            "queue_ending_batches":normal_producer["queue_ending_batches"],
            "in_flight_at_window_end":normal_producer["in_flight_at_window_end"],
            "producer_backpressure_ticks":normal_producer["producer_backpressure_ticks"],
            "queue_full_events":normal_producer["queue_full_events"],
            "unattempted_batch_count":sum(bool(result.get("unsent_ids")) for result in normal_batch_results),
            "final_drain_seconds":normal_producer["drain_duration_seconds"],
            "drain_deadline_exceeded":normal_producer["drain_deadline_exceeded"],
            "source_to_api_ack_ms":metric_summary(normal_source_ack)})
    burst_report=lane_report(burst_aggregate,burst_ack_ms,burst_ids,burst_elapsed)
    burst_report["source_to_api_ack_ms"]=metric_summary(burst_source_ack)
    total_duration=round(max(0,time.monotonic()-(started or time.monotonic())),2)
    report={"run_id":run_id,"project_ref":EXPECTED_REF,"fixture_profile":args.fixture_profile,
        "diagnostic_only":args.diagnostic_burst_only,
        "diagnostic_profile":"http_burst_600_12x50_workers6" if args.diagnostic_burst_only else None,
        "diagnostic_passed":diagnostic_passed if args.diagnostic_burst_only else None,
        "scope":"fixed synthetic test fixture only","duration_seconds":total_duration,
        "normal_window_duration_seconds":round(normal_elapsed,2),
        "normal_sampling_seconds":args.sample_interval_seconds,"virtual_machines":3,
        "normal_generated":len(normal_ids),"total_generated_including_burst":len(generated_set),
        "accepted":len(combined["acknowledged_ids"]),"inserted":len(persisted_both),
        "duplicates":len(combined["duplicate_ack_ids"]),"duplicate_db_records":duplicate_db_records,
        "duplicate_telemetry_records":reconciliation["duplicate_telemetry_record_count"],
        "duplicate_receipt_records":reconciliation["duplicate_receipt_record_count"],
        "idempotent_duplicate_acks":len(combined["duplicate_ack_ids"]),
        "retry":combined["retry_count"],"failed_attempt_count":combined["failed_attempt_count"],
        "rejected":len(combined["rejected_ids"]),"http_errors":len(combined["http_error_ids"]),
        "unresolved_http_errors":len(combined["http_error_ids"]),
        "transport_exception_attempts":sum(combined["transport_errors"].values()),
        "transport_error_categories":combined["transport_errors"],
        "http_status_error_attempts":combined["http_status_errors"],
        "retryable_server_error_count":combined["retryable_server_errors"],
        "missing_ack_occurrences":combined["missing_ack_occurrences"],
        "missing_ack_ids_count":len(combined["missing_ack_ids"]),
        "failure_categories":combined["failure_categories"],
        "server_failure_diagnostics":combined["server_failure_diagnostics"],
        "normal_message_rate":round(len(normal_ids)/(normal_elapsed or 1),3),
        "normal_acknowledged_rate":round(len(normal_acked)/(normal_elapsed or 1),3),
        "capacity_burst_messages_per_second":round(burst_capacity_rate,2),
        "burst_generated_rate_per_second":round(len(burst_ids)/(burst_elapsed or 1),2),
        "burst_elapsed_seconds":round(burst_elapsed,3),"normal":normal_report,"burst":burst_report,
        "api_ack_ms":normal_report["api_ack_ms"],
        "burst_api_ack_ms":burst_report["api_ack_ms"],
        "source_to_api_ack_ms":metric_summary(normal_source_ack),
        "burst_source_to_api_ack_ms":metric_summary(burst_source_ack),
        "server_persistence_ms":normal_report["database_metrics"]["server_persistence_ms"],
        "burst_server_persistence_ms":burst_report["database_metrics"]["server_persistence_ms"],
        "sql_statement_calls_per_batch":normal_report["database_metrics"]["sql_statements_per_batch"],
        "burst_sql_statement_calls_per_batch":burst_report["database_metrics"]["sql_statements_per_batch"],
        "database_pool_acquisition_ms":normal_report["database_metrics"]["database_pool_acquisition_ms"],
        "burst_database_pool_acquisition_ms":burst_report["database_metrics"]["database_pool_acquisition_ms"],
        "authentication_ms":normal_report["database_metrics"]["authentication_ms"],
        "burst_authentication_ms":burst_report["database_metrics"]["authentication_ms"],
        "transaction_execution_ms":normal_report["database_metrics"]["transaction_execution_ms"],
        "burst_transaction_execution_ms":burst_report["database_metrics"]["transaction_execution_ms"],
        "commit_ms":normal_report["database_metrics"]["commit_ms"],
        "burst_commit_ms":burst_report["database_metrics"]["commit_ms"],
        "batch_response_ms":normal_report["request_response_ms"],
        "burst_batch_response_ms":burst_report["request_response_ms"],
        "retry_scheduling_delay_ms":{"total":round(combined["retry_delay_ms"],2),
            "per_batch":metric_summary([float(r["retry_delay_ms"]) for r in normal_batch_results+burst_batch_results])},
        "normal_sample_delay_ms":metric_summary(normal_sample_delays_ms),
        "normal_sample_interval_ms":metric_summary(normal_sample_intervals_ms),
        "normal_sample_delays_over_100ms":sum(delay>100 for delay in normal_sample_delays_ms),
        "normal_sample_delays_over_1000ms":sum(delay>1000 for delay in normal_sample_delays_ms),
        "missed_or_delayed_sample_count":sum(delay>args.sample_interval_seconds*1000
            for delay in normal_sample_delays_ms),
        "normal_delivery_window_seconds":normal_producer["delivery_window_seconds"] if normal_producer else 0.0,
        "normal_queue_capacity_batches":normal_producer["queue_capacity_batches"] if normal_producer else 0,
        "normal_queue_peak_batches":normal_producer["queue_peak_batches"] if normal_producer else 0,
        "normal_queue_depth_at_window_end":normal_producer["queue_depth_at_window_end"] if normal_producer else 0,
        "normal_ending_queue_batches":normal_producer["queue_ending_batches"] if normal_producer else 0,
        "normal_in_flight_at_window_end":normal_producer["in_flight_at_window_end"] if normal_producer else 0,
        "normal_producer_backpressure_ticks":normal_producer["producer_backpressure_ticks"] if normal_producer else 0,
        "normal_queue_full_events":normal_producer["queue_full_events"] if normal_producer else 0,
        "normal_unattempted_batch_count":sum(bool(result.get("unsent_ids")) for result in normal_batch_results),
        "normal_final_drain_seconds":normal_producer["drain_duration_seconds"] if normal_producer else 0.0,
        "normal_drain_deadline_exceeded":normal_producer["drain_deadline_exceeded"] if normal_producer else False,
        "server_transactions_settled":server_settlement["settled"],
        "server_settlement_available":server_settlement["available"],
        "server_settlement_error_category":server_settlement["error_category"],
        "server_settlement_wait_ms":server_settlement["waited_ms"],
        "server_requests_started":server_settlement["started"],
        "server_requests_completed":server_settlement["completed"],
        "server_requests_active":server_settlement["active"],
        "generated_ids_count":len(generated_set),"attempted_ids_count":len(combined["attempted_ids"]),
        "acknowledged_ids_count":len(combined["acknowledged_ids"]),
        "persisted_telemetry_ids_count":len(reconciliation["telemetry_ids"]),
        "persisted_receipt_ids_count":len(reconciliation["receipt_ids"]),
        "persisted_but_ack_missing_ids_count":len(reconciliation["persisted_but_ack_missing_ids"]),
        "acknowledged_but_not_persisted_ids_count":len(reconciliation["acknowledged_but_not_persisted_ids"]),
        "unsent_ids_count":len(unsent_ids),
        "confirmed_missing_ids_count":len(reconciliation["confirmed_missing_ids"]),
        "unknown_unverified_ids_count":len(reconciliation["unverified_ids"]),
        "database_reconciliation_available":reconciliation["available"],
        "database_reconciliation_error_category":reconciliation["error_category"],
        "message_id_integrity":bool(integrity_ok),"cleanup_succeeded":cleanup_ok,
        "cleanup_error_category":cleanup_error,"run_error":run_error,
        "batches_submitted":total_batches,"batches_successfully_acknowledged":successful_batch_count,
        "burst_batches_submitted":len(burst_chunks),"burst_batch_size":HTTP_BURST_DIAGNOSTIC_BATCH_SIZE,
        "burst_workers":HTTP_BURST_DIAGNOSTIC_WORKERS,
        "gateway_sqlite_queue":{"before":None,"after":None,"touched":False},
        "history_backlog_test":"not performed by this direct HTTP runner; use CI PostgreSQL lane test",
        "browser_render_latency":"not measured; API ACK is not ERP screen latency",
        "note":"Direct API/DB benchmark only. IDs are independently reconciled before scoped cleanup; this does not measure Gateway SQLite or browser latency."}
    report_path.parent.mkdir(parents=True,exist_ok=True)
    report_path.write_text(json.dumps(report,indent=2,sort_keys=True),encoding="utf-8")
    print(json.dumps(report,indent=2,sort_keys=True))
    print(f"Report saved: {report_path}")
    if args.diagnostic_burst_only:
        return 0 if diagnostic_passed else 2
    if (not cleanup_ok or not integrity_ok or combined["http_error_ids"] or combined["retry_count"]
        or combined["rejected_ids"]
        or combined["unresolved_ids"] or duplicate_db_records or not reconciliation["available"]
        or not burst_batch_results or len(burst_ids)!=600 or len(burst_chunks)!=12
        or any(len(chunk)!=50 for chunk in burst_chunks)):
        return 2
    return 0

if __name__=="__main__":raise SystemExit(main())
