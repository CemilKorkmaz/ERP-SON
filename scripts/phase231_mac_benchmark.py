#!/usr/bin/env python3
"""One-command, bounded Supabase benchmark scoped to existing Phase 2.2 synthetic fixtures.

It never opens the Gateway SQLite queue. It sends only generated telemetry for the isolated
phase22-int-tenant-a fixture, then removes exactly the generated message IDs and restores
snapshots only when they still point at this run's own records. Use the shell wrapper locally.
"""
from __future__ import annotations
import argparse, concurrent.futures, hashlib, json, os, subprocess, sys, time, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit
import httpx
from sqlalchemy import create_engine, delete, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

ROOT=Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
EXPECTED_REF="dycumykhciwzplyiqftz"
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
        self.engine=create_engine(raw,pool_pre_ping=True)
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
    parser.add_argument("--confirm-cloud-project-ref",required=True)
    parser.add_argument("--write",action="store_true",help="Explicitly authorize bounded synthetic writes; cleanup is automatic")
    parser.add_argument("--report",default=None,help="JSON report path; default .demo-logs/phase231-report-<run>.json")
    args=parser.parse_args()
    load_cloud_local_env(ROOT)
    if not args.write:parser.error("No requests sent. Invoke the wrapper which explicitly opts in with --write.")
    if args.confirm_cloud_project_ref!=EXPECTED_REF or os.getenv("ERPSON_SUPABASE_PROJECT_REF")!=EXPECTED_REF:
        parser.error("Cloud write blocked: project confirmation/environment do not match the existing ERP-SON project.")
    if not 1<=args.duration_seconds<=600 or args.duration_seconds<600:
        parser.error("Acceptance mode is fixed to a full 600-second normal-load window; shorter runs are not accepted.")
    if not 2<=args.sample_interval_seconds<=2:parser.error("Normal polling interval is fixed at two seconds for this acceptance run.")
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
    preflight=subprocess.run([sys.executable,str(ROOT/"backend/scripts/cloud_preflight.py")],cwd=ROOT,
        env=os.environ.copy(),capture_output=True,text=True,check=False)
    if preflight.returncode:parser.error("Read-only exact-project/TLS preflight failed; no benchmark request was sent.")
    try:guard=FixtureCleanup(config,token,args.fixture_profile)
    except Exception as exc:parser.error(f"Synthetic fixture/cleanup preflight failed ({type(exc).__name__}); no request sent.")
    run_id=uuid.uuid4().hex[:12];all_ids=[];latencies=[];source_ack=[];sql_stats=[];server_times=[]
    results={"http_errors":0,"accepted":0,"inserted":0,"duplicates":0,"retries":0,"rejected":0}
    report_path=Path(args.report) if args.report else ROOT/".demo-logs"/f"phase231-report-{run_id}.json"
    started=None;cleanup_ok=False;cleanup_error=None;run_error=None;normal_ticks=0;burst_rate=0.0
    headers={"X-Gateway-Token":token}
    client=httpx.Client(timeout=30,limits=httpx.Limits(max_connections=8,max_keepalive_connections=8))
    try:
        health=client.get(target+"/ready")
        if health.status_code!=200:raise RuntimeError("Local API is not ready; no synthetic message sent.")
        started=time.monotonic();base=datetime.now(timezone.utc);deadline=started+args.duration_seconds;next_sample=started;sequence=0
        machine_ids=tuple(guard.machine_ids)
        while next_sample<deadline:
            stamp=datetime.now(timezone.utc)
            batch=generate_profile_rows(config,machine_ids,run_id,stamp,sequence)
            guard.record(batch);all_ids.extend(row["message_id"] for row in batch)
            sent_at=datetime.now(timezone.utc);t0=time.perf_counter()
            response=client.post(target+"/api/telemetry/ingest/batch",json={"messages":batch},headers=headers)
            elapsed_ms=(time.perf_counter()-t0)*1000;latencies.append(elapsed_ms)
            if response.status_code!=200:results["http_errors"]+=1
            else:
                body=response.json();performance=body.get("performance",{})
                sql_stats.append(float(performance.get("sql_statements",0)))
                server_times.append(float(performance.get("persistence_ms",0)))
                by_id={str(x.get("message_id")):x for x in body.get("results",[])}
                ack_at=datetime.now(timezone.utc)
                for row in batch:
                    outcome=by_id.get(row["message_id"],{});status=outcome.get("status","missing_ack")
                    if outcome.get("accepted"):
                        results["accepted"]+=1;results["duplicates" if outcome.get("duplicate") else "inserted"]+=1
                        source_ack.append(max(0,(ack_at-sent_at).total_seconds()*1000))
                    elif status=="retry":results["retries"]+=1
                    else:results["rejected"]+=1
            normal_ticks+=1;sequence+=3;next_sample=started+normal_ticks*args.sample_interval_seconds
            wait=next_sample-time.monotonic()
            if wait>0:time.sleep(wait)
        normal_elapsed=time.monotonic()-started
        # Capacity burst uses same dedicated machines/run ID, still cleaned with exact generated IDs.
        burst_stamp=datetime.now(timezone.utc)
        burst=generate_profile_rows(config,machine_ids,run_id,burst_stamp,sequence,count=600,interval_ms=1)
        chunks=[burst[i:i+50] for i in range(0,len(burst),50)]
        guard.record(burst);all_ids.extend(row["message_id"] for row in burst)
        burst_start=time.perf_counter()
        def send(chunk):return client.post(target+"/api/telemetry/ingest/batch",json={"messages":chunk},headers=headers)
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:responses=list(pool.map(send,chunks))
        burst_elapsed=time.perf_counter()-burst_start;burst_rate=len(burst)/burst_elapsed if burst_elapsed else 0
        for response,chunk in zip(responses,chunks):
            if response.status_code!=200:results["http_errors"]+=1;continue
            body=response.json();performance=body.get("performance",{})
            sql_stats.append(float(performance.get("sql_statements",0)))
            server_times.append(float(performance.get("persistence_ms",0)))
            by_id={str(x.get("message_id")):x for x in body.get("results",[])}
            for row in chunk:
                outcome=by_id.get(row["message_id"],{});status=outcome.get("status","missing_ack")
                if outcome.get("accepted"):
                    results["accepted"]+=1;results["duplicates" if outcome.get("duplicate") else "inserted"]+=1
                elif status=="retry":results["retries"]+=1
                else:results["rejected"]+=1
        # Verify IDs on PostgreSQL before cleanup; exact equality only, no broad table scans.
        with guard.Session() as db:
            expected=set(all_ids)
            stored=set(db.scalars(select(guard.Telemetry.message_id).where(guard.Telemetry.message_id.in_(expected))).all())
            receipts=set(db.scalars(select(guard.Receipt.message_id).where(guard.Receipt.message_id.in_(expected))).all())
        integrity_ok=stored==set(all_ids) and receipts==set(all_ids) and len(all_ids)==len(set(all_ids))
    except Exception as exc:
        run_error=type(exc).__name__
        results["http_errors"]+=1
    finally:
        client.close()
        try:cleanup_ok=guard.cleanup()
        except Exception as exc:cleanup_error=str(exc)
    report={"run_id":run_id,"project_ref":EXPECTED_REF,"fixture_profile":args.fixture_profile,
        "scope":"fixed synthetic test fixture only",
        "duration_seconds":round(max(0,time.monotonic()-(started or time.monotonic())),2),
        "normal_window_duration_seconds":round(normal_elapsed,2) if "normal_elapsed" in locals() else 0,
        "normal_sampling_seconds":args.sample_interval_seconds,"virtual_machines":3,"normal_generated":normal_ticks*3,
        "total_generated_including_burst":len(all_ids),"accepted":results["accepted"],"inserted":results["inserted"],
        "duplicates":results["duplicates"],"retry":results["retries"],"rejected":results["rejected"],"http_errors":results["http_errors"],
        "normal_message_rate":round(normal_ticks*3/(normal_elapsed or 1),3),"capacity_burst_messages_per_second":round(burst_rate,2),
        "api_ack_ms":{"p50":percentile(latencies,.5),"p95":percentile(latencies,.95),"max":round(max(latencies),2) if latencies else 0},
        "source_to_api_ack_ms":{"p50":percentile(source_ack,.5),"p95":percentile(source_ack,.95),"max":round(max(source_ack),2) if source_ack else 0},
        "server_persistence_ms":{"p50":percentile(server_times,.5),"p95":percentile(server_times,.95)},
        "sql_statement_calls_per_batch":{"p50":percentile(sql_stats,.5),"p95":percentile(sql_stats,.95)},
        "message_id_integrity":bool(locals().get("integrity_ok",False)),"cleanup_succeeded":cleanup_ok,
        "run_error":run_error,
        "cleanup_error":cleanup_error,"gateway_sqlite_queue":{"before":None,"after":None,"touched":False},
        "history_backlog_test":"not performed by this direct HTTP runner; use CI PostgreSQL lane test",
        "browser_render_latency":"not measured; API ACK is not ERP screen latency",
        "note":"API/DB-side benchmark only; this does not establish real end-to-end browser latency."}
    report_path.parent.mkdir(parents=True,exist_ok=True);report_path.write_text(json.dumps(report,indent=2,sort_keys=True),encoding="utf-8")
    print(json.dumps(report,indent=2,sort_keys=True))
    print(f"Report saved: {report_path}")
    if not cleanup_ok or not report["message_id_integrity"] or results["http_errors"] or results["retries"] or results["rejected"]:
        return 2
    return 0

if __name__=="__main__":raise SystemExit(main())
