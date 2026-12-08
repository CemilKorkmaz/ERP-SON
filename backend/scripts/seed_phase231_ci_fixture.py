"""One-time, additive seed for the dedicated Phase 2.3.1 CI test factory.

Never modifies the Phase 2.2 Mac Gateway/factory/SQLite fixture, Auth users, or telemetry.
Run only on the owner machine after explicit approval with the existing restricted
`erp_fixture` DSN and a separate CI-only gateway token. No secret is printed.
"""
from __future__ import annotations
import hashlib
import os
import sys
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

ROOT=Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path: sys.path.insert(0,str(ROOT))
REF="dycumykhciwzplyiqftz"
REVISION="91485b87d171"
TENANT="phase22-int-tenant-a"
FACTORY="phase231-ci-factory-a"
GATEWAY="phase231-ci-gateway-a"
PLC="phase231-ci-opcua-plc-a"
MACHINES=(
    ("phase231-ci-furnace-melt-01","CI Synthetic Furnace Melt 01","aluminum_melting_furnace"),
    ("phase231-ci-furnace-hold-01","CI Synthetic Furnace Hold 01","holding_furnace"),
    ("phase231-ci-furnace-homo-01","CI Synthetic Furnace Homo 01","homogenization_furnace"),
)
TAGS=(
    ("temperature_actual","CI actual temperature","float","degC"),
    ("temperature_target","CI target temperature","float","degC"),
    ("burner_active","CI burner state","boolean",None),
    ("gas_total_nm3","CI gas total","float","Nm3"),
    ("energy_total_kwh","CI energy total","float","kWh"),
    ("machine_state","CI machine state","string",None),
    ("alarm_active","CI simulated alarm","boolean",None),
    ("sensor_quality","CI sensor quality","string",None),
)


def stable_id(name:str)->str:
    return str(uuid5(NAMESPACE_URL,f"erp-son/phase231-ci/{name}"))


def ensure_immutable(db,model,identity:str,attrs:dict,immutable:tuple[str,...])->object:
    row=db.get(model,identity)
    if row is None:
        row=model(id=identity,**attrs);db.add(row);db.flush();return row
    if any(getattr(row,key)!=value for key,value in attrs.items()):
        raise RuntimeError(f"Existing {model.__tablename__} CI fixture differs; transaction rolled back, no row overwritten.")
    return row


def main()->int:
    from backend.scripts.local_env import load_cloud_local_env
    load_cloud_local_env(ROOT)
    if os.getenv("ERPSON_CLOUD_TEST_ENABLE")!="1" or os.getenv("ERPSON_ALLOW_FIXTURE_WRITES")!="YES":
        raise RuntimeError("Explicit cloud-test and fixture-write opt-ins are required.")
    if os.getenv("ERPSON_SUPABASE_PROJECT_REF")!=REF or os.getenv("SUPABASE_URL","").rstrip("/")!=f"https://{REF}.supabase.co":
        raise RuntimeError("Configured Supabase project does not match the authorized project.")
    expected_host=os.getenv("ERPSON_EXPECTED_DB_HOST","").strip()
    dsn=os.getenv("ERPSON_FIXTURE_DATABASE_URL","")
    token=os.getenv("ERPSON_CLOUD_TEST_GATEWAY_TOKEN","")
    if not expected_host or not dsn or os.getenv("ERPSON_FIXTURE_DB_ROLE")!="erp_fixture" or len(token)<32 or "\n" in token or "\r" in token:
        raise RuntimeError("Exact host, existing erp_fixture role, fixture DSN and separate CI-only gateway token are required.")
    from sqlalchemy.engine import make_url
    url=make_url(dsn);query=dict(url.query)
    tls_verified=(query.get("sslmode")=="verify-full" and query.get("sslrootcert")
        and Path(str(query["sslrootcert"])).is_file())
    from backend.scripts.local_pg_test_security import is_disposable_ci_pg_url
    if (not url.drivername.startswith("postgresql") or url.host!=expected_host
            or not tls_verified and not is_disposable_ci_pg_url(url,"erp_fixture")):
        raise RuntimeError("Fixture DSN must use the exact project host and verified TLS CA.")
    os.environ["DATABASE_URL"]=dsn
    from sqlalchemy import select,text
    from backend.app.database import SessionLocal,engine
    from backend.app.models import Factory,Gateway,Machine,PlcDevice,Tag,TagMapping,Tenant
    try:
        with engine.connect() as conn:
            role,superuser,bypass,revision=conn.execute(text("""
                SELECT current_user,r.rolsuper,r.rolbypassrls,
                  (SELECT version_num FROM public.alembic_version LIMIT 1)
                FROM pg_roles r WHERE r.rolname=current_user
            """)).one()
            policies=conn.execute(text("""
                SELECT tablename,policyname,qual,with_check,roles
                FROM pg_policies WHERE schemaname='public'
                  AND tablename IN ('tenants','factories','gateways','plc_devices','machines','tags','tag_mappings')
                  AND (current_user::name=ANY(roles) OR 'public'::name=ANY(roles))
            """)).all()
            rls=conn.execute(text("""
                SELECT c.relname,c.relrowsecurity,
                  (c.relowner=(SELECT oid FROM pg_roles WHERE rolname=current_user))
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='public' AND c.relname IN
                  ('tenants','factories','gateways','plc_devices','machines','tags','tag_mappings')
            """)).all()
        if role!="erp_fixture" or superuser or bypass or revision!=REVISION:
            raise RuntimeError("Connected role/schema preflight failed; no fixture writes committed.")
        if len(rls)!=7 or any(not enabled or owner for _table,enabled,owner in rls):
            raise RuntimeError("Fixture tables must have RLS enabled and must not be owned by the seed role.")
        if len(policies)!=7:
            raise RuntimeError("Fixture role needs exactly one applicable tenant-scope policy on each target table.")
        for table,name,qual,check,roles in policies:
            qual=(qual or '').lower();check=(check or '').lower()
            if name!='erp_fixture_phase22_scope' or set(roles or [])!={'erp_fixture'} or ' or ' in qual or ' or ' in check or 'true' in qual or 'true' in check or TENANT not in qual or TENANT not in check:
                raise RuntimeError("Fixture row-security policy is missing or broader than the approved synthetic tenant scope.")
        token_hash=hashlib.sha256(token.encode()).hexdigest()
        with SessionLocal.begin() as db:
            tenant=db.get(Tenant,TENANT)
            if not tenant or not tenant.is_active:
                raise RuntimeError("Existing synthetic tenant A is absent/inactive; this script will not create tenants.")
            factory=ensure_immutable(db,Factory,FACTORY,{
                "tenant_id":TENANT,"name":"Phase 2.3.1 Dedicated CI Synthetic Factory",
                "timezone":"Europe/Istanbul","is_active":True},("tenant_id","name"))
            gateway=ensure_immutable(db,Gateway,GATEWAY,{
                "tenant_id":TENANT,"factory_id":FACTORY,"name":"Phase 2.3.1 CI Synthetic Gateway",
                "credential_hash":token_hash,"software_version":"phase231-ci"},("tenant_id","factory_id","name"))
            plc=ensure_immutable(db,PlcDevice,PLC,{
                "tenant_id":TENANT,"factory_id":FACTORY,"gateway_id":GATEWAY,
                "name":"Phase 2.3.1 CI OPC UA simulator","protocol":"opcua",
                "endpoint":"opc.tcp://127.0.0.1:4840/freeopcua/server/","is_read_only":True},
                ("tenant_id","factory_id","gateway_id","name","endpoint"))
            if gateway.credential_hash!=token_hash:
                raise RuntimeError("Existing CI gateway token hash differs; refusing to rotate or overwrite it.")
            for machine_id,name,machine_type in MACHINES:
                ensure_immutable(db,Machine,machine_id,{
                    "tenant_id":TENANT,"factory_id":FACTORY,"gateway_id":GATEWAY,"plc_device_id":PLC,
                    "name":name,"machine_type":machine_type,"is_active":True},
                    ("tenant_id","factory_id","gateway_id","plc_device_id","name"))
                for tag_name,display,data_type,unit in TAGS:
                    tag_id=stable_id(f"tag/{machine_id}/{tag_name}")
                    ensure_immutable(db,Tag,tag_id,{
                        "tenant_id":TENANT,"machine_id":machine_id,"name":tag_name,
                        "display_name":display,"data_type":data_type,"unit":unit,
                        "description":"Synthetic CI-only fixture; not production/factory process data."},
                        ("tenant_id","machine_id","name","display_name"))
                    mapping_id=stable_id(f"mapping/{machine_id}/{tag_name}")
                    ensure_immutable(db,TagMapping,mapping_id,{
                        "tenant_id":TENANT,"machine_id":machine_id,"tag_id":tag_id,
                        "plc_device_id":PLC,"node_id":f"ns=2;s={machine_id}.{tag_name}",
                        "mapping_version":1},("tenant_id","machine_id","tag_id","plc_device_id","node_id"))
        print("Phase 2.3.1 CI synthetic factory fixture is present and matches the dedicated IDs. No Auth users or telemetry were created.")
        return 0
    finally:
        engine.dispose()


if __name__=="__main__":
    try: raise SystemExit(main())
    except Exception as exc:
        print(f"CI fixture setup stopped safely ({type(exc).__name__}); credentials and database details were not printed.",file=sys.stderr)
        raise SystemExit(2)
