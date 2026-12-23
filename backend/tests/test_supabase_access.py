"""Secret-free access provisioning tests with a disposable PostgreSQL database."""
from __future__ import annotations

import json
import os
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError

from backend.scripts import supabase_access as access
from backend.scripts import supabase_candidate as candidate
from backend.scripts import supabase_prepare as prepare
from backend.scripts import supabase_runtime_policy as policy

REF="abcdefghijklmnopqrst"
HOST=f"db.{REF}.supabase.co"
ADMIN=f"postgresql://postgres:admin-test-password@{HOST}:5432/postgres"
CI_URL="postgresql+psycopg://postgres:postgres@localhost:5432/erp_phase231"
SUBJECT="10000000-0000-4000-8000-000000000001"
EMAIL="first-admin@example.invalid"


@pytest.fixture
def raw(tmp_path,monkeypatch):
    for key in ("SUPABASE_URL","SUPABASE_PROJECT_REF","VITE_SUPABASE_URL","SUPABASE_DB_URL",
                "ERPSON_ACTIVE_SUPABASE_REF","PGHOSTADDR","PGSERVICE","PGSERVICEFILE"):
        monkeypatch.delenv(key,raising=False)
    monkeypatch.setenv("DATABASE_URL","must-not-be-used")
    ca=tmp_path/"ca.pem"
    ca.write_text("synthetic CA")
    return dict(project_ref=REF,url=f"https://{REF}.supabase.co",db_host=HOST,
        publishable="sb_publishable_synthetic_test_only",secret="sb_secret_synthetic_test_only",
        database_url=f"postgresql://erp_runtime:runtime-test-password@{HOST}:5432/postgres",ca=str(ca))


@pytest.mark.parametrize("operation,confirmation,values",[
    ("grants",f"PLAN GRANTS {REF}",{}),
    ("invite",f"INVITE {REF} wrong@example.invalid",{"email":EMAIL}),
    ("bootstrap",f"BOOTSTRAP {REF} {EMAIL}",{"email":EMAIL,"subject":"invalid"}),
])
def test_incorrect_confirmation_or_identity_never_connects(raw,monkeypatch,operation,confirmation,values):
    monkeypatch.setattr(candidate,"probe_api",lambda *_:pytest.fail("network used"))
    result=access.setup(raw,ADMIN,confirmation,operation=operation,apply=True,values=values)
    assert not result["ok"] and result["stage"]=="configuration"


def test_existing_project_and_wrong_admin_blocked(raw,monkeypatch):
    monkeypatch.setattr(candidate,"probe_api",lambda *_:pytest.fail("network used"))
    assert access.setup(raw,ADMIN.replace(HOST,"db.zyxwvutsrqponmlkjihg.supabase.co"),
                        f"GRANTS {REF}",apply=True)["error"]=="admin_connection_must_match_candidate"
    monkeypatch.setenv("SUPABASE_URL",raw["url"])
    assert access.setup(raw,ADMIN,f"GRANTS {REF}",apply=True)["error"]=="active_project_protected"
    protected={k:v.replace(REF,prepare.PROTECTED_REF) for k,v in raw.items()}
    assert access.setup(protected,ADMIN.replace(REF,prepare.PROTECTED_REF),
                        f"GRANTS {prepare.PROTECTED_REF}",apply=True)["error"]=="active_project_protected"


@pytest.mark.parametrize("changes",[
    {"email_confirmed_at":None},{"email":"other@example.invalid"},{"id":str(uuid4())},
    {"role":"service_role"},{"is_anonymous":True},{"deleted_at":"2026-01-01"},
    {"banned_until":"2999-01-01T00:00:00Z"},
])
def test_unconfirmed_or_wrong_auth_identity_is_never_provisioned(raw,monkeypatch,changes):
    data={"id":SUBJECT,"email":EMAIL,"email_confirmed_at":"2026-01-01T00:00:00Z","role":"authenticated"}
    data.update(changes)
    monkeypatch.setattr(access,"_auth_request",lambda *a,**k:data)
    with pytest.raises(access.AccessError):
        access._confirmed_user(candidate.validate(raw),SUBJECT,EMAIL)


def test_auth_request_bound_to_project_no_redirects_no_proxy(raw,monkeypatch):
    original=httpx.Client
    calls=[]
    def handle(request):
        calls.append((request.method,request.url.path))
        assert request.url.host==f"{REF}.supabase.co"
        assert request.headers["apikey"]==raw["secret"]
        if request.method=="POST":
            assert json.loads(request.content)=={"email":EMAIL}
        return httpx.Response(200,json={"id":SUBJECT,"email":EMAIL,
            "email_confirmed_at":"2026-01-01T00:00:00Z","role":"authenticated"})
    def client(**kwargs):
        assert not kwargs["trust_env"] and not kwargs["follow_redirects"]
        return original(transport=httpx.MockTransport(handle),**kwargs)
    monkeypatch.setattr(access.httpx,"Client",client)
    cfg=candidate.validate(raw)
    assert access._confirmed_user(cfg,SUBJECT,EMAIL)==SUBJECT
    assert access._auth_request(cfg,"POST","/auth/v1/invite",{"email":EMAIL})["id"]==SUBJECT
    assert calls==[("GET",f"/auth/v1/admin/users/{SUBJECT}"),("POST","/auth/v1/invite")]


def test_runtime_policy_inventory_strict():
    rows=[(table,name,["erp_runtime"],op,"PERMISSIVE",using,check)
          for table,name,op,using,check in policy.policy_specs()]
    assert policy.classify_runtime_policies(rows)==([],"installed")
    assert policy.classify_runtime_policies(rows[:-1])==([],"unrecognized")
    tampered=list(rows)
    i=next(i for i,r in enumerate(tampered) if r[0]=="profiles" and r[3]=="INSERT")
    tampered[i]=(*tampered[i][:-1],"true")
    assert policy.classify_runtime_policies(tampered)==([],"unrecognized")


@pytest.fixture
def isolated_db():
    if os.getenv("ERPSON_PG_TEST_ENABLE")!="1" or os.getenv("ERPSON_PG_TEST_URL")!=CI_URL:
        pytest.skip("requires the exact disposable CI PostgreSQL service")
    name="erp_access54_"+uuid4().hex
    admin=create_engine(CI_URL,isolation_level="AUTOCOMMIT")
    engine=None
    roles=[]
    created=False
    try:
        with admin.connect() as conn:
            for role in ("anon","authenticated","erp_runtime"):
                if not conn.execute(text("SELECT 1 FROM pg_roles WHERE rolname=:r"),{"r":role}).scalar():
                    conn.exec_driver_sql(f'CREATE ROLE "{role}" '+("LOGIN NOINHERIT" if role=="erp_runtime" else "NOLOGIN"))
                    roles.append(role)
                elif role=="erp_runtime":
                    pytest.fail("CI runtime role must be newly created")
            conn.exec_driver_sql(f'CREATE DATABASE "{name}"')
            created=True
        engine=create_engine(CI_URL.rsplit("/",1)[0]+"/"+name)
        with engine.begin() as conn:
            conn.exec_driver_sql("CREATE SCHEMA auth")
            conn.exec_driver_sql("GRANT USAGE ON SCHEMA auth TO anon, authenticated")
            conn.exec_driver_sql("CREATE FUNCTION auth.uid() RETURNS uuid LANGUAGE sql STABLE AS $$ SELECT NULL::uuid $$")
            assert prepare._prepare(conn,apply=True,expected_database=name)["state"]=="prepared"
        yield engine,name
    finally:
        if engine is not None:
            engine.dispose()
        with admin.connect() as conn:
            if created:
                conn.exec_driver_sql(f'DROP DATABASE "{name}" WITH (FORCE)')
            for role in roles:
                conn.exec_driver_sql(f'DROP ROLE "{role}"')
        admin.dispose()


def values():
    return access._bootstrap_values(dict(subject=SUBJECT,email=EMAIL,name="Synthetic Admin",
        tenant="Synthetic Company",slug="synthetic-company",factory="Synthetic Factory"))


@pytest.mark.integration
def test_real_pg_runtime_grants_bootstrap_and_rls(isolated_db):
    engine,name=isolated_db
    # Plan is read-only; no grants/policies are created.
    with engine.connect() as conn,conn.begin() as tx:
        access._role_and_schema(conn,name,False)
        assert access._grants(conn,False)["state"]=="ready_to_grant"
        assert conn.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on"
        assert access._runtime_policy_state(conn)=="absent"
        tx.rollback()
    with engine.begin() as conn:
        access._role_and_schema(conn,name,True)
        assert access._grants(conn,True)=={"state":"runtime_ready","changed":True}
        assert prepare._inspect(conn)=="prepared"
        assert len(policy.EXPECTED_POLICIES)==45
    with engine.begin() as conn:
        access._role_and_schema(conn,name,True)
        assert access._grants(conn,True)=={"state":"runtime_ready","changed":False}
        result=access._bootstrap(conn,values())
        assert result["role_count"]==8
        assert access._query(conn,"SELECT count(*) FROM public.profiles WHERE is_platform_admin").scalar_one()==1
        assert access._query(conn,"SELECT count(*) FROM public.tenants").scalar_one()==1
        assert access._query(conn,"SELECT count(*) FROM public.factories").scalar_one()==1
        assert access._query(conn,"SELECT count(*) FROM public.roles").scalar_one()==8
        assert access._query(conn,"SELECT count(*) FROM public.audit_logs").scalar_one()==1
    with pytest.raises(access.AccessError,match="first_admin_requires_empty_candidate"):
        with engine.begin() as conn:
            access._bootstrap(conn,values())
    with engine.begin() as conn:
        conn.exec_driver_sql("SET LOCAL ROLE erp_runtime")
        assert conn.exec_driver_sql("SELECT count(*) FROM public.profiles").scalar_one()==1
        conn.exec_driver_sql("INSERT INTO public.profiles(id,email,is_active,is_platform_admin,created_at) VALUES ('ordinary','o@example.invalid',true,false,now())")
    for statement in (
        "INSERT INTO public.profiles(id,email,is_active,is_platform_admin,created_at) VALUES ('forbidden','x@example.invalid',true,true,now())",
        "DELETE FROM public.profiles WHERE id='ordinary'",
        "UPDATE public.profiles SET is_platform_admin=true WHERE id='ordinary'",
        "UPDATE public.tenant_memberships SET role_id='forbidden'",
        "TRUNCATE public.telemetry",
    ):
        with pytest.raises(DBAPIError):
            with engine.begin() as conn:
                conn.exec_driver_sql("SET LOCAL ROLE erp_runtime")
                conn.exec_driver_sql(statement)
    with engine.begin() as conn:
        conn.exec_driver_sql("SET LOCAL ROLE authenticated")
        assert conn.exec_driver_sql("SELECT count(*) FROM public.profiles").scalar_one()==0
    with pytest.raises(DBAPIError):
        with engine.begin() as conn:
            conn.exec_driver_sql("SET LOCAL ROLE anon")
            conn.exec_driver_sql("SELECT * FROM public.profiles")


@pytest.mark.integration
def test_real_pg_refuses_excess_grant_and_rolls_back_atomic_permissions(isolated_db):
    engine,name=isolated_db
    with pytest.raises(access.AccessError,match="unexpected_effective_table_privilege"):
        with engine.begin() as conn:
            conn.exec_driver_sql("GRANT DELETE ON public.telemetry TO erp_runtime")
            access._role_and_schema(conn,name,True)
            access._grants(conn,True)
    with engine.begin() as conn:
        assert access._runtime_policy_state(conn)=="absent"
        assert not conn.exec_driver_sql("SELECT has_table_privilege('erp_runtime','public.telemetry','DELETE')").scalar_one()
    with pytest.raises(RuntimeError,match="synthetic rollback"):
        with engine.begin() as conn:
            access._role_and_schema(conn,name,True)
            access._grants(conn,True)
            raise RuntimeError("synthetic rollback")
    with engine.begin() as conn:
        assert access._runtime_policy_state(conn)=="absent"
        assert not conn.exec_driver_sql("SELECT has_table_privilege('erp_runtime','public.telemetry','INSERT')").scalar_one()

@pytest.mark.integration
def test_profile_deactivation_revokes_existing_data_api_session(isolated_db):
    engine, _ = isolated_db
    with engine.begin() as conn:
        sql = conn.exec_driver_sql
        sql("""CREATE OR REPLACE FUNCTION auth.uid() RETURNS uuid LANGUAGE sql STABLE
               AS $$ SELECT current_setting('request.jwt.claim.sub')::uuid $$""")
        conn.execute(text("SELECT set_config('request.jwt.claim.sub', :uid, true)"),
                     {"uid": str(uuid4())})
        sql("""INSERT INTO profiles(id,is_active,is_platform_admin,created_at)
               VALUES (auth.uid()::text,true,false,now())""")
        sql("""INSERT INTO tenants VALUES ('a','A','a',true,now()),('b','B','b',true,now())""")
        sql("INSERT INTO roles VALUES ('viewer','a','viewer','Viewer',false)")
        sql("""INSERT INTO tenant_memberships
               VALUES ('a',auth.uid()::text,'viewer','active',NULL,now())""")
        for factory in ('a1', 'a2', 'b1'):
            params = {"tenant": factory[0], "factory": factory, "mid": str(uuid4())}
            for statement in (
                """INSERT INTO factories VALUES (:factory,:tenant,:factory,'UTC',true,now())""",
                """INSERT INTO gateways(id,tenant_id,factory_id,name,created_at)
                   VALUES (:factory,:tenant,:factory,'gateway',now())""",
                """INSERT INTO machines(id,tenant_id,factory_id,gateway_id,name,machine_type,is_active,created_at)
                   VALUES (:factory,:tenant,:factory,:factory,'oven','oven',true,now())""",
                """INSERT INTO telemetry(message_id,tenant_id,factory_id,gateway_id,machine_id,
                                         timestamp,received_at,source,quality,values_json)
                   VALUES (:mid,:tenant,:factory,:factory,:factory,now(),now(),'simulation','GOOD','{}')""",
            ):
                conn.execute(text(statement), params)
        sql("INSERT INTO factory_access VALUES ('a','a1',auth.uid()::text,'viewer')")

        def check_scope(expected, self_rows=1):
            sql("SET LOCAL ROLE authenticated")
            for table, column in (("factories", "id"), ("machines", "factory_id"),
                                  ("telemetry", "factory_id")):
                assert sql(f"SELECT {column} FROM {table} ORDER BY 1").scalars().all() == expected
            for table in ("profiles", "tenant_memberships"):
                assert sql(f"SELECT count(*) FROM {table}").scalar_one() == self_rows
            assert not sql("SELECT has_table_privilege('telemetry','INSERT')").scalar_one()
            sql("RESET ROLE")

        check_scope(["a1"])
        # The telemetry predicate must not invoke the security definer once
        # per reading. Check PostgreSQL's plan, not a wall-clock threshold.
        sql("SET LOCAL ROLE authenticated")
        plan = sql("EXPLAIN (FORMAT JSON) SELECT factory_id FROM telemetry").scalar_one()
        assert "erp_can_access_factory" not in plan[0]["Plan"].get("Filter", "")
        assert "factories" in json.dumps(plan)
        sql("RESET ROLE")
        sql("UPDATE profiles SET is_active=false")
        check_scope([], self_rows=0)
        sql("UPDATE profiles SET is_active=true")
        sql("UPDATE roles SET code='tenant_admin'")
        check_scope(["a1", "a2"])
        sql("UPDATE tenant_memberships SET status='suspended'")
        check_scope([])
        sql("UPDATE tenant_memberships SET status='active'")
        sql("UPDATE tenants SET is_active=false WHERE id='a'")
        check_scope([])
        sql("UPDATE tenants SET is_active=true")
        sql("UPDATE profiles SET is_active=false")
        check_scope([], self_rows=0)
        sql("UPDATE profiles SET is_platform_admin=true")
        check_scope([], self_rows=0)
        sql("UPDATE profiles SET is_active=true")
        check_scope(["a1", "a2", "b1"])
