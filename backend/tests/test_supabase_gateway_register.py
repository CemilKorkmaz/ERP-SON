"""Candidate registration, nonsecret draft import, and real disposable PG ingest."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import json
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

from backend.scripts import supabase_access as access
from backend.scripts import supabase_candidate as candidate
from backend.scripts import supabase_prepare as prepare
from backend.scripts import supabase_gateway_register as reg
from backend.tests.test_supabase_access import raw, isolated_db, values, REF, ADMIN, CI_URL
from windows.commissioning import read_draft, validate

TOKEN="synthetic_ci_random_gateway_token_not_for_real_use_1234"
OTHER_TOKEN="different_ci_gateway_token_not_for_real_use_5678"


def manifest(*,tenant=None,factory=None):
    return dict(project_ref=REF,tenant_id=tenant or str(uuid4()),factory_id=factory or str(uuid4()),
        gateway_id=str(uuid4()),gateway_name="Test gateway",plc_id=str(uuid4()),plc_name="Test PLC",
        backend_url="https://erp.factory.example",endpoint="opc.tcp://192.0.2.10:4840",
        application_uri="urn:forgeos:test-gateway",poll_interval_seconds=2,
        machines=[{"machine_id":str(uuid4()),"name":"Test furnace","machine_type":"aluminum_melting_furnace",
                   "tags":[{"name":"temperature_actual","node_id":"ns=2;s=Temp"},
                           {"name":"alarm_active","node_id":"ns=2;s=Alarm"}]}])


def confirmation(m,apply=False):
    return f"{'REGISTER' if apply else 'PLAN REGISTER'} {m['project_ref']} {m['gateway_id']} {reg.digest(m)}"


@pytest.mark.parametrize("mutate",[
    lambda m:m.update(project_ref="zyxwvutsrqponmlkjihg"),
    lambda m:m.update(gateway_id=m["factory_id"]),
    lambda m:m.update(backend_url="http://erp.factory.example"),
    lambda m:m.update(endpoint="opc.tcp://user:pass@192.0.2.10:4840"),
    lambda m:m.update(token="not allowed"),
    lambda m:m["machines"][0].update(tags=[{"name":"unknown","node_id":"ns=2;s=X"}]),
    lambda m:m["machines"][0]["tags"][1].update(node_id="ns=2;s=Temp"),
    lambda m:m["machines"][0]["tags"][0].update(node_id="ns=2;s="+("x"*501)),
    lambda m:m.update(application_uri="urn:bad uri"),
])
def test_manifest_rejects_unsafe_input(mutate):
    m=manifest()
    mutate(m)
    with pytest.raises((reg.RegistrationError,reg.activate.ActivationError)):
        reg.validate_manifest(m,REF)


def test_guard_and_exact_confirmation_no_network(raw,monkeypatch):
    monkeypatch.setattr(candidate,"probe_api",lambda *_:pytest.fail("network used"))
    m=manifest()
    assert reg.setup(raw,m,ADMIN,"wrong",apply=True,token=TOKEN)["error"]=="exact_manifest_confirmation_required"
    assert reg.setup(raw,m,ADMIN,confirmation(m,True),apply=True,token="short")["error"]=="strong_random_gateway_token_required"
    assert reg.setup(raw,m,ADMIN.replace(REF,"zyxwvutsrqponmlkjihg"),confirmation(m))["error"]=="admin_connection_must_match_candidate"
    protected={k:v.replace(REF,prepare.PROTECTED_REF) for k,v in raw.items()}
    m["project_ref"]=prepare.PROTECTED_REF
    assert reg.setup(protected,m,ADMIN.replace(REF,prepare.PROTECTED_REF),confirmation(m))["error"]=="original_test_project_protected"


def test_failed_preflight_does_not_leak_secrets(raw,monkeypatch):
    def fail(_): raise RuntimeError(raw["secret"]+ADMIN+TOKEN)
    monkeypatch.setattr(candidate,"probe_api",fail)
    m=manifest()
    result=reg.setup(raw,m,ADMIN,confirmation(m,True),apply=True,token=TOKEN)
    assert not result["ok"] and result["commit_status"]=="not_attempted"
    assert all(secret not in json.dumps(result) for secret in (raw["secret"],ADMIN,TOKEN))


def test_draft_is_exact_windows_mapping_never_runtime_profile(tmp_path):
    m=reg.validate_manifest(manifest(),REF)
    path=tmp_path/"draft.json"
    reg.export_draft(path,m)
    obj=read_draft(path)
    assert obj==reg.draft_profile(m)
    assert obj["machines"][0]["machine_id"]==m["machines"][0]["machine_id"]
    assert obj["client_private_key"]=="" and obj["https_ca_file"] is None
    assert TOKEN not in path.read_text() and "credential_hash" not in path.read_text()
    with pytest.raises(ValueError): validate(path) # no certificates, cannot run
    with pytest.raises(FileExistsError): reg.export_draft(path,m)
    obj["token"]=TOKEN
    path.write_text(json.dumps(obj))
    with pytest.raises(ValueError): read_draft(path)
    obj.pop("token")
    obj["client_private_key"]="C:/secret.pem"
    path.write_text(json.dumps(obj))
    with pytest.raises(ValueError): read_draft(path)


def test_duplicate_manifest_and_draft_keys_blocked(tmp_path):
    path=tmp_path/"manifest.json"
    path.write_text('{"project_ref":"a","project_ref":"b"}')
    with pytest.raises(reg.RegistrationError,match="duplicate_manifest_key"):
        reg.read_manifest(path)
    with pytest.raises(ValueError,match="Duplicate draft key"):
        read_draft(path)


@pytest.mark.integration
def test_real_candidate_registration_readonly_rollback_and_scoped_ingestion(isolated_db,monkeypatch):
    from backend.app import main
    engine,name=isolated_db
    with engine.begin() as conn:
        access._role_and_schema(conn,name,True)
        access._grants(conn,True)
        base=access._bootstrap(conn,values())
        conn.exec_driver_sql("ALTER ROLE erp_runtime CONNECTION LIMIT 12 PASSWORD 'registration-ci-only-password'")
    m=reg.validate_manifest(manifest(tenant=base["tenant_id"],factory=base["factory_id"]),REF)
    hashed=reg.token_digest(TOKEN)
    with engine.connect() as conn,conn.begin() as tx:
        plan=reg.register(conn,m,apply=False,expected_database=name)
        assert plan["state"]=="ready_to_register" and not plan["changed"]
        assert conn.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on"
        tx.rollback()
    def count(table):
        with engine.connect() as conn:
            return conn.execute(text(f"SELECT count(*) FROM public.{table}")).scalar_one()
    assert all(count(t)==0 for t in ("gateways","plc_devices","machines","tags","tag_mappings","telemetry"))
    with engine.connect() as conn,conn.begin() as tx:
        assert reg.register(conn,m,apply=True,token_hash=hashed,expected_database=name)["changed"]
        tx.rollback()
    assert count("gateways")==0 and count("tags")==0
    original_query=reg._query
    def fail_midway(conn,sql,**params):
        if sql.startswith("INSERT INTO public.tag_mappings"):
            raise RuntimeError("synthetic failure after preceding inserts")
        return original_query(conn,sql,**params)
    with monkeypatch.context() as patch:
        patch.setattr(reg,"_query",fail_midway)
        with pytest.raises(RuntimeError,match="synthetic failure"):
            with engine.begin() as conn:
                reg.register(conn,m,apply=True,token_hash=hashed,expected_database=name)
    assert all(count(table)==0 for table in ("gateways","plc_devices","machines","tags","tag_mappings"))
    with engine.begin() as conn:
        applied=reg.register(conn,m,apply=True,token_hash=hashed,expected_database=name)
        assert applied["state"]=="registered" and applied["tag_count"]==2
    assert [count(t) for t in ("gateways","plc_devices","machines","tags","tag_mappings","telemetry")]==[1,1,1,2,2,0]
    with engine.begin() as conn:
        result=reg.register(conn,m,apply=True,token_hash=hashed,expected_database=name)
        assert result["state"]=="already_registered" and not result["changed"]
        assert conn.execute(text("SELECT credential_hash FROM public.gateways")).scalar_one()==hashed
        assert conn.execute(text("SELECT count(*) FROM public.audit_logs WHERE action='candidate.gateway_registered'")).scalar_one()==1
    with pytest.raises(reg.RegistrationError,match="existing_gateway_token_mismatch"):
        with engine.begin() as conn:
            reg.register(conn,m,apply=True,token_hash=reg.token_digest(OTHER_TOKEN),expected_database=name)
    altered=deepcopy(m)
    altered["machines"][0]["tags"][0]["node_id"]="ns=2;s=Other"
    with pytest.raises(reg.RegistrationError,match="existing_registry_differs"):
        with engine.begin() as conn:
            reg.register(conn,altered,apply=True,token_hash=hashed,expected_database=name)
    wrong=deepcopy(m)
    wrong["factory_id"]=str(uuid4())
    with pytest.raises(reg.RegistrationError,match="active_factory_scope_required"):
        with engine.begin() as conn:
            reg.register(conn,wrong,apply=True,token_hash=hashed,expected_database=name)
    second=manifest(tenant=m["tenant_id"],factory=m["factory_id"])
    with pytest.raises(reg.RegistrationError,match="gateway_token_already_in_use"):
        with engine.begin() as conn:
            reg.register(conn,second,apply=True,token_hash=hashed,expected_database=name)

    runtime=create_engine(make_url(CI_URL).set(username="erp_runtime",password="registration-ci-only-password",
                         database=name),poolclass=NullPool,hide_parameters=True)
    try:
        monkeypatch.setattr(main,"APP_ENV","production")
        monkeypatch.setattr(main,"SessionLocal",sessionmaker(bind=runtime,expire_on_commit=False))
        principal={k:m[k] for k in ("tenant_id","factory_id","gateway_id")}
        headers={"X-Gateway-Token":TOKEN}
        body={**principal,"schema_version":1,"message_id":str(uuid4()),"machine_id":m["machines"][0]["machine_id"],
              "timestamp":datetime.now(timezone.utc).isoformat(),"source":"opcua","quality":"GOOD",
              "values":{"temperature_actual":600,"alarm_active":False}}
        with TestClient(main.app) as client:
            assert client.post("/api/gateway/verify",json=principal,headers=headers).json()=={"authorized":True,**principal}
            assert client.post("/api/gateway/verify",json=principal,headers={"X-Gateway-Token":OTHER_TOKEN}).status_code==401
            assert client.post("/api/gateway/verify",json={**principal,"factory_id":str(uuid4())},headers=headers).status_code==401
            assert count("gateway_health")==0
            success=client.post("/api/telemetry/ingest/batch",json={"messages":[body]},headers=headers)
            assert success.status_code==200,success.json()
            assert success.json()["results"][0]["status"]=="inserted"
            repeat=client.post("/api/telemetry/ingest/batch",json={"messages":[body]},headers=headers)
            assert repeat.status_code==200 and repeat.json()["results"][0]["status"]=="duplicate"
            denied={**body,"message_id":str(uuid4()),"machine_id":str(uuid4())}
            rejected=client.post("/api/telemetry/ingest/batch",json={"messages":[denied]},headers=headers)
            assert rejected.status_code==200 and rejected.json()["results"][0]["status"]=="rejected"
            demo={**body,"message_id":str(uuid4()),"source":"simulation"}
            rejected=client.post("/api/telemetry/ingest/batch",json={"messages":[demo]},headers=headers)
            assert rejected.status_code==200 and rejected.json()["results"][0]["status"]=="rejected"
        assert count("telemetry")==count("telemetry_ingestion_receipts")==count("machine_latest_values")==1
    finally:
        runtime.dispose()
