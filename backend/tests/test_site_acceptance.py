"""Synthetic and disposable PostgreSQL pilot acceptance evidence."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

from backend.scripts import supabase_access as access
from backend.scripts import supabase_gateway_register as registry
from backend.scripts import site_acceptance as audit
from backend.tests.test_supabase_access import isolated_db, values, CI_URL
from backend.tests.test_supabase_activate import raw, REF, ORIGIN
from backend.tests.test_supabase_gateway_register import manifest, TOKEN, OTHER_TOKEN
from backend.tests.test_supabase_service import pkg


def test_wrong_candidate_or_confirmation_never_connects(raw,tmp_path,monkeypatch):
    root,opened=pkg(raw,tmp_path,monkeypatch)
    m=manifest()
    monkeypatch.setattr(audit,"create_engine",lambda *_a,**_kw:pytest.fail("DB connection attempted"))
    result=audit.accept(raw,root,m,TOKEN,"wrong")
    assert not result["ok"] and result["error"]=="candidate_release_registry_target_mismatch"
    m["backend_url"]=ORIGIN
    result=audit.accept(raw,root,m,TOKEN,"wrong")
    assert not result["ok"] and result["error"]=="exact_acceptance_confirmation_required"
    assert TOKEN not in json.dumps(result) and raw["secret"] not in json.dumps(result)


def test_public_gateway_verification_only_uses_exact_https_principal(monkeypatch):
    m=manifest()
    m["backend_url"]=ORIGIN
    p={k:m[k] for k in ("tenant_id","factory_id","gateway_id")}
    real=httpx.Client
    calls=[]
    def handler(req):
        calls.append(req.url.path)
        assert str(req.url)==ORIGIN+"/api/gateway/verify"
        assert req.method=="POST" and req.headers["X-Gateway-Token"]==TOKEN
        assert json.loads(req.content)==p
        assert "Authorization" not in req.headers and "apikey" not in req.headers
        return httpx.Response(200,json={"authorized":True,**p})
    def factory(**kw):
        assert kw["verify"] and not kw["follow_redirects"] and not kw["trust_env"]
        return real(transport=httpx.MockTransport(handler),**kw)
    monkeypatch.setattr(audit.httpx,"Client",factory)
    audit.verify_http_gateway(ORIGIN,m,TOKEN)
    assert calls==["/api/gateway/verify"]


@pytest.mark.integration
def test_actual_runtime_readonly_evidence_and_stale_or_mismatching_rejection(isolated_db,monkeypatch):
    from backend.app import main
    engine,name=isolated_db
    with engine.begin() as conn:
        access._role_and_schema(conn,name,True)
        access._grants(conn,True)
        base=access._bootstrap(conn,values())
        conn.exec_driver_sql("ALTER ROLE erp_runtime CONNECTION LIMIT 12 PASSWORD 'site-evidence-ci-only-password'")
    m=registry.validate_manifest(manifest(tenant=base["tenant_id"],factory=base["factory_id"]),REF)
    hashed=registry.token_digest(TOKEN)
    with engine.begin() as conn:
        assert registry.register(conn,m,apply=True,token_hash=hashed,expected_database=name)["changed"]
    runtime=create_engine(make_url(CI_URL).set(username="erp_runtime",password="site-evidence-ci-only-password",
                         database=name),poolclass=NullPool,hide_parameters=True)
    def inspect():
        with runtime.connect() as conn,conn.begin() as tx:
            result=audit.inspect_db(conn,m,hashed,90,expected_database=name)
            assert conn.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on"
            tx.rollback()
            return result
    try:
        before=inspect()
        assert not before["database_evidence_passed"] and not before["heartbeat_passed"]
        monkeypatch.setattr(main,"APP_ENV","production")
        monkeypatch.setattr(main,"SessionLocal",sessionmaker(bind=runtime,expire_on_commit=False))
        p={k:m[k] for k in ("tenant_id","factory_id","gateway_id")}
        mid=m["machines"][0]["machine_id"]
        body={**p,"schema_version":1,"message_id":str(uuid4()),"machine_id":mid,
              "timestamp":datetime.now(timezone.utc).isoformat(),"source":"opcua","quality":"GOOD",
              "values":{"temperature_actual":600,"alarm_active":False}}
        headers={"X-Gateway-Token":TOKEN}
        with TestClient(main.app) as client:
            heartbeat=client.post("/api/gateway/heartbeat",json={**p,"pending_count":1},headers=headers)
            assert heartbeat.status_code==200 and heartbeat.json()["accepted"]
            persisted=client.post("/api/telemetry/ingest/batch",json={"messages":[body]},headers=headers)
            assert persisted.status_code==200 and persisted.json()["results"][0]["status"]=="inserted"
        live=inspect()
        assert live["database_evidence_passed"] and live["heartbeat_passed"] and live["pending_count"]==1
        assert live["machines"]==[{"machine_id":mid,"passed":True,"reason":"fresh_matching_opcua_evidence"}]
        with engine.connect() as conn:
            for table in ("telemetry","telemetry_ingestion_receipts","machine_latest_values","gateway_health"):
                assert conn.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()==1
        with pytest.raises(audit.AcceptanceError,match="gateway_scope_or_token_mismatch"):
            with runtime.begin() as conn:
                audit.inspect_db(conn,m,registry.token_digest(OTHER_TOKEN),90,expected_database=name)
        with engine.begin() as conn:
            conn.exec_driver_sql("UPDATE public.telemetry SET received_at=now()-interval '5 minutes'")
        assert not inspect()["database_evidence_passed"]
        with engine.begin() as conn:
            conn.exec_driver_sql("UPDATE public.telemetry SET received_at=now()")
            conn.exec_driver_sql("UPDATE public.machine_latest_values SET quality='BAD'")
        assert not inspect()["database_evidence_passed"]
        with engine.begin() as conn:
            conn.exec_driver_sql("UPDATE public.machine_latest_values SET quality='GOOD'")
            conn.exec_driver_sql("UPDATE public.gateway_health SET details_json=jsonb_set(details_json,'{error_queue}','1')")
        result=inspect()
        assert not result["database_evidence_passed"] and not result["heartbeat_passed"]
    finally:
        runtime.dispose()
