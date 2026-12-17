"""Activation tests: synthetic credentials, clean frontend build, disposable PG."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from backend.scripts import candidate_server, supabase_activate as activation
from backend.scripts import supabase_access as access, supabase_candidate as candidate
from backend.scripts import supabase_prepare as prepare
from backend.tests.test_supabase_access import isolated_db, values, CI_URL

REF="abcdefghijklmnopqrst"
HOST=f"db.{REF}.supabase.co"
ORIGIN="https://erp.customer.example"
PORT=8100


@pytest.fixture
def raw(tmp_path,monkeypatch):
    for key in ("SUPABASE_URL","SUPABASE_PROJECT_REF","VITE_SUPABASE_URL","DATABASE_URL",
                "ERPSON_SUPABASE_PROJECT_REF","SUPABASE_DB_URL","ERPSON_ACTIVE_SUPABASE_REF",
                "PGHOSTADDR","PGSERVICE","PGSERVICEFILE"):
        monkeypatch.delenv(key,raising=False)
    ca=tmp_path/"ca.pem"
    ca.write_text("synthetic certificate")
    return dict(project_ref=REF,url=f"https://{REF}.supabase.co",db_host=HOST,
        publishable="sb_publishable_synthetic_test_activation",
        secret="sb_secret_synthetic_test_activation",
        database_url=f"postgresql://erp_runtime:synthetic-db-password@{HOST}:5432/postgres",
        ca=str(ca))


@pytest.mark.parametrize("origin",["http://erp.example","https://a","https://user:pass@erp.example",
    "https://erp.example/path","https://erp.example?x=1","https://erp.example:8443","https://127.0.0.1",
    "https://other.supabase.co","https://a.local"])
def test_bad_https_origin(origin):
    with pytest.raises(activation.ActivationError):
        activation.validate_origin(origin)


def test_wrong_target_confirmation_never_connects(raw,monkeypatch):
    monkeypatch.setattr(activation,"runtime_preflight",lambda *_:pytest.fail("unexpected network"))
    assert not activation.activate(raw,ORIGIN,PORT,"wrong",run=True)["ok"]
    monkeypatch.setenv("SUPABASE_URL",raw["url"])
    assert activation.activate(raw,ORIGIN,PORT,f"PLAN {REF} {ORIGIN} {PORT}")["error"]=="active_project_protected"
    protected={k:v.replace(REF,prepare.PROTECTED_REF) for k,v in raw.items()}
    assert activation.activate(protected,ORIGIN,PORT,
        f"PLAN {prepare.PROTECTED_REF} {ORIGIN} {PORT}")["error"]=="original_test_project_protected"


def test_plan_never_starts_child_and_does_not_mutate_environment(raw,monkeypatch):
    monkeypatch.setattr(activation,"runtime_preflight",lambda cfg:{"schema_checks_passed":True})
    monkeypatch.setattr(activation,"serve",lambda *_:pytest.fail("plan started server"))
    before=dict(os.environ)
    result=activation.activate(raw,ORIGIN,PORT,f"PLAN {REF} {ORIGIN} {PORT}")
    assert result["ok"] and result["state"]=="ready_for_isolated_launch"
    assert not result["server_reached_readiness"] and not result["active_configuration_changed"]
    assert dict(os.environ)==before


def test_activation_preflight_failure_redacts_and_never_launches(raw,monkeypatch):
    def fail(_):
        raise RuntimeError(raw["secret"]+" "+raw["database_url"])
    monkeypatch.setattr(activation,"runtime_preflight",fail)
    monkeypatch.setattr(activation,"serve",lambda *_:pytest.fail("failed guard started server"))
    result=activation.activate(raw,ORIGIN,PORT,f"ACTIVATE {REF} {ORIGIN} {PORT}",run=True)
    assert not result["ok"] and result["stage"]=="runtime_preflight"
    assert raw["secret"] not in json.dumps(result) and raw["database_url"] not in json.dumps(result)


def artifact(tmp_path,cfg):
    dist=tmp_path/"dist";dist.mkdir()
    (dist/"index.html").write_text("<html>candidate</html>",encoding="utf-8")
    (dist/"bundle.js").write_text(f"const config=['{cfg.url}','{cfg.publishable}']",encoding="utf-8")
    return dist


def test_split_child_environments_and_strict_binding(raw,tmp_path):
    cfg=candidate.validate(raw)
    parent={"PATH":"/usr/bin","DATABASE_URL":"active","SUPABASE_SECRET_KEY":"old-secret",
        "VITE_SUPABASE_URL":"old-url","GATEWAY_TOKEN":"old-token","PGHOSTADDR":"bad",
        "ERPSON_CLOUD_TEST_ENABLE":"1","VITE_LEAK":"secret","HTTP_PROXY":"http://bad"}
    public=activation.frontend_env(cfg,parent)
    assert public=={"PATH":"/usr/bin","VITE_APP_ENV":"cloud","VITE_SIM_CONTROL_ENABLED":"false",
        "VITE_SUPABASE_URL":cfg.url,"VITE_SUPABASE_PUBLISHABLE_KEY":cfg.publishable}
    assert raw["secret"] not in str(public) and "synthetic-db-password" not in str(public)
    dist=artifact(tmp_path,cfg)
    env=activation.backend_env(cfg,origin=ORIGIN,port=PORT,dist=dist,ready_file=tmp_path/"started",source=parent)
    assert all(key not in env for key in ("GATEWAY_TOKEN","PGHOSTADDR","ERPSON_CLOUD_TEST_ENABLE","VITE_LEAK","HTTP_PROXY"))
    dsn=make_url(env["DATABASE_URL"])
    assert dsn.drivername=="postgresql+psycopg" and dsn.query=={"sslmode":"verify-full","sslrootcert":cfg.ca}
    assert env["APP_ENV"]=="production" and env["MQTT_INGESTION_ENABLED"]=="false"
    selected,origin,port,*_=candidate_server.child_settings(env)
    assert selected.project_ref==REF and origin==ORIGIN and port==PORT
    for change in ({"APP_ENV":"demo"},{"DATABASE_URL":"sqlite:///local.db"},{"SUPABASE_JWT_ISSUER":"https://other.example/auth/v1"},
                   {"MQTT_INGESTION_ENABLED":"true"},{"ERPSON_CLOUD_TEST_ENABLE":"1"},{"ERPSON_DB_MAX_OVERFLOW":"10"}):
        with pytest.raises((activation.ActivationError,candidate.InvalidCandidate)):
            candidate_server.child_settings({**env,**change})


def test_frontend_source_stage_excludes_env_and_secrets(raw,tmp_path):
    source=tmp_path/"src-root";source.mkdir()
    for name in activation.FRONTEND_FILES:
        (source/name).write_text("fixture")
    (source/".env.local").write_text(raw["secret"])
    (source/"src").mkdir();(source/"src"/"main.ts").write_text("fixture")
    dest=tmp_path/"stage"
    activation.stage_frontend(source,dest)
    assert not (dest/".env.local").exists()
    assert (dest/"src"/"main.ts").exists()
    (source/"src"/".env.production").write_text("not allowed")
    with pytest.raises(activation.ActivationError,match="unsafe_frontend_source"):
        activation.stage_frontend(source,tmp_path/"stage2")


def test_frontend_artifact_binding_and_credential_detection(raw,tmp_path):
    cfg=candidate.validate(raw)
    dist=artifact(tmp_path,cfg)
    activation.verify_frontend(cfg,dist)
    (dist/"bundle.js").write_text("wrong project")
    with pytest.raises(activation.ActivationError,match="frontend_candidate_binding_missing"):
        activation.verify_frontend(cfg,dist)
    (dist/"bundle.js").write_text(f"{cfg.url} {cfg.publishable} {cfg.secret}")
    with pytest.raises(activation.ActivationError,match="server_credential_in_frontend_output"):
        activation.verify_frontend(cfg,dist)


def test_mount_serves_same_origin_api_and_public_assets_only(raw,tmp_path):
    cfg=candidate.validate(raw)
    dist=artifact(tmp_path,cfg)
    (tmp_path/"ca-secret-marker").write_text("not public")
    app=FastAPI()
    @app.get("/api/ping")
    def ping(): return {"ok":True}
    candidate_server.mount_frontend(app,dist,ORIGIN)
    with TestClient(app,base_url="http://127.0.0.1") as client:
        assert client.get("/").status_code==200
        assert client.get("/api/ping").json()=={"ok":True}
        assert client.get("/bundle.js").status_code==200
        assert client.get("/ca-secret-marker").status_code==404
        assert client.get("/openapi.json").status_code==404
        assert client.get("/",headers={"Host":"attacker.example"}).status_code==400


def test_server_startup_marker_only_after_actual_server_started(tmp_path,monkeypatch):
    import uvicorn
    fake=SimpleNamespace(started=False)
    async def serve():
        fake.started=True
        await asyncio.sleep(.1)
    fake.serve=serve
    monkeypatch.setattr(uvicorn,"Server",lambda _:fake)
    marker=tmp_path/"ready"
    assert asyncio.run(candidate_server.run_server(FastAPI(),PORT,marker))==0 and marker.exists()
    fake.started=False
    async def fail(): return None
    fake.serve=fail
    blocked=tmp_path/"blocked"
    assert asyncio.run(candidate_server.run_server(FastAPI(),PORT,blocked))==2 and not blocked.exists()


@pytest.mark.integration
def test_real_runtime_activation_readonly_and_budget(isolated_db):
    engine,name=isolated_db
    with engine.begin() as conn:
        access._role_and_schema(conn,name,True)
        access._grants(conn,True)
        access._bootstrap(conn,values())
        conn.exec_driver_sql("ALTER ROLE erp_runtime CONNECTION LIMIT 10 PASSWORD 'activation-ci-only-password'")
    runtime=create_engine(make_url(CI_URL).set(username="erp_runtime",password="activation-ci-only-password",
                         database=name),poolclass=NullPool)
    try:
        with runtime.connect() as conn,conn.begin() as tx:
            identity,report=activation.verify_runtime(conn,expected_database=name)
            assert identity==(values()["subject"],values()["email"])
            assert report["runtime_policies_verified"] and report["runtime_connection_limit"]==10
            assert conn.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on"
            tx.rollback()
        with engine.begin() as conn:
            conn.exec_driver_sql("ALTER ROLE erp_runtime CONNECTION LIMIT 3")
        with pytest.raises(activation.ActivationError,match="runtime_role_connection_budget_insufficient"):
            with runtime.begin() as conn:
                activation.verify_runtime(conn,expected_database=name)
    finally:
        runtime.dispose()


@pytest.mark.integration
def test_real_isolated_frontend_build_with_public_values_only(raw,tmp_path):
    # The standard CI already installs Node and npm dependencies; this separate
    # staging build does not consume active .env or actual Supabase credentials.
    if os.getenv("ERPSON_PG_TEST_ENABLE")!="1" or os.getenv("ERPSON_PG_TEST_URL")!=CI_URL:
        pytest.skip("isolated CI frontend build")
    cfg=candidate.validate(raw)
    dist=activation.build_frontend(cfg,tmp_path)
    assert (dist/"index.html").is_file()
    activation.verify_frontend(cfg,dist)
