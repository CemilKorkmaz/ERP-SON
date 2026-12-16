"""Secret-free candidate validation tests; no network or active database."""
from copy import deepcopy
import json

import pytest
import httpx

from backend.scripts import supabase_candidate as candidate

REF="abcdefghijklmnopqrst"
OTHER="zyxwvutsrqponmlkjihg"
PUBLIC="sb_publishable_synthetic_test_only"
SECRET="sb_secret_synthetic_test_only"
PASSWORD="synthetic-password"
HOST=f"db.{REF}.supabase.co"


@pytest.fixture
def raw(tmp_path):
    ca=tmp_path/"ca.pem"
    ca.write_text("synthetic fixture")
    return {"project_ref":REF,"url":f"https://{REF}.supabase.co","db_host":HOST,
            "publishable":PUBLIC,"secret":SECRET,"ca":str(ca),
            "database_url":f"postgresql+psycopg://erp_runtime:{PASSWORD}@{HOST}:5432/postgres?sslmode=verify-full"}


@pytest.mark.parametrize("changes",[
    {"url":f"https://{OTHER}.supabase.co"},
    {"url":f"https://{REF}.supabase.co.attacker.example"},
    {"publishable":SECRET},
    {"secret":PUBLIC},
    {"db_host":"localhost"},
    {"database_url":f"postgresql://postgres:{PASSWORD}@{HOST}:5432/postgres"},
    {"database_url":f"postgresql://erp_runtime:{PASSWORD}@{HOST}:6543/postgres"},
    {"database_url":f"postgresql://erp_runtime:{PASSWORD}@{HOST}:5432/postgres?sslmode=require"},
    {"database_url":f"postgresql://erp_runtime:{PASSWORD}@{HOST}:5432/postgres?host=evil.example"},
    {"database_url":f"postgresql://erp_runtime:{PASSWORD}@{HOST}:5432/postgres?options=-cfoo"},
    {"db_host":f"db.{OTHER}.supabase.co","database_url":f"postgresql://erp_runtime:{PASSWORD}@db.{OTHER}.supabase.co:5432/postgres"},
    {"db_host":"aws-0-eu-west-1.pooler.supabase.com","database_url":f"postgresql://erp_runtime.{OTHER}:{PASSWORD}@aws-0-eu-west-1.pooler.supabase.com:5432/postgres"},
])
def test_bad_candidate_never_connects(raw,changes,monkeypatch):
    monkeypatch.setattr(candidate,"probe_api",lambda _:pytest.fail("unexpected network"))
    monkeypatch.setattr(candidate,"probe_database",lambda _:pytest.fail("unexpected DB"))
    raw.update(changes)
    report=candidate.check(raw)
    assert report["ok"] is False and report["stage"]=="configuration"
    assert SECRET not in json.dumps(report) and PASSWORD not in json.dumps(report)


def test_pooler_binding_and_repr(raw):
    host="aws-0-eu-west-1.pooler.supabase.com"
    raw.update(db_host=host,database_url=f"postgresql://erp_runtime.{REF}:{PASSWORD}@{host}:5432/postgres")
    parsed=candidate.validate(raw)
    assert parsed.db_host==host
    assert SECRET not in repr(parsed) and PASSWORD not in repr(parsed) and PUBLIC not in repr(parsed)


def test_api_scoped_keys_and_no_redirect(raw,monkeypatch):
    original=httpx.Client
    seen=[]
    def handle(request):
        assert request.method=="GET" and request.url.host==f"{REF}.supabase.co"
        seen.append(request.url.path)
        if request.url.path.endswith("/settings"):
            assert request.headers["apikey"]==PUBLIC
            return httpx.Response(200,json={"external":{}})
        if request.url.path.endswith("/jwks.json"):
            assert "apikey" not in request.headers
            return httpx.Response(200,json={"keys":[{"kty":"RSA","kid":"fixture","n":"abc","e":"AQAB"}]})
        assert request.headers["apikey"]==SECRET
        assert request.url.params["per_page"]=="1"
        return httpx.Response(200,json={"users":[{"email":"private-fixture@example.invalid"}]})
    def client(**kwargs):
        assert not kwargs["follow_redirects"] and not kwargs["trust_env"]
        return original(transport=httpx.MockTransport(handle),**kwargs)
    monkeypatch.setattr(candidate.httpx,"Client",client)
    result=candidate.probe_api(candidate.validate(raw))
    assert len(seen)==3 and all(result.values())
    assert "private-fixture" not in json.dumps(result)


def test_redirect_is_rejected(raw,monkeypatch):
    original=httpx.Client
    def handle(request):
        assert request.url.host==f"{REF}.supabase.co"
        return httpx.Response(302,headers={"Location":"https://example.invalid"})
    monkeypatch.setattr(candidate.httpx,"Client",lambda **kw:original(transport=httpx.MockTransport(handle),**kw))
    result=candidate.check(raw)
    assert result["stage"]=="supabase_api" and not result["ok"]


def test_driver_error_redaction(raw,monkeypatch):
    monkeypatch.setattr(candidate,"probe_api",lambda _:{"auth_settings_read":True})
    def broken(_): raise RuntimeError(f"{SECRET} {PASSWORD} {PUBLIC}")
    monkeypatch.setattr(candidate,"probe_database",broken)
    result=candidate.check(raw)
    assert not result["ok"] and result["stage"]=="database"
    assert all(v not in json.dumps(result) for v in (SECRET,PASSWORD,PUBLIC))


def test_candidate_never_switches_active_environment(raw,monkeypatch):
    monkeypatch.setenv("DATABASE_URL","active-test-configuration")
    monkeypatch.setenv("SUPABASE_URL","https://existing.example.invalid")
    monkeypatch.setattr(candidate,"probe_api",lambda _:{"auth_settings_read":True})
    monkeypatch.setattr(candidate,"probe_database",lambda _:{"schema_checks_passed":True})
    import os
    before=dict(os.environ)
    report=candidate.check(raw)
    assert report["ok"] and dict(os.environ)==before
    assert all(report[k] is False for k in ("active_configuration_changed","writes_performed","migrations_run","credentials_saved"))


class FakeCursor:
    def __init__(self,unsafe=False,missing=False):
        self.statements=[];self.unsafe=unsafe;self.missing=missing
    def __enter__(self): return self
    def __exit__(self,*_): pass
    def execute(self,sql): self.statements.append(sql)
    def fetchone(self):
        sql=self.statements[-1]
        if "FROM pg_roles" in sql: return ("erp_runtime",self.unsafe,False,False,False,False,False,False)
        if "to_regclass" in sql: return ("telemetry_id_seq",)
        return (True,)
    def fetchall(self):
        if "alembic_version" in self.statements[-1]:
            return [(candidate.EXPECTED_REVISION,)]
        tables=sorted(candidate.TABLES)
        if self.missing: tables=tables[:-1]
        return [(t,True,False,True) for t in tables]+[("alembic_version",False,False,True)]


class FakeConnection:
    def __init__(self,cur): self.cur=cur;self.rolled_back=False
    def __enter__(self): return self
    def __exit__(self,*_): pass
    def cursor(self): return self.cur
    def rollback(self): self.rolled_back=True


@pytest.mark.parametrize("missing",[False,True])
def test_read_only_schema_inventory(raw,monkeypatch,missing):
    cur=FakeCursor(missing=missing);conn=FakeConnection(cur)
    def connect(**kw):
        assert kw["sslmode"]=="verify-full" and kw["sslrootcert"]==raw["ca"]
        assert kw["host"]==HOST and kw["user"]=="erp_runtime" and kw["password"]==PASSWORD
        assert "default_transaction_read_only=on" in kw["options"]
        return conn
    monkeypatch.setattr(candidate.psycopg,"connect",connect)
    result=candidate.probe_database(candidate.validate(raw))
    assert conn.rolled_back and cur.statements[0]=="SET TRANSACTION READ ONLY"
    assert all(s.startswith(("SELECT","SET TRANSACTION READ ONLY")) for s in cur.statements)
    assert result["schema_checks_passed"] is not missing


def test_unsafe_role_rejected_before_inventory(raw,monkeypatch):
    conn=FakeConnection(FakeCursor(unsafe=True))
    monkeypatch.setattr(candidate.psycopg,"connect",lambda **_:conn)
    with pytest.raises(candidate.InvalidCandidate,match="unsafe_runtime_role"):
        candidate.probe_database(candidate.validate(raw))
    assert len(conn.cur.statements)==2
