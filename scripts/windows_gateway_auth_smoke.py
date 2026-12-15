"""Frozen EXE against the real authorization route and disposable HTTPS/SQLite."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time

import httpx
import uvicorn
from windows_commissioning_smoke import make_certificate

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def run(exe, report):
    evidence = {"passed": False}
    try:
        with tempfile.TemporaryDirectory(prefix="forgeos-auth-") as d:
            root = Path(d).resolve()
            db = root / "auth.sqlite3"
            # Explicitly disposable local DB. Only this fixture selects the production
            # authorization branch; there is no Supabase connection or user JWT.
            os.environ["DATABASE_URL"] = "sqlite:///" + db.as_posix()
            os.environ["APP_ENV"] = "local"
            from backend.app import main
            from backend.app.database import Base, engine, SessionLocal
            from backend.app.models import Tenant, Factory, Gateway
            if engine.url.get_backend_name() != "sqlite" or Path(engine.url.database).resolve() != db:
                raise RuntimeError("Not a disposable database")
            Base.metadata.create_all(engine)
            main.APP_ENV = "production"
            token = secrets.token_urlsafe(32)
            other_token = secrets.token_urlsafe(32)
            digest = lambda t: hashlib.sha256(t.encode()).hexdigest()
            with SessionLocal() as session:
                session.add_all([Tenant(id="tenant-a", name="A", slug="tenant-a"),
                                 Tenant(id="tenant-b", name="B", slug="tenant-b")])
                session.commit()
                session.add_all([Factory(id="factory-a", tenant_id="tenant-a", name="A"),
                                 Factory(id="factory-b", tenant_id="tenant-b", name="B")])
                session.commit()
                session.add_all([Gateway(id="gateway-a", tenant_id="tenant-a", factory_id="factory-a",
                                         name="A", credential_hash=digest(token)),
                                 Gateway(id="gateway-b", tenant_id="tenant-b", factory_id="factory-b",
                                         name="B", credential_hash=digest(other_token))])
                session.commit()
            server_cert, _ = make_certificate(root, "plc", "urn:forgeos:plc")
            client_cert, client_key = make_certificate(root, "client", "urn:forgeos:client")
            https_cert, https_key = make_certificate(root, "https", "urn:forgeos:https")
            wrong_cert, _ = make_certificate(root, "wrong", "urn:forgeos:wrong")
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            server = uvicorn.Server(uvicorn.Config(main.app, host="127.0.0.1", port=port,
                ssl_certfile=str(https_cert), ssl_keyfile=str(https_key),
                lifespan="off", access_log=False, log_level="warning"))
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()
            profile = {"tenant_id":"tenant-a", "factory_id":"factory-a", "gateway_id":"gateway-a",
                "endpoint":"opc.tcp://127.0.0.1:4840/secure/",
                "backend_url":f"https://127.0.0.1:{port}",
                "application_uri":"urn:forgeos:client", "client_certificate":str(client_cert),
                "client_private_key":str(client_key), "server_certificate":str(server_cert),
                "https_ca_file":str(https_cert), "poll_interval_seconds":2,
                "machines":[{"machine_id":"fixture-furnace","tags":[
                    {"name":"temperature_actual","node_id":"ns=2;s=temperature"}]}]}
            principal = {key:profile[key] for key in ("tenant_id","factory_id","gateway_id")}
            context = ssl.create_default_context(cafile=str(https_cert))
            try:
                deadline = time.monotonic()+20
                with httpx.Client(verify=context,trust_env=False,timeout=2) as client:
                    while True:
                        try:
                            if client.get(profile["backend_url"]+"/ready").status_code == 200:
                                break
                        except httpx.HTTPError:
                            pass
                        if time.monotonic() >= deadline:
                            raise RuntimeError("HTTPS backend did not become ready")
                        time.sleep(.2)

                    def check(name, changes=None, credential=token, success=False):
                        data = {**profile, **(changes or {})}
                        path = root/(name+".json")
                        path.write_text(json.dumps(data), encoding="utf-8")
                        result = subprocess.run([str(exe),"commissioning-auth","--config",str(path)],
                            input=credential+"\n",capture_output=True,text=True,timeout=30,cwd=root)
                        # Never echo credentials in CI reports, even for a failing check.
                        assert token not in result.stdout+result.stderr
                        assert other_token not in result.stdout+result.stderr
                        if success:
                            assert result.returncode == 0, name
                            out = json.loads(result.stdout.strip().splitlines()[-1])
                            assert out == {"status":"passed","gateway_auth_verified":True,
                                "ingestion_started":False,"heartbeat_sent":False,**principal}
                        else:
                            assert result.returncode != 0, name
                        evidence[name] = True

                    check("valid_principal",success=True)
                    check("wrong_token",credential=other_token)
                    check("missing_token",credential="")
                    check("wrong_factory",{"factory_id":"factory-b"})
                    check("wrong_tenant",{"tenant_id":"tenant-b"})
                    check("wrong_gateway",{"gateway_id":"gateway-b"})
                    check("cross_tenant_token_rejected",
                        {"tenant_id":"tenant-b","factory_id":"factory-b","gateway_id":"gateway-b"})
                    check("wrong_tls_ca",{"https_ca_file":str(wrong_cert)})
                    check("plaintext_refused",{"backend_url":f"http://127.0.0.1:{port}"})
                    response = client.post(profile["backend_url"]+"/api/gateway/verify",
                        json=principal,headers={"X-Gateway-Token":token})
                    assert response.status_code==200 and response.headers["cache-control"]=="no-store"
                    response = client.post(profile["backend_url"]+"/api/gateway/verify",
                        json=principal,headers={"X-Gateway-Token":other_token})
                    assert response.status_code==401 and response.headers["cache-control"]=="no-store"
                    evidence["http_contract_verified"] = True

                    def change(model, key, field, value):
                        with SessionLocal() as session:
                            setattr(session.get(model,key),field,value)
                            session.commit()
                    change(Gateway,"gateway-a","revoked_at",datetime.now(timezone.utc))
                    check("revoked_gateway")
                    change(Gateway,"gateway-a","revoked_at",None)
                    change(Factory,"factory-a","is_active",False)
                    check("inactive_factory")
                    change(Factory,"factory-a","is_active",True)
                    change(Tenant,"tenant-a","is_active",False)
                    check("inactive_tenant")
                    change(Tenant,"tenant-a","is_active",True)
                    check("restored_principal",success=True)
                    with closing(sqlite3.connect(db)) as connection:
                        for table in ("telemetry","telemetry_ingestion_receipts","gateway_health","machine_latest_values"):
                            assert connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]==0, table
                        assert connection.execute("SELECT last_seen_at FROM gateways WHERE id='gateway-a'").fetchone()[0] is None
                    assert not (root/"gateway.sqlite3").exists()
                    evidence["no_ingestion_heartbeat_or_queue"] = True
                    evidence["passed"] = True
            finally:
                server.should_exit = True
                thread.join(timeout=15)
                engine.dispose()
                if thread.is_alive():
                    raise RuntimeError("HTTPS backend failed to stop")
    finally:
        report.write_text(json.dumps(evidence),encoding="utf-8")
        print(json.dumps(evidence))


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--exe",type=Path,required=True)
    parser.add_argument("--report",type=Path,required=True)
    args=parser.parse_args()
    run(args.exe.resolve(),args.report.resolve())
