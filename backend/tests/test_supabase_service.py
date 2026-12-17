"""Service artifacts, credentials, public HTTPS check and lifecycle simulation."""
from __future__ import annotations

import base64
import configparser
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.scripts import candidate_release as release, candidate_server as server
from backend.scripts import supabase_service as service
from backend.scripts import supabase_activate as activation, supabase_candidate as candidate
from backend.scripts import supabase_prepare as prepare
from backend.scripts.supabase_vault import seal
from backend.tests.test_supabase_activate import raw, REF, ORIGIN, PORT

PROFILE="factory-a"
PASSWORD="synthetic-only-service-passphrase"


def build(cfg,work):
    dist=Path(work)/"dist"
    dist.mkdir()
    (dist/"index.html").write_text('<html><script type="module" src="/assets/app.js"></script></html>')
    (dist/"assets").mkdir()
    (dist/"assets"/"app.js").write_text(f"const url={cfg.url!r}; const key={cfg.publishable!r};")
    return dist


def pkg(raw,tmp_path,monkeypatch):
    monkeypatch.setattr(activation,"runtime_preflight",lambda cfg:{"ok":True})
    dest=tmp_path/"release"
    manifest=service.prepare_bundle(PROFILE,raw,ORIGIN,PORT,f"PACKAGE {PROFILE} {REF} {ORIGIN} {PORT}",dest,builder=build)
    return dest,manifest


def test_package_rejects_wrong_target_and_confirmation_before_network(raw,tmp_path,monkeypatch):
    monkeypatch.setattr(activation,"runtime_preflight",lambda *_:pytest.fail("network used"))
    with pytest.raises(service.ServiceError,match="explicit_package_confirmation_required"):
        service.prepare_bundle(PROFILE,raw,ORIGIN,PORT,"wrong",tmp_path/"release",builder=build)
    protected={k:v.replace(REF,prepare.PROTECTED_REF) for k,v in raw.items()}
    with pytest.raises(activation.ActivationError,match="original_test_project_protected"):
        service.prepare_bundle(PROFILE,protected,ORIGIN,PORT,"wrong",tmp_path/"release",builder=build)


def test_release_public_only_no_overwrite_and_tamper(raw,tmp_path,monkeypatch):
    root,manifest=pkg(raw,tmp_path,monkeypatch)
    assert release.read_release(root)==manifest
    assert manifest["project_ref"]==REF and set(manifest["files"])=={"index.html","assets/app.js"}
    assert release.deployment_info(manifest)=={"project_ref":REF,"artifact_sha256":manifest["artifact_sha256"]}
    for path in root.rglob("*"):
        if path.is_file():
            text=path.read_text()
            assert raw["secret"] not in text and raw["database_url"] not in text
    with pytest.raises(service.ServiceError,match="new_absolute_release_directory_required"):
        service.prepare_bundle(PROFILE,raw,ORIGIN,PORT,f"PACKAGE {PROFILE} {REF} {ORIGIN} {PORT}",root,builder=build)
    (root/"dist"/"assets"/"app.js").write_text("changed")
    with pytest.raises(release.ReleaseError,match="public_release_inventory_mismatch"):
        release.read_release(root)


def test_release_altered_manifest_extra_file_and_protected(raw,tmp_path,monkeypatch):
    root,manifest=pkg(raw,tmp_path,monkeypatch)
    extra=root/"secret.txt"
    extra.write_text("unexpected")
    with pytest.raises(release.ReleaseError,match="unexpected_release_directory_contents"):
        release.read_release(root)
    extra.unlink()
    (root/"release.json").write_text(json.dumps({**manifest,"project_ref":prepare.PROTECTED_REF}))
    with pytest.raises(release.ReleaseError,match="invalid_or_protected_release_project"):
        release.read_release(root)


@pytest.mark.skipif(os.name!="posix",reason="POSIX service filesystem")
def test_release_symlink_rejected(raw,tmp_path,monkeypatch):
    root,_=pkg(raw,tmp_path,monkeypatch)
    outside=tmp_path/"not-public"
    outside.write_text("outside")
    (root/"dist"/"assets"/"escape.js").symlink_to(outside)
    with pytest.raises(release.ReleaseError,match="unsafe_release_file"):
        release.read_release(root)


@pytest.mark.skipif(os.name!="posix",reason="POSIX credential files")
def test_service_credentials_bound_to_profile_and_project_no_environment_secret(raw,tmp_path,monkeypatch):
    _,manifest=pkg(raw,tmp_path,monkeypatch)
    folder=tmp_path/"credentials"
    folder.mkdir(mode=0o700)
    payload={"version":1,"settings":{k:v for k,v in raw.items() if k!="ca"},
             "ca_b64":base64.b64encode(b"synthetic CA").decode()}
    blob=seal(PROFILE,PASSWORD,payload)
    (folder/"profile.fov").write_bytes(blob)
    (folder/"vault-passphrase").write_bytes(PASSWORD.encode())
    for path in folder.iterdir(): path.chmod(0o600)
    env={"CREDENTIALS_DIRECTORY":str(folder)}
    assert service.load_credentials(manifest,env)==payload
    with pytest.raises(service.ServiceError,match="service_profile_project_mismatch"):
        service.load_credentials({**manifest,"project_ref":"zyxwvutsrqponmlkjihg"},env)
    (folder/"vault-passphrase").chmod(0o644)
    with pytest.raises(service.ServiceError,match="unsafe_service_credential"):
        service.load_credentials(manifest,env)
    with pytest.raises(service.ServiceError,match="service_credential_directory_required"):
        service.load_credentials(manifest,{"VAULT_PASSPHRASE":PASSWORD})


def test_public_check_no_secrets_or_redirects(raw,tmp_path,monkeypatch):
    root,manifest=pkg(raw,tmp_path,monkeypatch)
    calls=[]
    def handler(req):
        calls.append(req.url.path)
        assert req.url.scheme=="https" and req.url.host=="erp.customer.example"
        assert not any(k in req.headers for k in ("Authorization","X-Gateway-Token","apikey"))
        if req.url.path=="/ready":
            return httpx.Response(200,json={"status":"ok","database":"connected"})
        if req.url.path=="/api/deployment/info":
            return httpx.Response(200,json=release.deployment_info(manifest))
        if req.url.path in ("/docs","/redoc","/openapi.json"):
            return httpx.Response(404)
        name="index.html" if req.url.path=="/" else req.url.path.lstrip("/")
        return httpx.Response(200,content=(root/"dist"/name).read_bytes())
    def factory(**kw):
        assert kw["verify"] and not kw["trust_env"] and not kw["follow_redirects"]
        return httpx.Client(transport=httpx.MockTransport(handler),**kw)
    result=service.public_check(root,client_factory=factory)
    assert result["state"]=="public_https_verified" and result["asset_count"]==2
    assert set(calls)=={"/ready","/api/deployment/info","/","/assets/app.js","/docs","/redoc","/openapi.json"}
    def redirected(**kw):
        return httpx.Client(transport=httpx.MockTransport(lambda req:httpx.Response(302,headers={"Location":"https://other.example"})),**kw)
    with pytest.raises(service.ServiceError,match="deployment_http_check_failed"):
        service.public_check(root,client_factory=redirected)
    def wrong(req):
        if req.url.path=="/api/deployment/info":
            return httpx.Response(200,json={**release.deployment_info(manifest),"project_ref":"wrong"})
        return handler(req)
    with pytest.raises(service.ServiceError,match="deployment_binding_or_readiness_mismatch"):
        service.public_check(root,client_factory=lambda **kw:httpx.Client(transport=httpx.MockTransport(wrong),**kw))
    def tampered(req):
        return httpx.Response(200,content=b"tampered") if req.url.path=="/assets/app.js" else handler(req)
    with pytest.raises(service.ServiceError,match="public_asset_inventory_mismatch"):
        service.public_check(root,client_factory=lambda **kw:httpx.Client(transport=httpx.MockTransport(tampered),**kw))


def test_candidate_serves_optional_exact_deployment_info(raw,tmp_path,monkeypatch):
    root,manifest=pkg(raw,tmp_path,monkeypatch)
    app=FastAPI()
    server.mount_frontend(app,root/"dist",ORIGIN,release.deployment_info(manifest))
    with TestClient(app,base_url=ORIGIN) as client:
        response=client.get("/api/deployment/info")
        assert response.status_code==200 and response.json()==release.deployment_info(manifest)
        assert response.headers["cache-control"]=="no-store"
        assert client.get("/docs").status_code==404 and client.get("/release.json").status_code==404
        assert client.get("/",headers={"Host":"wrong.example"}).status_code==400


def test_actual_loopback_readiness_and_binding_probe():
    manifest={"project_ref":REF,"artifact_sha256":"a"*64,"origin":ORIGIN}
    seen=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*_): pass
        def do_GET(self):
            seen.append((self.path,self.headers.get("Host")))
            body=({"status":"ok","database":"connected"} if self.path=="/ready"
                  else release.deployment_info(manifest))
            data=json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(data)))
            self.end_headers()
            self.wfile.write(data)
    http=ThreadingHTTPServer(("127.0.0.1",0),Handler)
    manifest["port"]=http.server_address[1]
    worker=threading.Thread(target=http.serve_forever,daemon=True)
    worker.start()
    try:
        service.local_probe(manifest)
        assert seen==[("/ready","erp.customer.example"),("/api/deployment/info","erp.customer.example")]
    finally:
        http.shutdown()
        http.server_close()
        worker.join(timeout=3)


def test_supervisor_ready_only_after_marker_and_probe_then_graceful_stop(tmp_path):
    marker=tmp_path/"started"
    stopping=threading.Event()
    notifications=[]
    child=subprocess.Popen([sys.executable,"-c","import pathlib,sys,time; pathlib.Path(sys.argv[1]).write_text('ready'); time.sleep(40)",str(marker)])
    def probe(_):
        assert marker.is_file() and child.poll() is None
        notifications.append("probe")
    def notify(message):
        notifications.append(message)
        if message.startswith("READY=1"): stopping.set()
    assert service.supervise(child,marker,{},stopping,notify,probe=probe,timeout=5)==0
    assert child.poll() is not None
    assert notifications==["probe","READY=1\nSTATUS=ERP candidate ready","STOPPING=1\nSTATUS=Stopping ERP candidate"]


def test_supervisor_early_exit_without_readiness_and_unexpected_clean_exit(tmp_path):
    notifications=[]
    child=subprocess.Popen([sys.executable,"-c","pass"])
    with pytest.raises(service.ServiceError,match="service_child_exited_before_readiness"):
        service.supervise(child,tmp_path/"absent",{},threading.Event(),notifications.append,probe=lambda _:pytest.fail("unexpected probe"),timeout=5)
    assert not notifications and child.poll() is not None
    # Even a clean child exit after readiness is considered a service failure.
    class Fake:
        def __init__(self): self.calls=0
        def poll(self):
            self.calls+=1
            return None if self.calls<=2 else 0
    marker=tmp_path/"started"
    marker.touch()
    fake=Fake()
    with pytest.raises(service.ServiceError,match="service_child_exited$"):
        service.supervise(fake,marker,{},threading.Event(),notifications.append,probe=lambda _:None,timeout=5)
    assert notifications==["READY=1\nSTATUS=ERP candidate ready"]


@pytest.mark.skipif(sys.platform!="linux",reason="Linux systemd Unix datagram protocol")
def test_systemd_notify_datagram():
    with tempfile.TemporaryDirectory(prefix="forgeos-notify-") as d:
        address=str(Path(d)/"notify")
        with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as peer:
            peer.bind(address)
            peer.settimeout(3)
            service.notify_service(address,"READY=1")
            assert peer.recv(100)==b"READY=1"


def test_systemd_template_has_distinct_account_and_manager_credentials():
    cfg=configparser.ConfigParser(interpolation=None)
    cfg.read(activation.ROOT/"infrastructure"/"systemd"/"forgeos-erp@.service")
    s=cfg["Service"]
    assert s["Type"]=="notify" and s["NotifyAccess"]=="main" and s["KillMode"]=="mixed"
    assert s["User"]=="forgeos-%i" and s["Restart"]=="on-failure" and s["LimitCORE"]=="0"
    assert s["LoadCredential"].startswith("profile.fov:") and s["LoadCredentialEncrypted"].startswith("vault-passphrase:")
    assert "-m backend.scripts.supabase_service run" in s["ExecStart"]
    assert "npm" not in s["ExecStart"] and "DATABASE_URL" not in s["Environment"]
