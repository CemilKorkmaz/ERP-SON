"""Packaged secure runtime: encrypted source, actual scoped HTTPS API, offline recovery."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import closing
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
import uuid

import httpx
import uvicorn
from asyncua import Server, ua
from windows_commissioning_smoke import make_certificate

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(fn, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = fn()
            if result:
                return result
        except (sqlite3.Error, OSError, httpx.HTTPError):
            pass
        time.sleep(.25)
    raise RuntimeError("Evidence deadline exceeded")


def rows(db, query):
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True, timeout=3)) as conn:
        return conn.execute(query).fetchall()


def run(exe, report, gui=None, service=None, setup=None):
    evidence = {"passed": False}
    try:
        with tempfile.TemporaryDirectory(prefix="forgeos-production-") as d:
            root = Path(d).resolve()
            db = root/"api.sqlite3"
            os.environ.update(DATABASE_URL="sqlite:///"+db.as_posix(), APP_ENV="local")
            from backend.app import main
            from backend.app.database import Base, engine, SessionLocal
            from backend.app.models import Tenant, Factory, Gateway, Machine
            assert engine.url.get_backend_name()=="sqlite" and Path(engine.url.database).resolve()==db
            Base.metadata.create_all(engine)
            main.APP_ENV = "production"
            token = secrets.token_urlsafe(32)
            with SessionLocal() as session:
                session.add(Tenant(id="tenant-a",name="A",slug="tenant-a")); session.commit()
                session.add(Factory(id="factory-a",tenant_id="tenant-a",name="A")); session.commit()
                session.add(Gateway(id="gateway-a",tenant_id="tenant-a",factory_id="factory-a",
                                    name="A",credential_hash=hashlib.sha256(token.encode()).hexdigest())); session.commit()
                session.add(Machine(id="furnace-a",tenant_id="tenant-a",factory_id="factory-a",
                                    gateway_id="gateway-a",name="Furnace",machine_type="melting")); session.commit()
            plc_cert, plc_key = make_certificate(root,"plc","urn:freeopcua:python:server")
            client_cert, client_key = make_certificate(root,"client","urn:forgeos:client")
            https_cert, https_key = make_certificate(root,"https","urn:forgeos:https")
            plc_port, api_port = port(), port()
            assert plc_port != api_port
            ready, quit_plc = threading.Event(), threading.Event()
            plc_error = []
            async def source():
                server = Server()
                await server.init()
                server.set_endpoint(f"opc.tcp://127.0.0.1:{plc_port}/secure/")
                await server.load_certificate(str(plc_cert))
                await server.load_private_key(str(plc_key))
                server.set_security_policy([ua.SecurityPolicyType.Basic256Sha256_SignAndEncrypt])
                ns = await server.register_namespace("urn:forgeos:fixture")
                node = await server.nodes.objects.add_variable(ua.NodeId("temperature",ns),"temperature",700.0)
                async with server:
                    ready.set()
                    while not quit_plc.is_set():
                        await asyncio.sleep(.1)
                    assert await node.read_value()==700.0
            def plc():
                try:
                    asyncio.run(source())
                except Exception as exc:
                    plc_error.append(type(exc).__name__)
                    ready.set()
            plc_thread = threading.Thread(target=plc,daemon=True)
            plc_thread.start()
            api = api_thread = process = None
            folder = root/"production-data"
            queue = folder/"gateway.sqlite3"
            profile = {"tenant_id":"tenant-a","factory_id":"factory-a","gateway_id":"gateway-a",
                "endpoint":f"opc.tcp://127.0.0.1:{plc_port}/secure/",
                "backend_url":f"https://127.0.0.1:{api_port}",
                "application_uri":"urn:forgeos:client","client_certificate":str(client_cert),
                "client_private_key":str(client_key),"server_certificate":str(plc_cert),
                "https_ca_file":str(https_cert),"poll_interval_seconds":1,
                "machines":[{"machine_id":"furnace-a","tags":[{"name":"temperature_actual","node_id":"ns=2;s=temperature"}]}]}
            config = root/"commissioning.json"
            config.write_text(json.dumps(profile),encoding="utf-8")
            stop = folder/("stop-"+uuid.uuid4().hex+".request")
            ctx = ssl.create_default_context(cafile=str(https_cert))
            def start_api():
                instance = uvicorn.Server(uvicorn.Config(main.app,host="127.0.0.1",port=api_port,
                    ssl_certfile=str(https_cert),ssl_keyfile=str(https_key),lifespan="off",
                    access_log=False,log_level="warning"))
                thread = threading.Thread(target=instance.run,daemon=True)
                thread.start()
                return instance, thread
            def stop_api():
                api.should_exit = True
                api_thread.join(timeout=15)
                assert not api_thread.is_alive()
            def api_ready():
                with httpx.Client(verify=ctx,trust_env=False,timeout=2) as client:
                    return client.get(profile["backend_url"]+"/ready").status_code==200
            def cmd(path, marker, credential):
                return subprocess.run([str(exe),"run-production","--config",str(path),"--stop-file",str(marker)],
                    input=credential+"\n",text=True,capture_output=True,cwd=root,timeout=85)
            try:
                assert ready.wait(30) and not plc_error
                api,api_thread=start_api()
                wait_for(api_ready)
                bad=cmd(config,stop,secrets.token_urlsafe(32))
                assert bad.returncode!=0 and not queue.exists()
                evidence["wrong_token_no_queue"]=True
                with (root/"worker.log").open("w",encoding="utf-8") as log:
                    process=subprocess.Popen([str(exe),"run-production","--config",str(config),"--stop-file",str(stop)],
                        stdin=subprocess.PIPE,stdout=log,stderr=subprocess.STDOUT,text=True,cwd=root)
                    process.stdin.write(token+"\n"); process.stdin.close()
                    def delivered():
                        assert process.poll() is None, "Worker exited"
                        return rows(db,"SELECT message_id FROM telemetry")
                    wait_for(delivered,60)
                    evidence["initial_delivery"]=True
                    stop_api()
                    api=api_thread=None
                    def queued():
                        assert process.poll() is None, "Worker exited during outage"
                        ids={r[0] for r in rows(queue,"SELECT message_id FROM outbound")}
                        return ids if len(ids)>=3 else None
                    offline_ids=wait_for(queued)
                    evidence["offline_ids"]=len(offline_ids)
                    assert offline_ids.isdisjoint({r[0] for r in rows(db,"SELECT message_id FROM telemetry")})
                    api,api_thread=start_api()
                    wait_for(api_ready)
                    def recovered():
                        stored={r[0] for r in rows(db,"SELECT message_id FROM telemetry")}
                        receipts={r[0] for r in rows(db,"SELECT message_id FROM telemetry_ingestion_receipts")}
                        return offline_ids<=stored and offline_ids<=receipts
                    wait_for(recovered,90)
                    stop.touch(exist_ok=False)
                    assert process.wait(timeout=90)==0
                evidence["offline_receipts"]=len(offline_ids)
                evidence["queue_integrity"]=rows(queue,"PRAGMA integrity_check")[0][0]
                assert evidence["queue_integrity"]=="ok"
                assert rows(queue,"SELECT count(*) FROM outbound")==[(0,)]
                assert rows(queue,"SELECT count(*) FROM error_queue")==[(0,)]
                assert rows(db,"SELECT DISTINCT source FROM telemetry")==[("opcua",)]
                status=json.loads((folder/"shutdown.json").read_text(encoding="utf-8"))
                assert status["shutdown_reason"]=="external_stop"
                assert status["shutdown_stages"]["sqlite_closed"]["completed"]
                assert status["shutdown_stages"]["default_executor_shutdown"]["completed"]
                evidence["graceful_shutdown"]=True
                evidence["final_pending"]=0
                changed=root/"changed.json"
                changed.write_text(json.dumps({**profile,"machines":[{"machine_id":"furnace-a","tags":[
                    {"name":"temperature_actual","node_id":"ns=2;s=temperature"},
                    {"name":"temperature_target","node_id":"ns=2;s=temperature"}]}]}),encoding="utf-8")
                result=cmd(changed,folder/("stop-"+uuid.uuid4().hex+".request"),token)
                assert result.returncode!=0
                assert json.loads(result.stdout.strip().splitlines()[-1]) == {"status":"error","category":"ValueError"}
                evidence["changed_profile_refused"]=True
                assert token not in (root/"worker.log").read_text(encoding="utf-8",errors="replace")
                evidence["no_token_in_log"]=True
                if gui:
                    gui_report=root/"production-ui-report.json"
                    env={**os.environ,"FORGEOS_GUI_SMOKE_TOKEN":token}
                    previous_count=rows(db,"SELECT count(*) FROM telemetry")[0][0]
                    result=subprocess.run([str(gui),"--production-folder",str(root),
                        "--production-smoke-report",str(gui_report)],cwd=root,env=env,timeout=200)
                    ui=json.loads(gui_report.read_text(encoding="utf-8"))
                    evidence["production_gui"]=ui
                    assert result.returncode==0 and ui["passed"] is True
                    assert rows(db,"SELECT count(*) FROM telemetry")[0][0]>previous_count
                    assert rows(queue,"SELECT count(*) FROM outbound")==[(0,)]
                    assert rows(queue,"PRAGMA integrity_check")==[("ok",)]
                    assert json.loads(config.read_text(encoding="utf-8"))["poll_interval_seconds"]==2
                    credential=folder/"gateway-token.dpapi"
                    blob=credential.read_bytes()
                    assert blob and token.encode("ascii") not in blob
                    def vault(command, profile_path=config, extra=(), value=""):
                        p=subprocess.run([str(exe),command,"--config",str(profile_path),*extra],
                            input=value,text=True,capture_output=True,cwd=root,timeout=30)
                        assert token not in p.stdout+p.stderr
                        return p
                    assert vault("credential-status").returncode==0
                    assert vault("commissioning-auth",extra=("--stored-token",)).returncode==0
                    evidence["dpapi_cross_process_verified"]=True
                    if service:
                        host_stop=folder/("host-stop-"+uuid.uuid4().hex+".request")
                        host_status=folder/"service-status.json"
                        before=rows(db,"SELECT count(*) FROM telemetry")[0][0]
                        host=subprocess.Popen([str(service),"--config",str(config),
                            "--foreground-stop-file",str(host_stop)],cwd=root,
                            stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                        try:
                            def worker_status():
                                assert host.poll() is None, "Supervisor exited"
                                obj=json.loads(host_status.read_text(encoding="utf-8"))
                                return obj if obj["state"]=="worker_process_running" else None
                            first=wait_for(worker_status,60)
                            wait_for(lambda:rows(db,"SELECT count(*) FROM telemetry")[0][0]>before,60)
                            evidence["supervisor_stored_token_delivery"]=True
                            # Simulate unexpected worker death only in this disposable fixture.
                            stop_api()
                            api=api_thread=None
                            def crash_backlog():
                                ids={r[0] for r in rows(queue,"SELECT message_id FROM outbound")}
                                return ids if len(ids)>=3 else None
                            pending=wait_for(crash_backlog,45)
                            subprocess.run(["taskkill.exe","/PID",str(first["worker_pid"]),"/F"],
                                check=True,capture_output=True,timeout=15)
                            api,api_thread=start_api()
                            wait_for(api_ready)
                            def restarted():
                                obj=worker_status()
                                return obj if obj and obj["worker_pid"]!=first["worker_pid"] else None
                            wait_for(restarted,70)
                            baseline=rows(db,"SELECT count(*) FROM telemetry")[0][0]
                            wait_for(lambda:rows(db,"SELECT count(*) FROM telemetry")[0][0]>baseline,60)
                            evidence["supervisor_worker_restart"]=True
                            # Prove recovery of the exact pre-crash records, not merely
                            # a new live sample arriving after the restart.
                            def recovered_crash_ids():
                                stored={r[0] for r in rows(db,"SELECT message_id FROM telemetry")}
                                receipts={r[0] for r in rows(db,"SELECT message_id FROM telemetry_ingestion_receipts")}
                                queued={r[0] for r in rows(queue,"SELECT message_id FROM outbound")}
                                return pending<=stored and pending<=receipts and pending.isdisjoint(queued)
                            wait_for(recovered_crash_ids,40)
                            evidence["supervisor_crash_recovered_ids"]=len(pending)
                            host_stop.touch(exist_ok=False)
                            assert host.wait(timeout=90)==0
                            assert json.loads(host_status.read_text(encoding="utf-8"))["state"]=="stopped"
                            assert rows(queue,"SELECT count(*) FROM outbound")==[(0,)]
                            assert pending<={r[0] for r in rows(db,"SELECT message_id FROM telemetry_ingestion_receipts")}
                            assert rows(queue,"PRAGMA integrity_check")==[("ok",)]
                            assert rows(queue,"SELECT count(*) FROM error_queue")==[(0,)]
                            shutdown=json.loads((folder/"shutdown.json").read_text(encoding="utf-8"))
                            assert shutdown["shutdown_reason"]=="external_stop"
                            assert shutdown["shutdown_stages"]["sqlite_closed"]["completed"] is True
                            assert shutdown["shutdown_stages"]["default_executor_shutdown"]["completed"] is True
                            evidence["supervisor_graceful_stop"]=True
                        finally:
                            if host.poll() is None:
                                host_stop.touch(exist_ok=True)
                                try: host.wait(timeout=90)
                                except subprocess.TimeoutExpired:
                                    host.kill();host.wait(timeout=10)
                    assert vault("credential-store",value=secrets.token_urlsafe(32)+"\n").returncode!=0
                    assert credential.read_bytes()==blob
                    evidence["invalid_replacement_preserved"]=True
                    other=root/"other-profile"
                    other.mkdir()
                    (other/"production-data").mkdir()
                    other_config=other/"commissioning.json"
                    other_config.write_bytes(config.read_bytes())
                    (other/"production-data"/credential.name).write_bytes(blob)
                    assert vault("commissioning-auth",other_config,("--stored-token",)).returncode!=0
                    evidence["copied_profile_refused"]=True
                    credential.write_bytes(blob[:len(blob)//2])
                    assert vault("commissioning-auth",extra=("--stored-token",)).returncode!=0
                    evidence["corrupt_blob_refused"]=True
                    credential.write_bytes(blob)
                    assert vault("credential-delete").returncode==0 and not credential.exists()
                    assert vault("commissioning-auth",extra=("--stored-token",)).returncode!=0
                    evidence["deleted_credential_refused"]=True
                    assert rows(queue,"PRAGMA integrity_check")==[("ok",)]
                    if service:
                        from windows_service_credential_smoke import run_credentialed
                        evidence["credentialed_scm"]=run_credentialed(service,profile,token,
                            lambda:{r[0] for r in rows(db,"SELECT message_id FROM telemetry_ingestion_receipts")})
                if setup:
                    from windows_installer_smoke import run_installer
                    def installer_outage():
                        nonlocal api,api_thread
                        stop_api()
                        api=api_thread=None
                    def installer_restore():
                        nonlocal api,api_thread
                        api,api_thread=start_api()
                        wait_for(api_ready)
                    evidence["installer"]=run_installer(setup,profile,token,
                        lambda:{r[0] for r in rows(db,"SELECT message_id FROM telemetry_ingestion_receipts")},
                        installer_outage,installer_restore)
                evidence["passed"]=True
            finally:
                if process is not None and process.poll() is None:
                    stop.touch(exist_ok=True)
                    try: process.wait(timeout=45)
                    except subprocess.TimeoutExpired:
                        process.kill(); process.wait(timeout=10)
                if api is not None:
                    stop_api()
                quit_plc.set(); plc_thread.join(timeout=15)
                engine.dispose()
                if plc_error or plc_thread.is_alive():
                    evidence["passed"]=False
                    raise RuntimeError("OPC UA fixture cleanup failed")
                if not evidence["passed"] and (root/"worker.log").exists():
                    # The worker log contains no token; keep bounded evidence, redact defensively.
                    print((root/"worker.log").read_text(encoding="utf-8",errors="replace")[-5000:].replace(token,"[redacted]"))
    finally:
        report.write_text(json.dumps(evidence),encoding="utf-8")
        print(json.dumps(evidence))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--exe",type=Path,required=True)
    p.add_argument("--report",type=Path,required=True)
    p.add_argument("--gui",type=Path)
    p.add_argument("--service",type=Path)
    p.add_argument("--setup",type=Path)
    args=p.parse_args()
    run(args.exe.resolve(),args.report.resolve(),args.gui.resolve() if args.gui else None,args.service.resolve() if args.service else None,args.setup.resolve() if args.setup else None)
