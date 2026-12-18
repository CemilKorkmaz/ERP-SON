"""Exercise the packaged Windows Gateway against real local OPC UA and FastAPI/SQLite."""
from __future__ import annotations
import argparse
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from contextlib import closing

import httpx

ROOT = Path(__file__).resolve().parents[1]

def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]

def wait_for(label, fn, seconds=60):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        try:
            value=fn()
            if value:return value
        except (OSError,sqlite3.Error,httpx.HTTPError,ValueError):
            pass
        time.sleep(.25)
    raise AssertionError("Timed out: "+label)

def select(db:Path,query:str):
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True,timeout=3)) as conn:
        return conn.execute(query).fetchall()

def run(exe:Path, report:Path, gui:Path|None=None):
    evidence={"passed":False,"environment":"windows_packaged_local_simulation","frozen_self_test":False,
              "offline_ids":0,"offline_ids_persisted":0,"receipt_ids":0,"final_pending":None,
              "error_queue":None,"sqlite_integrity":None,"graceful_shutdown":False}
    processes=[]; streams=[]
    try:
        with tempfile.TemporaryDirectory(prefix="ForgeOS Windows smoke ") as d:
            root=Path(d).resolve();config=root/"config.json";queue=root/"gateway.sqlite3";db=root/"backend.sqlite3"
            env={k:v for k,v in os.environ.items() if not k.upper().startswith(("ERPSON_CLOUD_","SUPABASE_","VITE_SUPABASE_")) and k.upper() not in {"DATABASE_URL","GATEWAY_TOKEN","APP_ENV","HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","NO_PROXY"}}
            env.update(APP_ENV="local",DATABASE_URL="sqlite:///"+db.as_posix(),GATEWAY_TOKEN="demo-gateway-token",NO_PROXY="127.0.0.1,localhost",PYTHONUNBUFFERED="1",SIM_CONTROL_ENABLED="true",MQTT_INGESTION_ENABLED="false")
            ua_port,api_port,sim_port=free_port(),free_port(),free_port()
            if len({ua_port,api_port,sim_port})!=3:raise RuntimeError("Port collision")
            env["OPCUA_ENDPOINT"]=f"opc.tcp://127.0.0.1:{ua_port}/freeopcua/server/"
            def command(*args, success=True):
                p=subprocess.run([str(exe),*map(str,args)],cwd=root,env=env,capture_output=True,text=True,timeout=60)
                if success and p.returncode!=0:raise AssertionError("Packaged command failed: "+str(args[0])+" "+p.stdout[-1000:]+p.stderr[-1000:])
                if not success:assert p.returncode!=0
                return p
            def launch(name,args,cwd):
                stream=(root/(name+".log")).open("w",encoding="utf-8");streams.append(stream)
                p=subprocess.Popen(args,cwd=cwd,env=env,stdout=stream,stderr=subprocess.STDOUT)
                processes.append(p);return p
            try:
                check=json.loads(command("self-test").stdout.strip().splitlines()[-1])
                assert check["status"]=="passed" and check["frozen"] is True
                evidence["frozen_self_test"]=True
                command("init-demo","--config",config,"--opcua-port",ua_port,"--api-port",api_port)
                original=config.read_bytes()
                command("init-demo","--config",config,success=False);assert config.read_bytes()==original
                command("check-config","--config",config)
                def edit(opc, api, interval, success=True):
                    return command("update-demo","--config",config,"--opcua-port",opc,
                                   "--api-port",api,"--poll-interval",interval,success=success)
                edit(ua_port,api_port,0,success=False)
                edit(0,api_port,2,success=False)
                assert config.read_bytes()==original
                alternate=free_port()
                if alternate in {ua_port,api_port,sim_port}:raise RuntimeError("Port collision")
                edit(ua_port,alternate,3)
                changed=json.loads(config.read_text(encoding="utf-8"))
                assert changed["backend_url"]==f"http://127.0.0.1:{alternate}" and changed["poll_interval_seconds"]==3
                edit(ua_port,api_port,2)
                assert json.loads(config.read_text(encoding="utf-8"))==json.loads(original)
                original=config.read_bytes()
                evidence["settings_validation_and_port_roundtrip"]=True
                invalid=root/"invalid.json";bad=json.loads(original);bad["backend_url"]="http://192.0.2.1:8000"
                invalid.write_text(json.dumps(bad),encoding="utf-8")
                command("check-config","--config",invalid,success=False)
                subprocess.run([sys.executable,"-m","alembic","upgrade","head"],cwd=ROOT,env=env,check=True,timeout=90)
                simulator=launch("simulator",[sys.executable,"-m","uvicorn","simulator.app:app","--host","127.0.0.1","--port",str(sim_port)],ROOT)
                wait_for("simulator readiness",lambda:httpx.get(f"http://127.0.0.1:{sim_port}/health",timeout=2).status_code==200)
                stop=root/"stop.request"
                gateway=launch("gateway",[str(exe),"run","--config",str(config),"--stop-file",str(stop)],root)
                def offline():
                    if gateway.poll() is not None:raise AssertionError("Gateway exited during collection")
                    ids={r[0] for r in select(queue,"SELECT message_id FROM outbound")}
                    return ids if len(ids)>=9 else None
                offline_ids=wait_for("durable offline queue",offline)
                evidence["offline_ids"]=len(offline_ids)
                # Queue must survive a refused concurrent launcher.
                command("run","--config",config,success=False)
                edit(ua_port,alternate,2,success=False)
                assert config.read_bytes()==original
                evidence["running_settings_change_refused"]=True
                # Copy a genuine durable offline queue using SQLite's online backup.
                isolated=root/"queued-profile"/"config.json"
                command("init-demo","--config",isolated,"--opcua-port",ua_port,"--api-port",api_port)
                with closing(sqlite3.connect(queue.as_uri()+"?mode=ro",uri=True,timeout=3)) as src:
                    with closing(sqlite3.connect(isolated.parent/"gateway.sqlite3")) as dest:
                        src.backup(dest)
                isolated_before=isolated.read_bytes()
                command("update-demo","--config",isolated,"--opcua-port",ua_port,
                        "--api-port",alternate,"--poll-interval",2,success=False)
                assert isolated.read_bytes()==isolated_before
                assert offline_ids<={r[0] for r in select(isolated.parent/"gateway.sqlite3","SELECT message_id FROM outbound")}
                evidence["nonempty_queue_endpoint_change_refused"]=True
                assert offline_ids<={r[0] for r in select(queue,"SELECT message_id FROM outbound")}
                api=launch("api",[sys.executable,"-m","uvicorn","backend.app.main:app","--host","127.0.0.1","--port",str(api_port)],ROOT)
                wait_for("API readiness",lambda:httpx.get(f"http://127.0.0.1:{api_port}/ready",timeout=2).status_code==200)
                def recovered():
                    ids={r[0] for r in select(db,"SELECT message_id FROM telemetry")}
                    receipts={r[0] for r in select(db,"SELECT message_id FROM telemetry_ingestion_receipts")}
                    return offline_ids<=ids and offline_ids<=receipts
                wait_for("offline IDs persisted and receipted",recovered,90)
                evidence.update(offline_ids_persisted=len(offline_ids),receipt_ids=len(offline_ids))
                # Verify actual simulator -> packaged worker -> API history, including closures.
                expected = {"gas_pressure_alarm", "motor_fault_alarm", "high_temperature_alarm"}
                def alarm_codes(state):
                    rows = select(db, "SELECT alarm_code, status FROM alarm_events "
                                      "WHERE machine_id='furnace-homo-01'")
                    return sorted(code for code, status in rows if status == state)
                events_url = f"http://127.0.0.1:{sim_port}/api/simulator/machines/furnace-homo-01/events"
                with httpx.Client(trust_env=False) as client:
                    for enabled, state in ((True, "active"), (False, "ended")):
                        for code in sorted(expected):
                            client.post(events_url, json={"event": code.removesuffix("_alarm"),
                                                          "enabled": enabled}).raise_for_status()
                        wait_for("distinct simulation alarms " + state,
                                 lambda: alarm_codes(state) == sorted(expected))
                assert not alarm_codes("active")
                evidence["distinct_alarm_history"] = sorted(expected)
                stop.touch(exist_ok=False)
                assert gateway.wait(timeout=90)==0
                status=json.loads((root/"shutdown.json").read_text(encoding="utf-8"))
                assert status["shutdown_reason"]=="external_stop"
                assert status["shutdown_stages"]["sqlite_closed"]["completed"] is True
                assert status["shutdown_stages"]["default_executor_shutdown"]["completed"] is True
                assert status["queue_end"]==0 and status["error_queue_end"]==0 and status["blocked_end"]==0
                evidence.update(graceful_shutdown=True,final_pending=select(queue,"SELECT count(*) FROM outbound")[0][0],
                                error_queue=select(queue,"SELECT count(*) FROM error_queue")[0][0],
                                sqlite_integrity=select(queue,"PRAGMA integrity_check")[0][0])
                assert evidence["final_pending"]==0 and evidence["error_queue"]==0 and evidence["sqlite_integrity"]=="ok"
                with httpx.Client(base_url=f"http://127.0.0.1:{api_port}",headers={"Authorization":"Bearer demo-viewer-token"}) as client:
                    response=client.get("/api/machines");response.raise_for_status()
                    rows=response.json()
                    assert {r["machine_id"] for r in rows}=={"furnace-melt-01","furnace-hold-01","furnace-homo-01"}
                    assert all(r["source"]=="simulation" and isinstance(r["values"]["temperature_actual"],(float,int)) for r in rows)
                evidence["machine_snapshots"]=len(rows)
                if gui is not None:
                    gui_report=root/"gui-report.json"
                    result=subprocess.run([str(gui),"--profile",str(root/"gui-profile"),
                        "--opcua-port",str(ua_port),"--api-port",str(api_port),
                        "--smoke-report",str(gui_report)],cwd=root,env=env,timeout=210)
                    gui_evidence=json.loads(gui_report.read_text(encoding="utf-8"))
                    evidence["gui"]=gui_evidence
                    assert result.returncode==0 and gui_evidence["passed"] is True
                    assert gui_evidence["acknowledged"]>0 and gui_evidence["machine_rows"]==3
                    assert gui_evidence["graceful_stop"] is True
                    assert gui_evidence["settings_invalid_rejected"] and gui_evidence["settings_persisted"]
                    assert gui_evidence["settings_disabled_while_running"] and gui_evidence["worker_poll_interval_verified"]
                    assert select(root/"gui-profile"/"gateway.sqlite3","PRAGMA integrity_check")==[("ok",)]
                evidence["passed"]=True
            finally:
                for p in reversed(processes):
                    if p.poll() is None:
                        p.terminate()
                        try:p.wait(timeout=15)
                        except subprocess.TimeoutExpired:p.kill();p.wait(timeout=15)
                for s in streams:s.close()
                if not evidence["passed"]:
                    for path in sorted(root.glob("*.log")):
                        print(path.name, path.read_text(encoding="utf-8",errors="replace")[-3500:])
    finally:
        report.parent.mkdir(parents=True,exist_ok=True)
        report.write_text(json.dumps(evidence,indent=2),encoding="utf-8")
        print(json.dumps(evidence))

if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("--exe",type=Path,required=True);parser.add_argument("--report",type=Path,required=True)
    parser.add_argument("--gui",type=Path)
    args=parser.parse_args();run(args.exe.resolve(),args.report.resolve(),args.gui.resolve() if args.gui else None)
