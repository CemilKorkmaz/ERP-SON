"""Exercise actual Windows SCM under restricted LocalService without provisioning secrets."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import uuid


def run_cmd(*args, check=True):
    p=subprocess.run(args,capture_output=True,text=True,errors="replace",timeout=40)
    if check and p.returncode!=0:
        raise RuntimeError(f"Command failed: {args[0]} {args[1]} ({p.returncode})")
    return p


def wait(fn,timeout=45):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        try:
            if fn(): return
        except (OSError,ValueError):
            pass
        time.sleep(.25)
    raise RuntimeError("SCM evidence timeout")


def run(service,report):
    evidence={"passed":False}
    name="ForgeOSGatewayCI"+uuid.uuid4().hex[:12]
    created=False
    try:
        with tempfile.TemporaryDirectory(prefix="ForgeOS-CI-",dir=os.environ["ProgramData"]) as tmp:
            root=Path(tmp)
            package=root/"package"
            shutil.copytree(service.parent.parent,package)
            service_copy=package/"Service"/service.name
            profile=root/"profile"
            data=profile/"production-data"
            data.mkdir(parents=True)
            config=profile/"commissioning.json"
            # Intentionally incomplete profile, so no PLC or HTTPS requests are possible.
            config.write_text("{}",encoding="utf-8")
            run_cmd("icacls.exe",str(root),"/grant","*S-1-5-19:(OI)(CI)RX","/T","/Q")
            run_cmd("icacls.exe",str(data),"/grant","*S-1-5-19:(OI)(CI)M","/T","/Q")
            binpath=f'"{service_copy}" --config "{config}" --service-name {name}'
            try:
                run_cmd("sc.exe","create",name,"binPath=",binpath,"start=","auto","obj=","NT AUTHORITY\\LocalService")
                created=True
                query=run_cmd("sc.exe","qc",name).stdout
                assert re.search(r"START_TYPE\s*:\s*2\b",query),query
                assert "LocalService" in query
                evidence["scm_auto_start_configured"]=True
                run_cmd("sc.exe","start",name)
                def state(number):
                    result=run_cmd("sc.exe","query",name,check=False)
                    return result.returncode==0 and bool(re.search(rf"STATE\s*:\s*{number}\b",result.stdout))
                wait(lambda:state(4))
                evidence["scm_running"]=True
                def retry():
                    status=json.loads((data/"service-status.json").read_text(encoding="utf-8"))
                    return status["state"]=="retry_wait" and status["attempt"]>=2 and status["worker_exit_code"]!=0
                wait(retry,65)
                evidence["failed_worker_retried"]=True
                assert not (data/"gateway.sqlite3").exists()
                evidence["invalid_profile_no_queue"]=True
                run_cmd("sc.exe","stop",name)
                wait(lambda:state(1),60)
                assert json.loads((data/"service-status.json").read_text(encoding="utf-8"))["state"]=="stopped"
                evidence["scm_stopped"]=True
                evidence["passed"]=True
            finally:
                if created:
                    run_cmd("sc.exe","stop",name,check=False)
                    try: wait(lambda:state(1),60)
                    except Exception: evidence["passed"]=False
                    run_cmd("sc.exe","delete",name)
                    created=False
    finally:
        if created:
            run_cmd("sc.exe","stop",name,check=False)
            run_cmd("sc.exe","delete",name,check=False)
        report.write_text(json.dumps(evidence),encoding="utf-8")
        print(json.dumps(evidence))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--service",required=True,type=Path)
    p.add_argument("--report",required=True,type=Path)
    args=p.parse_args()
    run(args.service.resolve(),args.report.resolve())
