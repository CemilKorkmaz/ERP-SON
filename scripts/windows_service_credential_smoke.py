"""Credentialed SCM integration against disposable secure OPC UA and HTTPS fixtures."""
from __future__ import annotations

import json
from contextlib import closing
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import subprocess
import tempfile
import uuid

from windows_scm_smoke import run_cmd, wait


def run_credentialed(service, profile, token, receipt_ids):
    evidence={}
    name="ForgeOSGatewayCI"+uuid.uuid4().hex[:12]
    with tempfile.TemporaryDirectory(prefix="ForgeOS-Credentialed-",dir=os.environ["ProgramData"]) as temp:
        root=Path(temp)
        # Fresh isolated directory; remove inherited permissions and grant only
        # SYSTEM and administrators before copying private fixture material.
        run_cmd("icacls.exe",str(root),"/inheritance:r","/grant:r",
                "*S-1-5-18:(OI)(CI)F","*S-1-5-32-544:(OI)(CI)F","/Q")
        package=root/"package"
        shutil.copytree(service.parent.parent,package)
        service_copy=package/"Service"/service.name
        worker=package/"ForgeOS-Gateway.exe"
        profile_dir=root/"profile"
        data=profile_dir/"production-data"
        data.mkdir(parents=True)
        cfg=dict(profile)
        for field in ("client_certificate","client_private_key","server_certificate","https_ca_file"):
            if cfg[field]:
                path=profile_dir/(field+Path(cfg[field]).suffix)
                shutil.copyfile(cfg[field],path)
                cfg[field]=str(path)
        config=profile_dir/"commissioning.json"
        config.write_text(json.dumps(cfg),encoding="utf-8")
        binpath=f'"{service_copy}" --config "{config}" --service-name {name}'
        created=False

        def state(number):
            result=run_cmd("sc.exe","query",name,check=False)
            return result.returncode==0 and bool(re.search(rf"STATE\s*:\s*{number}\b",result.stdout))

        def provision(value):
            result=subprocess.run([str(service_copy),"--provision-token","--service-name",name],
                input=value+"\n",text=True,capture_output=True,timeout=110)
            assert value not in result.stdout+result.stderr
            return result.returncode

        try:
            run_cmd("sc.exe","create",name,"binPath=",binpath,"start=","auto","obj=","NT AUTHORITY\\LocalService")
            created=True
            run_cmd("sc.exe","sidtype",name,"unrestricted")
            sid=re.search(r"S-1-5-80(?:-\d+){5}",run_cmd("sc.exe","showsid",name).stdout).group(0)
            run_cmd("icacls.exe",str(root),"/grant:r",f"*{sid}:(OI)(CI)RX","/T","/Q")
            run_cmd("icacls.exe",str(data),"/grant:r",f"*{sid}:(OI)(CI)M","/T","/Q")
            run_cmd("sc.exe","failure",name,"reset=","86400","actions=","restart/5000/restart/15000/restart/60000")
            evidence["service_sid_acl_configured"]=True
            assert provision(token)==0, "Service-account DPAPI provisioning failed"
            wait(lambda:state(1))
            blob_path=data/"gateway-token.dpapi"
            blob=blob_path.read_bytes()
            assert blob and token.encode("ascii") not in blob
            evidence["service_account_dpapi_stored"]=True
            interactive=run_cmd(str(worker),"credential-status","--config",str(config),check=False)
            assert interactive.returncode!=0, "Interactive account must not decrypt service credential"
            evidence["interactive_account_decryption_refused"]=True
            assert provision(secrets.token_urlsafe(32))!=0
            wait(lambda:state(1))
            assert blob_path.read_bytes()==blob
            evidence["wrong_service_token_preserved"]=True
            for i in range(2):
                previous=set(receipt_ids())
                run_cmd("sc.exe","start",name)
                wait(lambda:state(4))
                wait(lambda:len(set(receipt_ids())-previous)>=3,75)
                run_cmd("sc.exe","stop",name)
                wait(lambda:state(1),100)
                shutdown=json.loads((data/"shutdown.json").read_text(encoding="utf-8"))
                assert shutdown["shutdown_reason"]=="external_stop"
                assert shutdown["shutdown_stages"]["sqlite_closed"]["completed"] is True
                assert shutdown["shutdown_stages"]["default_executor_shutdown"]["completed"] is True
                with closing(sqlite3.connect(data/"gateway.sqlite3")) as db:
                    assert db.execute("PRAGMA integrity_check").fetchone()==("ok",)
                    assert db.execute("SELECT count(*) FROM outbound").fetchone()==(0,)
                    assert db.execute("SELECT count(*) FROM error_queue").fetchone()==(0,)
                evidence["credentialed_scm_start_count"]=i+1
            evidence["credentialed_scm_delivery"]=True
            evidence["credentialed_scm_graceful_stop"]=True
            evidence["service_credential_reused"]=True
            assert token not in config.read_text(encoding="utf-8")
        finally:
            if created:
                run_cmd("sc.exe","stop",name,check=False)
                try: wait(lambda:state(1),100)
                finally: run_cmd("sc.exe","delete",name,check=False)
    return evidence
