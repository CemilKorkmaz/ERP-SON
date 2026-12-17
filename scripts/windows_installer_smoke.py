"""Real Setup.exe lifecycle against the isolated production simulation.

Only run on a disposable Windows CI machine. Never touch an existing installation.
"""
from __future__ import annotations

from contextlib import closing
import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time

from windows_scm_smoke import run_cmd, wait

NAME="ForgeOSGateway"


def closed_log(path):
    """Only read the log after its writer has released the Windows file handle."""
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.CreateFileW.argtypes=[wintypes.LPCWSTR,wintypes.DWORD,wintypes.DWORD,ctypes.c_void_p,wintypes.DWORD,wintypes.DWORD,wintypes.HANDLE]
    kernel.CreateFileW.restype=wintypes.HANDLE
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    kernel.CloseHandle.restype=wintypes.BOOL
    handle=kernel.CreateFileW(str(path),0x80000000,0,None,3,0x80,None)
    if not handle or handle==ctypes.c_void_p(-1).value:
        return None
    kernel.CloseHandle(handle)
    raw=path.read_bytes()
    encoding="utf-16" if raw.startswith((b"\xff\xfe",b"\xfe\xff")) else "utf-8-sig"
    return raw.decode(encoding,errors="replace")


def read_rows(path, query):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=3)) as db:
        return db.execute(query).fetchall()


def state(number):
    result=run_cmd("sc.exe","query",NAME,check=False)
    return result.returncode==0 and bool(re.search(rf"STATE\s*:\s*{number}\b",result.stdout))


def run_installer(setup, profile, token, receipt_ids, outage, restore):
    evidence={}
    install=Path(os.environ["ProgramFiles"])/"ForgeOS Gateway"
    root=Path(os.environ["ProgramData"])/NAME
    data=root/"production-data"
    config=root/"commissioning.json"
    queue=data/"gateway.sqlite3"
    credential=data/"gateway-token.dpapi"
    service=install/"Service"/"ForgeOS-Gateway-Service.exe"
    uninstall=install/"unins000.exe"
    assert not install.exists() and not root.exists()
    assert run_cmd("sc.exe","query",NAME,check=False).returncode==1060
    assert "RUNNER_TEMP" in os.environ, "Disposable CI runner required"
    offline=False
    with tempfile.TemporaryDirectory(prefix="forgeos-setup-",dir=os.environ["RUNNER_TEMP"]) as tmp:
        logs=Path(tmp)

        def invoke(exe,label):
            log=logs/(label+".log")
            result=subprocess.run([str(exe),"/VERYSILENT","/SUPPRESSMSGBOXES","/NORESTART",
                "/SP-",f"/LOG={log}"],capture_output=True,text=True,timeout=300)
            try:
                if result.returncode!=0:
                    raise RuntimeError(f"{label} failed: {result.returncode}")
                if exe==uninstall:
                    # Inno's original uninstaller launches a temporary copy.
                    # Waiting for the original EXE alone is not completion.
                    def completed():
                        contents=closed_log(log)
                        return bool(contents and "Uninstallation process succeeded." in contents
                            and not uninstall.exists() and not service.exists()
                            and run_cmd("sc.exe","query",NAME,check=False).returncode==1060)
                    wait(completed,120)
                else:
                    wait(lambda:closed_log(log) is not None,30)
            except Exception:
                try:
                    contents=closed_log(log)
                    if contents:
                        print(contents[-12000:].encode("ascii",errors="backslashreplace").decode("ascii"),flush=True)
                except OSError:
                    pass
                raise

        def safe_pending():
            try:
                return {r[0] for r in read_rows(queue,"SELECT message_id FROM outbound")}
            except sqlite3.Error:
                return set()

        try:
            invoke(setup,"clean-install")
            assert service.is_file() and uninstall.is_file() and data.is_dir()
            assert state(1) and not config.exists() and not queue.exists()
            qc=run_cmd("sc.exe","qc",NAME).stdout
            assert "LocalService" in qc and re.search(r"START_TYPE\s*:\s*3\b",qc)
            assert re.search(r"SERVICE_SID_TYPE\s*:\s*UNRESTRICTED",run_cmd("sc.exe","qsidtype",NAME).stdout)
            evidence["clean_install"]=True
            evidence["uncommissioned_service_not_started"]=True
            from windows.service_admin import InstalledService
            admin=InstalledService()
            admin.verify_installation()
            assert admin.state()==1 and admin.read_profile() is None
            cfg=admin.save(profile)
            assert all(Path(cfg[k]).parent==root for k in
                ("client_certificate","client_private_key","server_certificate","https_ca_file") if cfg[k])
            original_cfg=config.read_bytes()
            admin.test_and_provision(token)
            original_blob=credential.read_bytes()
            assert original_blob and token.encode("ascii") not in original_blob
            evidence["admin_profile_and_protected_material_saved"]=True
            evidence["admin_token_provisioned"]=True
            try:
                admin.test_and_provision("invalid-synthetic-credential")
            except RuntimeError:
                pass
            else:
                raise AssertionError("Invalid credential accepted")
            assert credential.read_bytes()==original_blob and config.read_bytes()==original_cfg
            evidence["admin_invalid_token_preserved"]=True
            gui=install/"Admin"/"ForgeOS-Gateway-Admin.exe"
            report=logs/"admin-ui.json"
            draft=logs/"customer-commissioning-draft.json"
            draft.write_text(json.dumps({**cfg,"client_certificate":"","client_private_key":"",
                "server_certificate":"","https_ca_file":None}),encoding="utf-8")
            p=subprocess.run([str(gui),"--smoke-report",str(report),"--smoke-draft",str(draft)],timeout=90)
            gui_report=json.loads(report.read_text(encoding="utf-8"))
            assert p.returncode==0 and gui_report["passed"] and gui_report["draft_imported_without_save"]
            assert config.read_bytes()==original_cfg and credential.read_bytes()==original_blob
            evidence["installed_admin_gui_imported_draft_without_save"]=True
            evidence["installed_admin_gui_loaded_profile"]=True
            before=set(receipt_ids())
            admin.start()
            wait(lambda:state(4))
            wait(lambda:len(set(receipt_ids())-before)>=3,80)
            evidence["installed_service_delivery"]=True
            evidence["admin_service_start"]=True
            admin.stop()
            assert state(1)
            evidence["admin_service_stop"]=True
            # SCM RUNNING only confirms the supervisor has started. The new
            # collector must finish its online auth and OPC UA preflight before
            # we deliberately disconnect the API; otherwise it cannot collect.
            before_restart=set(receipt_ids())
            admin.start()
            wait(lambda:state(4))
            wait(lambda:len(set(receipt_ids())-before_restart)>=3,80)
            evidence["admin_service_restart_delivery"]=True
            outage()
            offline=True
            try:
                wait(lambda:len(safe_pending())>=3,60)
            except RuntimeError:
                print("Offline collection diagnostics: "+json.dumps({
                    "service":admin.snapshot(),"pending_count":len(safe_pending()),
                    "new_receipts_since_restart":len(set(receipt_ids())-before_restart)}),flush=True)
                raise
            pending=safe_pending()
            assert len(pending)>=3 and pending.isdisjoint(set(receipt_ids()))
            invoke(setup,"in-place-reinstall")
            assert config.read_bytes()==original_cfg and credential.read_bytes()==original_blob
            assert pending<=safe_pending()
            assert read_rows(queue,"PRAGMA integrity_check")==[("ok",)]
            assert state(4)
            assert re.search(r"START_TYPE\s*:\s*2\b",run_cmd("sc.exe","qc",NAME).stdout)
            evidence["reinstall_preserved_profile_and_dpapi"]=True
            evidence["reinstall_preserved_offline_ids"]=len(pending)
            evidence["reinstall_preserved_auto_start"]=True
            restore()
            offline=False
            wait(lambda:pending<=set(receipt_ids()) and pending.isdisjoint(safe_pending()),90)
            evidence["reinstall_recovered_receipts"]=len(pending)
            invoke(uninstall,"uninstall")
            wait(lambda:run_cmd("sc.exe","query",NAME,check=False).returncode==1060,60)
            assert not service.exists() and not uninstall.exists()
            evidence["uninstaller_child_completed"]=True
            assert config.read_bytes()==original_cfg and credential.read_bytes()==original_blob
            assert read_rows(queue,"PRAGMA integrity_check")==[("ok",)]
            evidence["uninstalled_service_and_binaries"]=True
            evidence["uninstall_retained_profile_and_queue"]=True
            evidence["passed"]=True
        finally:
            print("Installer lifecycle evidence: "+json.dumps(evidence),flush=True)
            if offline:
                restore()
            if uninstall.exists():
                try: invoke(uninstall,"cleanup")
                except Exception: pass
            if run_cmd("sc.exe","query",NAME,check=False).returncode==0:
                run_cmd("sc.exe","stop",NAME,check=False)
                try: wait(lambda:state(1),100)
                finally: run_cmd("sc.exe","delete",NAME,check=False)
            # These paths did not exist at entry and contain only fixture material.
            if root.exists(): shutil.rmtree(root)
            if install.exists(): shutil.rmtree(install)
    return evidence
