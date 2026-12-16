"""Installed service administration; only elevated operators, no plaintext persistence."""
from __future__ import annotations

import ctypes
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import winreg

NAME = "ForgeOSGateway"
FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)
CERT_FIELDS = ("client_certificate", "client_private_key", "server_certificate", "https_ca_file")


class InstalledService:
    def __init__(self):
        if os.name != "nt" or not ctypes.windll.shell32.IsUserAnAdmin():
            raise PermissionError("Administrator elevation required")
        self.install = Path(os.environ["ProgramFiles"]) / "ForgeOS Gateway"
        self.folder = Path(os.environ["ProgramData"]) / NAME
        self.config = self.folder / "commissioning.json"
        self.data = self.folder / "production-data"
        self.worker = self.install / "ForgeOS-Gateway.exe"
        self.host = self.install / "Service" / "ForgeOS-Gateway-Service.exe"
        self.sc = Path(os.environ["SystemRoot"]) / "System32" / "sc.exe"

    def verify_installation(self):
        script = self.install / "manage-install.ps1"
        powershell = Path(os.environ["SystemRoot"]) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"
        result = subprocess.run([str(powershell), "-NoLogo", "-NoProfile", "-NonInteractive",
            "-ExecutionPolicy", "Bypass", "-File", str(script), "-Action", "check",
            "-InstallRoot", str(self.install), "-DataRoot", str(self.folder)],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=45, creationflags=FLAGS)
        if result.returncode:
            raise PermissionError("Installation ownership or permissions failed verification")
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"SYSTEM\CurrentControlSet\Services" + "\\" + NAME) as key:
            path = winreg.QueryValueEx(key,"ImagePath")[0]
            account = winreg.QueryValueEx(key,"ObjectName")[0]
            sid_type = winreg.QueryValueEx(key,"ServiceSidType")[0]
        expected = f'"{self.host}" --config "{self.config}" --service-name {NAME}'
        if path.casefold()!=expected.casefold() or account.casefold() not in (
            r"nt authority\localservice",r"nt authority\local service") or sid_type!=1:
            raise PermissionError("Unexpected service registration")

    def state(self):
        # Query numeric SCM status; no localization dependency.
        from windows.service_provision import winapi, query
        _,api=winapi()
        scm=api.OpenSCManagerW(None,None,1)
        if not scm: raise OSError("SCM unavailable")
        service=None
        try:
            service=api.OpenServiceW(scm,NAME,4)
            if not service: raise OSError("Service unavailable")
            return query(api,service).state
        finally:
            if service: api.CloseServiceHandle(service)
            api.CloseServiceHandle(scm)

    def stopped(self):
        self.verify_installation()
        if self.state()!=1:
            raise RuntimeError("Stop service first")

    def cli(self, args, value="", timeout=90):
        result=subprocess.run(args,input=value,encoding="utf-8",errors="replace",
            capture_output=True,timeout=timeout,cwd=self.folder,creationflags=FLAGS)
        if result.returncode:
            raise RuntimeError("Operation rejected")
        return result

    def worker_command(self, command, value="", timeout=90):
        return self.cli([str(self.worker),command,"--config",str(self.config)],value,timeout)

    def import_material(self, path, field):
        # Content-addressed material: never overwrite the current profile's key.
        source=Path(path)
        if not source.is_absolute() or not source.is_file() or source.is_symlink():
            raise ValueError("Invalid certificate path")
        with source.open("rb") as stream:
            raw=stream.read(1024*1024+1)
        if not 0<len(raw)<=1024*1024:
            raise ValueError("Invalid certificate size")
        suffix=".pem" if raw.lstrip().startswith(b"-----BEGIN") else ".der"
        dest=self.folder/(field+"-"+hashlib.sha256(raw).hexdigest()+suffix)
        if dest.exists():
            if dest.is_symlink() or dest.read_bytes()!=raw:
                raise ValueError("Protected material conflict")
        else:
            with dest.open("xb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
        return str(dest)

    def save(self, profile):
        self.stopped()
        proposed=dict(profile)
        for field in CERT_FIELDS:
            if field=="https_ca_file" and not proposed[field]:
                proposed[field]=None
            else:
                proposed[field]=self.import_material(proposed[field],field)
        self.worker_command("save-production-profile",json.dumps(proposed,ensure_ascii=True),30)
        return json.loads(self.config.read_text(encoding="utf-8"))

    def read_profile(self):
        return json.loads(self.config.read_text(encoding="utf-8")) if self.config.exists() else None

    def test_and_provision(self, token):
        self.stopped()
        self.worker_command("commissioning-preflight",timeout=85)
        self.worker_command("commissioning-auth",token+"\n",20)
        self.cli([str(self.host),"--provision-token","--service-name",NAME],token+"\n",110)
        if self.state()!=1:
            raise RuntimeError("Provisioning has not stopped")

    def start(self):
        self.stopped()
        if not self.config.is_file() or not (self.data/"gateway-token.dpapi").is_file():
            raise ValueError("Profile and service token required")
        # Worker repeats all trust/auth checks under service identity before ingesting.
        self.worker_command("commissioning-preflight",timeout=85)
        self.cli([str(self.sc),"config",NAME,"start=","auto"],timeout=30)
        self.cli([str(self.sc),"start",NAME],timeout=30)
        self.wait_state(4,60)

    def stop(self):
        self.verify_installation()
        state=self.state()
        if state==1: return
        if state!=4: raise RuntimeError("Service transition in progress")
        self.cli([str(self.sc),"stop",NAME],timeout=30)
        self.wait_state(1,120)

    def wait_state(self, wanted, timeout):
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            if self.state()==wanted: return
            time.sleep(.25)
        raise TimeoutError("Service transition did not complete")

    def snapshot(self):
        state=self.state()
        result={"state":state,"credential_present":(self.data/"gateway-token.dpapi").is_file(),
                "worker_state":None}
        try:
            status=json.loads((self.data/"service-status.json").read_text(encoding="utf-8"))
            if state==4 and status.get("state") in {"starting_worker","worker_process_running","retry_wait","stopped"}:
                result["worker_state"]=status["state"]
        except (ValueError,OSError):
            pass
        return result
