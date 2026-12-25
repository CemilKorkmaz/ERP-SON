"""Signed, forward-only Gateway releases for the local Windows pilot."""
import ctypes
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import zipfile
from contextlib import closing
import httpx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from windows.release_pin import PUBLIC

BASE = "https://forgeos-erp-pilot.onrender.com/assets/gateway/"
EXE = "ForgeOS-Gateway.exe"
CODES = {
    "U01":"Sunucuya ulaÃ…Å¸Ã„Â±lamadÃ„Â±. Tekrar denenecek.",
    "U02":"SÃƒÂ¼rÃƒÂ¼m imzasÃ„Â± veya biÃƒÂ§imi geÃƒÂ§ersiz.",
    "U03":"Paket bozuk veya gÃƒÂ¼venli deÃ„Å¸il.",
    "U04":"Yeni sÃƒÂ¼rÃƒÂ¼m ÃƒÂ¶n kontrolÃƒÂ¼ geÃƒÂ§emedi.",
    "U05":"Ayar veya kuyruk yedeÃ„Å¸i alÃ„Â±namadÃ„Â±.",
    "U06":"Yeni sÃƒÂ¼rÃƒÂ¼m ÃƒÂ§alÃ„Â±Ã…Å¸madÃ„Â± veya ÃƒÂ¼ÃƒÂ§ fÃ„Â±rÃ„Â±ndan veri gelmedi. Ãƒâ€“nceki sÃƒÂ¼rÃƒÂ¼m seÃƒÂ§ildi.",
    "U07":"GeÃƒÂ§iÃ…Å¸ yarÃ„Â±da kaldÃ„Â±. Ãƒâ€“nceki sÃƒÂ¼rÃƒÂ¼m seÃƒÂ§ildi.",
    "U08":"GÃƒÂ¼ncelleme hazÃ„Â±rlanamadÃ„Â±.",
    "OK":"Yeni sÃƒÂ¼rÃƒÂ¼m ÃƒÂ¼ÃƒÂ§ fÃ„Â±rÃ„Â±ndan ÃƒÂ¶lÃƒÂ§ÃƒÂ¼m aldÃ„Â±.",
}


def atomic(path, data):
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf8") as f:
        json.dump(data, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def fetch(name, limit, dest):
    with httpx.stream("GET", BASE+name, timeout=20, trust_env=False) as res:
        res.raise_for_status()
        if res.status_code != 200:
            raise ValueError("Unexpected response")
        for block in res.iter_bytes(65536):
            limit -= len(block)
            if limit < 0:
                raise ValueError("Too large")
            dest.write(block)


def verify(raw, channel="local"):
    m = json.loads(raw)
    seq, digest = m["sequence"], m["sha256"]
    if type(seq) is not int or not 0 <= seq < 2**31 or not re.fullmatch(
            r"[0-9a-f]{64}" if seq else "", digest):
        raise ValueError("Manifest")
    Ed25519PublicKey.from_public_bytes(bytes.fromhex(PUBLIC)).verify(
        bytes.fromhex(m["signature"]), f"forgeos-{channel}-win64-v1:{seq}:{digest}".encode())
    return seq, digest


def unpack(package, folder, digest):
    with package.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest() != digest:
            raise ValueError("Checksum")
    with zipfile.ZipFile(package) as z:
        if len(z.infolist()) > 10000 or sum(x.file_size for x in z.infolist()) > 512*1024**2:
            raise ValueError("Archive size")
        for entry in z.infolist():
            name = entry.filename
            if (name != EXE and not name.startswith("_internal/")) or any(
                    not part or part.endswith((" ", ".")) or "\\" in part or ":" in part or
                    getattr(os.path,"isreserved",lambda x: Path(x).is_reserved())(part) for part in name.split("/")):
                raise ValueError("Archive path")
            target = folder/name
            target.parent.mkdir(parents=True, exist_ok=True)
            with z.open(entry) as src, target.open("xb") as dst:
                shutil.copyfileobj(src, dst)
    if not (folder/EXE).is_file():
        raise ValueError("Missing executable")


class Updates:
    channel = "local"
    manifest = "latest.json"
    prefix = ""

    def preflight(self):
        return [["self-test"],["check-config","--config",self.profile]]

    def __init__(self, root, profile):
        self.root, self.profile = root, profile
        self.home = root/"updates" if self.channel=="service" else profile.parent/"updates"
        self.home.mkdir(exist_ok=True)
        self.file = self.home/"state.json"
        self.state = json.loads(self.file.read_text()) if self.file.exists() else dict(active=0, highest=0)
        self.ready = None
        self.thread = None
        self.next_check = 0
        if self.state.get("trial") or self.state.get("probation"):
            self.fail("U07")

    def report(self, code, seq):
        line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} | {code} | {seq} | {CODES[code]}"
        logging.info(line)
        try:
            with (self.root/"Gateway-Updates.txt").open("a",encoding="utf-8-sig") as f:
                f.write(line+"\n")
        except OSError:
            logging.exception("Report unavailable")
        if code in ("U04","U05","U06","U07"):
            threading.Thread(target=ctypes.windll.user32.MessageBoxW,
                args=(None,line,"ForgeOS Gateway",0x30), daemon=True).start()

    def exe(self, seq):
        return (self.home/str(seq) if seq else self.root)/EXE

    def poll(self):
        if self.thread and self.thread.is_alive():
            return
        if time.monotonic() >= self.next_check and not self.ready:
            self.next_check = time.monotonic()+3600
            self.thread = threading.Thread(target=self.download, daemon=True)
            self.thread.start()

    def download(self):
        import io
        code, seq = "U01", 0
        try:
            buf = io.BytesIO()
            fetch(self.manifest,4096,buf)
            code = "U02"
            seq, digest = verify(buf.getvalue(),self.channel)
            if seq <= self.state["highest"]:
                return
            with tempfile.TemporaryDirectory(dir=self.home) as temp:
                package = Path(temp)/"package.zip"
                folder = Path(temp)/"worker"
                folder.mkdir()
                code = "U01"
                with package.open("wb") as f:
                    fetch(f"{self.prefix}{seq}.zip",96*1024**2,f)
                code = "U03"
                unpack(package, folder, digest)
                code = "U04"
                for args in self.preflight():
                    subprocess.run([folder/EXE,*args],cwd=folder,creationflags=subprocess.CREATE_NO_WINDOW,
                        check=True, timeout=45,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                code = "U08"
                dest = self.home/str(seq)
                if dest.exists():
                    dest.rename(self.home/f"unused-{seq}-{time.time_ns()}")
                folder.rename(dest)
            self.ready = seq
        except Exception:
            self.report(code,seq)

    def begin(self):
        seq, self.ready = self.ready, None
        try:
            backup = self.home/f"backup-{seq}-{time.time_ns()}"
            backup.mkdir()
            shutil.copy2(self.profile,backup/self.profile.name)
            db = self.home.parent/"gateway.sqlite3"
            if db.exists():
                with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as src, closing(
                        sqlite3.connect(backup/db.name)) as dst:
                    src.backup(dst)
                    if dst.execute("pragma quick_check").fetchone()!=("ok",):
                        raise ValueError("Invalid backup")
            updated = dict(self.state,trial=seq,highest=seq,backup=backup.name)
            atomic(self.file,updated)
            self.state = updated
        except Exception:
            self.report("U05",seq)

    def fail(self, code="U06"):
        old = self.state.copy()
        if old.pop("probation",False):
            seq = old["active"]
            old["active"] = old.pop("previous")
        else:
            seq = old.pop("trial")
        backup = self.home/self.state["backup"]/self.profile.name
        if self.channel=="local" and backup.read_bytes()!=self.profile.read_bytes():
            shutil.copy2(backup,self.profile)
        atomic(self.file,old)
        self.state = old
        self.report(code,seq)

    def promote(self):
        seq = self.state["trial"]
        new = dict(active=seq, highest=seq, previous=self.state["active"], probation=True, backup=self.state["backup"])
        atomic(self.file,new)
        self.state = new

    def commit(self):
        new = self.state.copy()
        new.pop("probation")
        atomic(self.file,new)
        self.state = new
        self.report("OK",new["active"])
