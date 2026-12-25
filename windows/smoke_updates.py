"""Offline simulation with throwaway signing identity and real frozen preflight."""
import json
import hashlib
from pathlib import Path
import zipfile
import sqlite3
import tempfile
from contextlib import closing
from unittest.mock import patch
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from windows import pilot_updates as u
from windows.gateway_launcher import init_demo


def exercise(root):
    path=root/"profiles/s7/config.json"
    init_demo(path,11102,18000,"s7")
    cfg=path.read_bytes()
    db=path.with_name("gateway.sqlite3")
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("CREATE TABLE outbound(id TEXT)")
        conn.execute("INSERT INTO outbound VALUES ('queued')")
        conn.commit()
    original=db.read_bytes()
    key=Ed25519PrivateKey.generate()
    package=root/"bundle.zip"
    base=Path("dist/ForgeOS-Gateway")
    with zipfile.ZipFile(package,"w",zipfile.ZIP_DEFLATED) as z:
        for entry in base.rglob("*"):
            if entry.is_file():
                z.write(entry,entry.relative_to(base))
    payload=package.read_bytes()
    digest=hashlib.sha256(payload).hexdigest()
    errors=[]
    def fetch(name,limit,out):
        out.write(manifest if name=="latest.json" else data)
    def download(n,mode="ok"):
        nonlocal manifest,data
        signed=key.sign(f"forgeos-local-win64-v1:{n}:{digest}".encode())
        manifest=json.dumps(dict(sequence=n,sha256=digest,signature=signed.hex() if mode!="signature" else "00"*64)).encode()
        data=payload if mode!="hash" else b"bad"
        worker.download()
    manifest=data=None
    with patch.object(u,"PUBLIC",key.public_key().public_bytes_raw().hex()),patch.object(u,"fetch",fetch),patch.object(u.Updates,"report",lambda self,c,n:errors.append(c)):
        worker=u.Updates(root,path)
        download(1,"signature")
        download(1,"hash")
        assert errors==["U02","U03"] and worker.ready is None
        download(1)
        assert worker.ready==1,errors
        worker.begin()
        assert (worker.home/worker.state["backup"]/"gateway.sqlite3").exists()
        worker.promote()
        worker.commit()
        assert worker.state["active"]==1
        download(2)
        worker.begin()
        worker.promote()
        worker.fail()
        assert worker.state["active"]==1 and worker.exe(1).exists()
        download(2)
        assert worker.ready is None
        download(3)
        worker.begin()
        worker=u.Updates(root,path)
        assert worker.state["active"]==1 and worker.state["highest"]==3
        assert errors==["U02","U03","OK","U06","U07"],errors
        assert path.read_bytes()==cfg and db.read_bytes()==original
        print("PASS",errors,"unchanged queue and settings")


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as temp:
        exercise(Path(temp))
