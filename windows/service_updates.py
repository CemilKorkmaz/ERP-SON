"""SCM worker release channel. Never use the local simulator signing domain."""
import json
import re
import time
import threading
import uuid
import httpx
from windows.pilot_updates import Updates, atomic, BASE
from windows.credential_store import load_token
from windows.commissioning import validate


class ServiceUpdates(Updates):
    channel = "service"
    manifest = "service.json"
    prefix = "service-"

    @classmethod
    def open(cls, worker, path):
        try:
            cfg = validate(path)
            if cfg["backend_url"] != BASE.split("/assets/")[0]:
                return None
            obj = cls.__new__(cls)
            obj.base_worker = worker
            obj.cfg = cfg
            obj.delivery = None
            obj.retry = 0
            obj.__init__(path.parent/"production-data",path)
            return obj
        except Exception:
            return None

    def preflight(self):
        return [["self-test"]]

    def report(self, code, seq):
        event = dict(code=code,sequence=seq)
        try:
            atomic(self.home/("event-"+uuid.uuid4().hex+".json"),event)
            atomic(self.home/"last.json",event)
            self.flush()
        except OSError:
            pass

    def flush(self):
        if self.delivery and self.delivery.is_alive():
            return
        self.retry=time.monotonic()+15
        def send():
            try:
                for p in sorted(self.home.glob("event-*.json"),key=lambda f:f.stat().st_mtime):
                    cfg=validate(self.profile)
                    if cfg!=self.cfg:
                        return
                    body={k:cfg[k] for k in ("tenant_id","factory_id","gateway_id")}
                    data=json.loads(p.read_text())
                    body.update(code=data["code"],sequence=data["sequence"])
                    response=httpx.post(cfg["backend_url"]+"/api/gateway/update-report",
                        headers={"X-Gateway-Token":load_token(self.profile,cfg)},json=body,
                        timeout=8,trust_env=False)
                    if response.status_code!=200 or not response.json().get("accepted"):
                        return
                    p.unlink()
            except Exception:
                return
        self.delivery=threading.Thread(target=send,daemon=True)
        self.delivery.start()

    def current(self):
        n=self.state["active"]
        return self.exe(n) if n else self.base_worker

    def reset(self):
        self.samples=[]

    def observe(self, stream):
        samples=self.samples
        def read():
            with stream:
                for line in stream:
                    match=re.search(rb"gateway_batch lane=live sent=([0-9]+) acked=([0-9]+)",line)
                    if match and int(match[1])==int(match[2]) and int(match[2])>0 and len(samples)<100:
                        samples.append(int(match[2]))
        threading.Thread(target=read,daemon=True).start()

    def tick(self,elapsed):
        if time.monotonic()>=self.retry:
            self.flush()
        healthy=len(self.samples)>=3 and sum(self.samples)>=3*len(self.cfg["machines"])
        if self.state.get("probation"):
            if healthy and elapsed>=15:
                self.commit()
            elif elapsed>max(90,6*self.cfg["poll_interval_seconds"]):
                return True
        else:
            self.poll()
            return bool(healthy and self.ready and not self.thread.is_alive())
        return False

    def transition(self,switch,code):
        if self.state.get("probation"):
            self.fail()
            return True
        if switch and code==0 and self.ready:
            self.begin()
            if self.state.get("trial"):
                self.promote()
            return True
        return False
