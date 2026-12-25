"""Simulate a worker failing after a successful nine-sample probe."""
import tempfile
import sys
import json
import httpx
import uuid
from pathlib import Path
from contextlib import nullcontext
from unittest.mock import patch
from windows import pilot_host as h
from windows.gateway_launcher import init_demo
from windows.pilot_updates import Updates


def exercise(root):
    cfg=root/'profiles'/'modbus_tcp'/'config.json'
    init_demo(cfg,15020,18000,'modbus_tcp')
    u=Updates(root,cfg)
    u.ready=1
    u.begin()
    seen=[]
    class StandIn:
        pid=999
        def __init__(self,args,**kw):
            self.bad=len(seen)==1
            seen.append(str(args[0]))
            p=Path(args[args.index('--config')+1])
            if len(seen)>2:
                cfg.with_name('pause.flag').touch()
            elif not self.bad:
                config=json.loads(p.read_text())
                rows=[dict(machine_id=m['machine_id'],quality='GOOD',message_id=str(uuid.uuid4()),source='simulation') for m in config['machines'] for i in range(3)]
                with httpx.Client(trust_env=False) as client:
                    assert len(client.post(config['backend_url']+'/api/telemetry/ingest/batch',headers={'X-Gateway-Token':'demo-gateway-token'},json={'messages':rows}).json()['results'])==9
        def poll(self):return 1 if self.bad else None
        def wait(self,timeout):return 0
    with (patch.object(h,'claim'), patch.object(h,'occupied',return_value=False),
          patch.object(h,'Updates',return_value=u),
          patch.object(h,'worker_job',return_value=nullcontext(lambda p:None)),
          patch.object(h.subprocess,'Popen',StandIn),
          patch.object(sys,'executable',str(root/'Pilot'/'ForgeOS-Pilot.exe')),
          patch.object(sys,'argv',['pilot','modbus_tcp']),
          patch.object(Updates,'report') as report):
        h.main()
        assert seen==[str(u.exe(1)),str(u.exe(1)),str(u.exe(0))],seen
        assert report.call_args.args==('U06',1)
        print('PASS: probe 9 GOOD, failed worker, fallback started')
    h.logging.shutdown()


if __name__=='__main__':
    with tempfile.TemporaryDirectory() as tmp:
        exercise(Path(tmp))
