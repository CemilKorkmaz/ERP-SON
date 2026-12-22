"""Exercise the installed monitor and panel on a spare port without SCM privileges."""
import json
import http.client
import traceback
import os
import socket
import sqlite3
import subprocess
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

import psutil


@unittest.skipUnless(os.getenv('FORGEOS_TEST_LOCAL_BOOT') == '1', 'requires isolated pilot')
class RecoveryTest(unittest.TestCase):
    def test_recovery(self):
        root = Path(r'C:\Program Files\ForgeOSBootPilot')
        runtime = Path(r'C:\ProgramData\ForgeOSBootPilot\runtime')
        source = (root / 'run.py').read_text(encoding='utf8')
        # Load only supervisor definitions. Never run the boot entry point in this test.
        definitions = source[source.index('children={}'):source.index('def request(')]
        with tempfile.TemporaryDirectory() as scratch, socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
            sock.close()
            env = dict(os.environ, BACKEND_PORT='8000', SIM_PORT='8001')
            ctx = dict(globals(), root=root, work=Path(scratch), host='127.0.0.1',
                       web=port, node=Path(r'C:\Program Files\nodejs\node.exe'),
                       stop=Path(scratch)/'stop.request', env=env)
            exec(definitions, ctx)
            monitor = ctx['monitor']
            children = ctx['children']
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with sqlite3.connect((runtime/'erp.db').as_uri()+'?mode=ro', uri=True) as db:
                start = db.execute('select max(id) from telemetry').fetchone()[0]
                processes = [psutil.Process(pid) for pid in
                             json.loads((runtime/'status.json').read_text())['pids'].values()]
                try:
                    for i in range(3):
                        deadline = time.monotonic()+20
                        while True:
                            ctx['check']()
                            self.assertTrue(all(p.is_running() for p in processes))
                            with opener.open('http://127.0.0.1:8000/health', timeout=2) as resp:
                                self.assertEqual(resp.status, 200)
                            if monitor.ready:
                                break
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(.2)
                        with opener.open(f'http://127.0.0.1:{port}/', timeout=2) as resp:
                            self.assertIn(b'id="root"', resp.read())
                        self.assertEqual(monitor.restarts, i)
                        if i < 2:
                            child = children['web']
                            child.terminate()
                            child.wait(timeout=5)
                    rows = db.execute("""select t.machine_id,count(*),count(distinct t.message_id),
                        count(r.message_id) from telemetry t left join telemetry_ingestion_receipts r
                        on t.message_id=r.message_id where t.id>? and quality='GOOD'
                        group by t.machine_id""", (start,)).fetchall()
                    print(port, [p.pid for p in processes], rows)
                    print((Path(scratch)/'boot.log').read_text())
                    self.assertEqual(len(rows), 3)
                    self.assertTrue(all(n == u == a for _, n, u, a in rows))
                finally:
                    for child in children.values():
                        if child.poll() is None:
                            child.terminate()
                            child.wait(timeout=5)


if __name__ == '__main__':
    unittest.main()
