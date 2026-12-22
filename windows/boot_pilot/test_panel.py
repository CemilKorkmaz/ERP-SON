"""Opt-in acceptance tests for the already running isolated Windows boot pilot."""
import base64
import json
import os
import socket
import sqlite3
import struct
import time
import unittest
import urllib.request
from pathlib import Path

ROOT = Path(r'C:\ProgramData\ForgeOSBootPilot\runtime')


def status(name):
    return json.loads((ROOT / name).read_text(encoding='utf8'))


def request(route):
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request('http://127.0.0.1:5173' + route,
                                 headers={'Authorization': 'Bearer demo-viewer-token'})
    with client.open(req, timeout=4) as response:
        return response.read()


@unittest.skipUnless(os.getenv('FORGEOS_TEST_LOCAL_BOOT') == '1', 'requires isolated pilot')
class PanelTest(unittest.TestCase):
    def test_client_reset(self):
        self.assertEqual(status('status.json')['stage'], 'three_good')
        before = status('web-status.json')
        self.assertEqual(before['status'], 'ready')
        data = status('status.json')['pids']
        self.assertIn(b'id="root"', request('/'))
        request('/simulator/health')
        with sqlite3.connect((ROOT / 'erp.db').as_uri() + '?mode=ro', uri=True) as db:
            last = db.execute('select max(id) from telemetry').fetchone()[0]
            for i in range(12):
                key = base64.b64encode(os.urandom(16)).decode()
                with socket.create_connection(('127.0.0.1', 5173), timeout=6) as sock:
                    sock.sendall(('GET /api/ws/telemetry?token=demo-viewer-token HTTP/1.1\r\n'
                                  'Host: 127.0.0.1:5173\r\nOrigin: http://127.0.0.1:5173\r\n'
                                  'Upgrade: websocket\r\nConnection: Upgrade\r\n'
                                  f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n').encode())
                    raw = b''
                    while b'\r\n\r\n' not in raw:
                        chunk = sock.recv(4096)
                        self.assertTrue(chunk)
                        raw += chunk
                    self.assertTrue(raw.startswith(b'HTTP/1.1 101 '))
                    if i in (0, 11):
                        payload = raw.split(b'\r\n\r\n', 1)[1]
                        while b'furnace-' not in payload:
                            chunk = sock.recv(4096)
                            self.assertTrue(chunk)
                            payload += chunk
                            self.assertLess(len(payload), 65536)
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('HH', 1, 0))
                time.sleep(.2)
            time.sleep(3)
            self.assertEqual(status('web-status.json'), before)
            self.assertEqual(status('status.json')['pids'], data)
            self.assertEqual(len(json.loads(request('/api/machines'))), 3)
            rows = db.execute("""select t.machine_id, count(*), count(distinct t.message_id),
                count(r.message_id) from telemetry t left join telemetry_ingestion_receipts r
                on r.message_id=t.message_id where t.id>? and t.quality='GOOD'
                group by t.machine_id""", (last,)).fetchall()
            self.assertEqual(len(rows), 3)
            self.assertTrue(all(n == unique == accepted for _, n, unique, accepted in rows))
            print('12 resets', before['pid'], data, rows)


if __name__ == '__main__':
    unittest.main()
