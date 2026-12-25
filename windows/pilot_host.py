"""Interactive-user startup for the isolated local protocol pilot."""
import asyncio
import contextlib
import ctypes
import json
import logging
import logging.handlers
import os
from pathlib import Path
import sqlite3
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
import uuid
from urllib.parse import urlsplit
import psutil

from windows.gateway_launcher import validate
from windows.pilot_updates import Updates
from windows.gateway_service import worker_job
from simulator.server import FactorySimulator


def claim():
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateMutexW.restype = ctypes.c_void_p
    kernel.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_wchar_p]
    handle = kernel.CreateMutexW(None, False, r"Global\ForgeOS.Pilot.Supervisor.v1")
    if not handle or ctypes.get_last_error() == 183:
        raise SystemExit(0)
    return handle  # held until process exit


def occupied():
    return any((p.info["name"] or "").lower() == "forgeos-gateway.exe"
               for p in psutil.process_iter(["name"]))


def receiver(db, seen):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            self.connection.settimeout(5)
            if self.headers.get("X-Gateway-Token") != "demo-gateway-token":
                return self.send_error(403)
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 2097152:
                return self.send_error(400)
            data = json.loads(self.rfile.read(size))
            results = []
            if self.path == "/api/telemetry/ingest/batch":
                with contextlib.closing(sqlite3.connect(db)) as conn, conn:
                    conn.execute("CREATE TABLE IF NOT EXISTS samples(id TEXT PRIMARY KEY, body TEXT NOT NULL)")
                    for row in data["messages"]:
                        if row["source"] != "simulation":
                            raise ValueError("Only synthetic samples")
                        mid = row["message_id"]
                        conn.execute("INSERT OR IGNORE INTO samples VALUES (?,?)", (mid, json.dumps(row)))
                        results.append(dict(message_id=mid, accepted=True))
            elif self.path != "/api/gateway/heartbeat":
                return self.send_error(404)
            if results:
                with seen[0]:
                    for row in data["messages"]:
                        if row.get("quality")=="GOOD":
                            ids = seen[1].setdefault(row["machine_id"],set())
                            if len(ids)<3:
                                ids.add(row["message_id"])
            body = json.dumps(dict(accepted=True, results=results)).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    return Handler


async def run(cfg, path, exe, attach, updates, seen, trial, pause):
    protocol = cfg.get("input_protocol", "opcua")
    port = urlsplit(cfg["endpoint"]).port
    host = "127.0.0.1"
    if protocol == "opcua":
        sim = FactorySimulator()
        await sim.start(cfg["endpoint"])
    elif protocol == "s7":
        import snap7.server
        sim = snap7.server.Server()
        memory = (ctypes.c_uint8 * 60)()
        sim.register_area(snap7.type.SrvArea.DB, 1, memory)
        sim.start_to(host, tcp_port=port)
    else:
        from pymodbus.datastore import ModbusSequentialDataBlock, ModbusServerContext, ModbusDeviceContext
        from pymodbus.server import ModbusTcpServer
        block = ModbusSequentialDataBlock(1, [0]*30)
        ctx = ModbusServerContext(devices=ModbusDeviceContext(hr=block), single=True)
        sim = ModbusTcpServer(ctx, address=(host, port))
        await sim.serve_forever(background=True)
    process = None
    stop = path.with_name("stop-" + uuid.uuid4().hex + ".request")
    try:
        while not pause.exists():
            if protocol == "opcua":
                await sim.step(1)
            else:
                raw = b"".join(struct.pack(">ffffBBH", 600+i*10+time.time()%9, 650, 14, 42, 1, 1, 0)
                               for i in range(3))
                if protocol == "s7":
                    memory[:] = raw
                else:
                    block.setValues(1, list(struct.unpack(">30H", raw)))
            if process is None:
                if occupied():
                    return
                process = subprocess.Popen([exe, "run", "--config", path, "--stop-file", stop],
                    creationflags=subprocess.CREATE_NO_WINDOW, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL)
                try:
                    attach(process)
                except Exception:
                    process.terminate()
                    raise
                started = time.monotonic()
                logging.info("Gateway PID %d %s", process.pid, protocol)
            if process.poll() is not None:
                raise RuntimeError("Gateway exited")
            if trial or updates.state.get("probation"):
                with seen[0]:
                    healthy = all(len(seen[1].get(m["machine_id"], ())) >= 3 for m in cfg["machines"])
                if healthy and time.monotonic()-started >= 12:
                    if trial:
                        return True
                    updates.commit()
                elif time.monotonic()-started > max(60,4*cfg["poll_interval_seconds"]):
                    raise TimeoutError("Telemetry health")
            else:
                updates.poll()
                if updates.ready and not updates.thread.is_alive():
                    return "switch"
            await asyncio.sleep(1)
    finally:
        if process and process.poll() is None:
            stop.touch()
            if await asyncio.to_thread(process.wait, 30) != 0:
                raise RuntimeError("Gateway stop failed")
        if protocol == "opcua":
            await sim.stop()
        elif protocol == "s7":
            sim.stop()
        else:
            await sim.shutdown()


def main():
    claim()
    root = Path(sys.executable).parent.parent
    protocol = sys.argv[1]
    if protocol not in ("opcua", "s7", "modbus_tcp"):
        raise ValueError("Invalid protocol")
    path = root / "profiles" / protocol / "config.json"
    logging.basicConfig(level=logging.INFO, handlers=[logging.handlers.RotatingFileHandler(
        path.with_name("pilot.log"), maxBytes=1000000, backupCount=2, encoding="utf8")])
    if occupied():
        logging.info("Another Gateway is running")
        return
    cfg = validate(path)
    if cfg.get("input_protocol", "opcua") != protocol or cfg["backend_url"] != "http://127.0.0.1:18000":
        raise ValueError("Local pilot profile required")
    updates = Updates(root,path)
    pause = path.with_name("pause.flag")
    while not occupied() and not pause.exists():
        trial = updates.state.get("trial")
        seq = trial or updates.state["active"]
        try:
            seen = (threading.Lock(), {})
            current = path
            if trial:
                current = updates.home/updates.state["backup"]/"probe"/"config.json"
                current.parent.mkdir()
            with HTTPServer(("127.0.0.1", 0 if trial else 18000),
                            receiver(current.with_name("measurements.sqlite3"),seen)) as api:
                if trial:
                    probe = dict(cfg, backend_url=f"http://127.0.0.1:{api.server_port}",
                                 sqlite_path=str(current.with_name("gateway.sqlite3")),
                                 shutdown_status_path=str(current.with_name("shutdown.json")))
                    current.write_text(json.dumps(probe))
                validated = validate(current)
                threading.Thread(target=api.serve_forever, daemon=True).start()
                try:
                    with worker_job() as attach:
                        result = asyncio.run(run(validated,current,updates.exe(seq),attach,updates,seen,trial,pause))
                finally:
                    api.shutdown()
            if result == "switch":
                updates.begin()
            elif trial and result is True:
                updates.promote()
            elif trial:
                updates.fail()
        except Exception:
            logging.exception("Pilot startup failed")
            if updates.state.get("trial") or updates.state.get("probation"):
                updates.fail()
            else:
                time.sleep(30)


if __name__ == "__main__":
    main()
