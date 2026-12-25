"""Run the built Windows installer in disposable folders against loopback servers."""
import asyncio
import ctypes
import json
import socket
import struct
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from simulator.server import FactorySimulator

HOST = "127.0.0.1"
SETUP = Path("dist/ForgeOS-Protocol-Pilot-Setup.exe").resolve()


async def smoke(protocol, expected_port):
    samples = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            batch = data.get("messages", [])
            samples.extend(batch)
            body = json.dumps(dict(accepted=True, results=[
                dict(message_id=row["message_id"], accepted=True) for row in batch])).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with tempfile.TemporaryDirectory() as folder, HTTPServer((HOST, 0), Receiver) as api:
        app = Path(folder) / "pilot"
        subprocess.run([SETUP, "/VERYSILENT", "/SUPPRESSMSGBOXES", "/NORESTART",
                        f"/DIR={app}", f"/PROTOCOL={protocol}"], check=True, timeout=60)
        exe = app / "ForgeOS-Gateway.exe"
        cfg = app / "profiles" / protocol / "config.json"
        profile = json.loads(cfg.read_text())
        assert profile.get("input_protocol", "opcua") == protocol
        assert f":{expected_port}" in profile["endpoint"]
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]
        subprocess.run([exe, "update-demo", "--config", cfg, "--opcua-port", str(port),
                        "--api-port", str(api.server_port), "--poll-interval", "1"], check=True)
        subprocess.run([exe, "check-config", "--config", cfg], check=True)
        raw = b"".join(struct.pack(">ffffBBH", 650+i, 700, 14, 42, 7, 7, 0) for i in range(3))
        if protocol == "s7":
            import snap7.server
            sim = snap7.server.Server()
            memory = (ctypes.c_uint8*len(raw)).from_buffer_copy(raw)
            sim.register_area(snap7.type.SrvArea.DB, 1, memory)
            sim.start_to(HOST, tcp_port=port)
        elif protocol == "modbus_tcp":
            from pymodbus.datastore import ModbusSequentialDataBlock, ModbusServerContext, ModbusDeviceContext
            from pymodbus.server import ModbusTcpServer
            block = ModbusSequentialDataBlock(1, list(struct.unpack(">30H", raw)))
            ctx = ModbusServerContext(devices=ModbusDeviceContext(hr=block), single=True)
            sim = ModbusTcpServer(ctx, address=(HOST, port))
            await sim.serve_forever(background=True)
        else:
            sim = FactorySimulator(seed=21)
            await sim.start(f"opc.tcp://{HOST}:{port}/freeopcua/server/")
            await sim.step(1)
        threading.Thread(target=api.serve_forever, daemon=True).start()
        stop = cfg.with_name("stop.request")
        proc = await asyncio.create_subprocess_exec(exe, "run", "--config", cfg, "--stop-file", stop,
                                                    cwd=app, stdout=subprocess.DEVNULL)
        try:
            for _ in range(120):
                if len({s["machine_id"] for s in samples}) == 3 or proc.returncode is not None:
                    break
                await asyncio.sleep(.1)
        finally:
            stop.touch()
            try:
                await asyncio.wait_for(proc.wait(), 25)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                raise
            finally:
                api.shutdown()
                if protocol == "s7":
                    sim.stop()
                elif protocol == "modbus_tcp":
                    await sim.shutdown()
                else:
                    await sim.stop()
        assert proc.returncode == 0, proc.returncode
        assert len({s["machine_id"] for s in samples}) == 3, len(samples)
        assert all(s["quality"] == "GOOD" and s["source"] == "simulation" for s in samples)
        assert len({s["message_id"] for s in samples}) == len(samples)
        if protocol != "opcua":
            assert {s["values"]["temperature_actual"] for s in samples} == {650, 651, 652}
            assert all(s["values"]["gas_pressure_alarm"] for s in samples)
        assert json.loads(cfg.with_name("shutdown.json").read_text())["queue_end"] == 0
        print(protocol, "PASS", len(samples), flush=True)


if __name__ == "__main__":
    for name, default in (("modbus_tcp", 15020), ("s7", 11102), ("opcua", 4840)):
        asyncio.run(smoke(name, default))
