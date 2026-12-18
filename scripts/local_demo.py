"""Local-only demo. Never reuse cloud profiles, queues, or numeric PID files."""
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.request

import psutil

HOST = "127.0.0.1"
DATA = Path(".demo-data")
DB = DATA / "erp.db"
LOG = Path(".demo-logs")
STATE = Path(".demo-pids/local.json")
ENDPOINT = f"opc.tcp://{HOST}:4840/freeopcua/server/"
PYTHON = sys.executable
URL = f"http://{HOST}:5173"


def environment():
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(
        ("DEMO_", "SUPABASE_", "ERPSON_", "VITE_", "MQTT_", "GATEWAY_", "OPCUA_",
         "AUTHORIZED_GATEWAYS", "UVICORN_", "SIMULATOR_", "PYTHONPATH"))}
    env.update(APP_ENV="local", DATABASE_URL=f"sqlite:///{DB.as_posix()}",
               VITE_APP_ENV="local", VITE_SUPABASE_URL="", VITE_SUPABASE_PUBLISHABLE_KEY="",
               GATEWAY_TOKEN="demo-gateway-token", OPCUA_ENDPOINT=ENDPOINT,
               SIM_CONTROL_ENABLED="true", MQTT_INGESTION_ENABLED="false",
               NO_PROXY="localhost,127.0.0.1", no_proxy="localhost,127.0.0.1")
    return env


def commands():
    web = [PYTHON, "-m", "uvicorn"]
    bind = ["--host", HOST, "--port"]
    return {
        "backend": web + ["app.main:app", "--app-dir", "backend"] + bind + ["8000"],
        "simulator": web + ["simulator.app:app"] + bind + ["8001"],
        "frontend": [shutil.which("node") or "node", "node_modules/vite/bin/vite.js"]
                    + bind + ["5173", "--strictPort"],
        "gateway": [PYTHON, "-m", "gateway.core", "--config", ".demo-data/config.json"],
    }


def stop(records):
    for name, args in reversed(list(commands().items())):
        if name not in records:
            continue
        pid, created = records[name]
        try:
            proc = psutil.Process(pid)
            if proc.create_time() != created or proc.cmdline()[1:] != args[1:]:
                print(f"Skipped changed process {pid} ({name})")
                continue
            # Windows venv launchers delegate to a child interpreter.
            group = proc.children(recursive=True)[::-1] + [proc]
            for item in group:
                try:
                    item.terminate()
                except psutil.NoSuchProcess:
                    pass
            _, alive = psutil.wait_procs(group, timeout=8)
            for item in alive:
                item.kill()
            if psutil.wait_procs(alive, timeout=4)[1]:
                raise RuntimeError(f"Cannot stop {name}")
        except psutil.NoSuchProcess:
            continue
    STATE.unlink(missing_ok=True)


def wait_for(children, check):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for name, child in children.items():
            if child.poll() is not None:
                raise RuntimeError(f"{name} exited. See {LOG}/{name}.log")
        try:
            if check():
                return
        except (OSError, sqlite3.OperationalError):
            pass
        time.sleep(0.5)
    raise RuntimeError("Demo readiness timed out. Inspect .demo-logs")


def ready():
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for url in (f"http://{HOST}:8000/health", f"http://{HOST}:8001/health", URL):
        with client.open(url, timeout=2) as response:
            if response.status != 200:
                return False
    return True


def start():
    env = environment()
    for port in (4840, 8000, 8001, 5173):
        # Windows may briefly keep a just-stopped demo's port in TIME_WAIT.
        deadline = time.monotonic() + 10
        while True:
            try:
                with socket.socket() as sock:
                    sock.bind((HOST, port))
                break
            except OSError as exc:
                if getattr(exc, "winerror", None) != 10048 or time.monotonic() >= deadline:
                    raise RuntimeError(f"Cannot bind demo port {HOST}:{port}") from exc
                time.sleep(0.5)
    subprocess.run(["node", "-e", "process.exit(+process.versions.node.split('.')[0]<20?1:0)"],
                   check=True, env=env)
    for folder in (DATA, LOG, STATE.parent):
        folder.mkdir(exist_ok=True)
    records, children = {}, {}
    with STATE.open("x") as f:
        json.dump(records, f)
    try:
        subprocess.run([shutil.which("npm.cmd" if os.name == "nt" else "npm") or "npm", "ci"],
                       cwd="frontend", env=env, check=True)
        subprocess.run([PYTHON, "-m", "alembic", "upgrade", "head"], env=env, check=True)
        config = json.loads(Path("gateway/config.example.json").read_text(encoding="utf8"))
        config.update(transport="http", endpoint=ENDPOINT, source="simulation",
                      backend_url=f"http://{HOST}:8000", sqlite_path=".demo-data/queue.sqlite3")
        from simulator.server import ALARM_EVENTS
        for machine in config["machines"]:
            for event in ALARM_EVENTS:
                tag = f"{event}_alarm"
                machine["tags"].append({"name": tag, "node_id": f"ns=2;s={machine['machine_id']}.{tag}"})
        (DATA / "config.json").write_text(json.dumps(config), encoding="utf8")
        expected = {m["machine_id"] for m in config["machines"]}
        with sqlite3.connect(DB) as db:
            baseline = db.execute("SELECT coalesce(max(id),0) FROM telemetry").fetchone()[0]
        db.close()
        for name, args in commands().items():
            if name == "gateway":
                wait_for(children, ready)
            with (LOG / (name + ".log")).open("wb") as log:
                child = subprocess.Popen(args, cwd="frontend" if name == "frontend" else ".",
                    stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env,
                    start_new_session=os.name != "nt",
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
            children[name] = child
            records[name] = [child.pid, psutil.Process(child.pid).create_time()]
            tmp = STATE.with_suffix(".tmp")
            tmp.write_text(json.dumps(records))
            tmp.replace(STATE)
        db = sqlite3.connect(DB)
        try:
            wait_for(children, lambda: expected and expected <= {row[0] for row in db.execute(
                "SELECT DISTINCT machine_id FROM telemetry WHERE id>? AND source='simulation'",
                (baseline,))})
        finally:
            db.close()
        print(f"Demo ready: {URL} ({len(expected)} machines) | Logs: {LOG}")
    except BaseException:
        stop(records)
        raise


if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parents[1])
    if sys.argv[1:] == ["start"]:
        start()
    elif sys.argv[1:] == ["stop"]:
        if STATE.exists():
            stop(json.loads(STATE.read_text()))
    else:
        raise SystemExit("Use start or stop")
