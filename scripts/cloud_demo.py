"""Run the local simulator/gateway/API/UI against the explicitly selected Supabase DB.

The supervisor owns only child processes it starts. Secrets are parsed from the ignored
.env.cloud.local file and passed only to the process that needs each variable.
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_URL = "https://dycumykhciwzplyiqftz.supabase.co"
ENV_FILE = ROOT / ".env.cloud.local"
PID_DIR = ROOT / ".demo-pids"
LOG_DIR = ROOT / ".demo-logs"
STOP_FILE = PID_DIR / "cloud.stop"
OWNER_FILE = PID_DIR / "cloud.owner.json"

REQUIRED = (
    "ERPSON_CLOUD_TEST_ENABLE", "ERPSON_SUPABASE_PROJECT_REF", "ERPSON_EXPECTED_DB_HOST",
    "SUPABASE_URL", "SUPABASE_JWT_ISSUER", "SUPABASE_JWT_AUDIENCE", "DATABASE_URL",
    "GATEWAY_TOKEN", "GATEWAY_CONFIG", "VITE_SUPABASE_URL", "VITE_SUPABASE_PUBLISHABLE_KEY",
)
SAFE_BASE_KEYS = ("PATH", "HOME", "USERPROFILE", "SystemRoot", "TEMP", "TMP", "VIRTUAL_ENV",
                  "PYTHONPATH", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")


def load_env() -> dict[str, str]:
    if not ENV_FILE.is_file():
        raise RuntimeError("Missing .env.cloud.local; copy .env.cloud.example and fill it locally. No services started.")
    values: dict[str, str] = {}
    for line_no, raw in enumerate(ENV_FILE.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise RuntimeError(f"Invalid .env.cloud.local line {line_no}: expected KEY=VALUE.")
        key, value = line.split("=", 1)
        key = key.strip()
        if not key.replace("_", "").isalnum() or not key or key[0].isdigit():
            raise RuntimeError(f"Invalid environment variable name on line {line_no}.")
        values[key] = value.strip()
    missing = [key for key in REQUIRED if not values.get(key)]
    if missing:
        raise RuntimeError("Missing required setting(s): " + ", ".join(missing) + ". No services started.")
    if values["ERPSON_CLOUD_TEST_ENABLE"] != "1":
        raise RuntimeError("ERPSON_CLOUD_TEST_ENABLE must be 1; no services started.")
    if values["ERPSON_SUPABASE_PROJECT_REF"] != "dycumykhciwzplyiqftz":
        raise RuntimeError("ERPSON_SUPABASE_PROJECT_REF must be dycumykhciwzplyiqftz; no services started.")
    if values["SUPABASE_URL"].rstrip("/") != EXPECTED_URL:
        raise RuntimeError("SUPABASE_URL does not match the authorized project; no services started.")
    if values["SUPABASE_JWT_ISSUER"].rstrip("/") != EXPECTED_URL + "/auth/v1":
        raise RuntimeError("SUPABASE_JWT_ISSUER does not match the authorized project.")
    if values["SUPABASE_JWT_AUDIENCE"] != "authenticated":
        raise RuntimeError("SUPABASE_JWT_AUDIENCE must be authenticated.")
    if values["VITE_SUPABASE_URL"].rstrip("/") != EXPECTED_URL:
        raise RuntimeError("VITE_SUPABASE_URL does not match the authorized project.")
    values.setdefault("APP_ENV", "cloud_test")
    if values["APP_ENV"] != "cloud_test":
        raise RuntimeError("Cloud demo only accepts APP_ENV=cloud_test; no services started.")
    values.setdefault("SIM_CONTROL_ENABLED", "true")
    values.setdefault("VITE_APP_ENV", "cloud")
    values.setdefault("VITE_SIM_CONTROL_ENABLED", "true")
    if values["VITE_APP_ENV"] != "cloud":
        raise RuntimeError("VITE_APP_ENV must be cloud for real Supabase Auth mode.")
    if values["VITE_SIM_CONTROL_ENABLED"] != "true":
        raise RuntimeError("VITE_SIM_CONTROL_ENABLED must be true for this local simulator test mode.")
    return values


def base_env() -> dict[str, str]:
    return {key: os.environ[key] for key in SAFE_BASE_KEYS if key in os.environ}


def child_env(values: dict[str, str], allowed: tuple[str, ...]) -> dict[str, str]:
    result = base_env()
    result.update({key: values[key] for key in allowed if key in values})
    return result


def wait_http(url: str, process: subprocess.Popen, label: str, timeout: int = 30,
              request_timeout: float = 2.0, interval: float = 0.5) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if process.poll() is not None:
            raise RuntimeError(f"{label} exited during startup (exit={process.returncode}); inspect its cloud log.")
        try:
            with urllib.request.urlopen(url, timeout=request_timeout) as response:
                if 200 <= response.status < 400:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(interval)
    raise RuntimeError(f"{label} did not become ready at {url} within {timeout}s.")


def numeric_setting(values: dict[str, str], key: str, default: float, minimum: float, maximum: float) -> float:
    try: value = float(values.get(key, str(default)))
    except ValueError: raise RuntimeError(f"{key} must be numeric; no services started.") from None
    if not minimum <= value <= maximum: raise RuntimeError(f"{key} must be between {minimum:g} and {maximum:g}.")
    return value


class Supervisor:
    def __init__(self) -> None:
        self.children: list[tuple[str, subprocess.Popen]] = []
        self.logs = []
        self.gateway_shutdown_timeout = 90

    def spawn(self, name: str, command: list[str], cwd: Path, env: dict[str, str]) -> subprocess.Popen:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        log = (LOG_DIR / f"cloud-{name}.log").open("ab", buffering=0)
        self.logs.append(log)
        child_environment = dict(env)
        child_environment.setdefault("PYTHONUNBUFFERED", "1")
        kwargs = {"cwd": str(cwd), "env": child_environment, "stdout": log, "stderr": subprocess.STDOUT}
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs["start_new_session"] = True
        process = subprocess.Popen(command, **kwargs)
        self.children.append((name, process))
        self.write_owner()
        print(f"Started {name} (pid={process.pid}); log: .demo-logs/cloud-{name}.log")
        return process

    def write_owner(self) -> None:
        PID_DIR.mkdir(parents=True, exist_ok=True)
        OWNER_FILE.write_text(json.dumps({"manager_pid": os.getpid(),
            "children": [{"name": name, "pid": process.pid} for name, process in self.children]}, indent=2),
            encoding="utf-8")

    def stop_children(self) -> None:
        for name, process in reversed(self.children):
            if process.poll() is not None:
                continue
            print(f"Stopping owned process {name} (pid={process.pid})")
            process.terminate()
            try:
                process.wait(timeout=self.gateway_shutdown_timeout if name == "gateway" else 8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        for log in self.logs:
            log.close()
        OWNER_FILE.unlink(missing_ok=True)
        STOP_FILE.unlink(missing_ok=True)

    def start(self) -> int:
        values = load_env()
        self.gateway_shutdown_timeout = numeric_setting(values,"GATEWAY_SHUTDOWN_TIMEOUT_SECONDS",90,10,300)
        config_path = (ROOT / values["GATEWAY_CONFIG"]).resolve()
        if ROOT not in config_path.parents or not config_path.is_file():
            raise RuntimeError("GATEWAY_CONFIG must point to an existing repository-local JSON config.")
        try:
            config = json.loads(config_path.read_text(encoding="utf-8"))
        except Exception:
            raise RuntimeError("GATEWAY_CONFIG is invalid JSON; no services started.") from None
        if config.get("transport") != "http" or config.get("source") != "simulation":
            raise RuntimeError("Cloud test Gateway config must use transport=http and source=simulation.")
        if config.get("backend_url", "").rstrip("/") != "http://127.0.0.1:8000":
            raise RuntimeError("Cloud test Gateway backend_url must be http://127.0.0.1:8000.")

        # Safe read-only check before any service is started; secrets go only to this subprocess.
        preflight_env = child_env(values, (
            "ERPSON_CLOUD_TEST_ENABLE", "ERPSON_SUPABASE_PROJECT_REF", "ERPSON_EXPECTED_DB_HOST",
            "SUPABASE_URL", "DATABASE_URL"))
        result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/cloud_preflight.py")],
            cwd=ROOT, env=preflight_env, check=False)
        if result.returncode:
            raise RuntimeError(f"Cloud PostgreSQL preflight failed with exit code {result.returncode}; no services started.")

        if OWNER_FILE.exists():
            raise RuntimeError("A cloud demo supervisor marker already exists. Check the existing session before starting another.")
        STOP_FILE.unlink(missing_ok=True)
        ports = {"api": values.get("API_PORT", "8000"), "sim": values.get("SIMULATOR_API_PORT", "8001"),
                 "ui": values.get("FRONTEND_PORT", "5173"), "opcua": values.get("OPCUA_PORT", "4840")}
        if not all(port.isdigit() and 1 <= int(port) <= 65535 for port in ports.values()):
            raise RuntimeError("API_PORT, SIMULATOR_API_PORT, FRONTEND_PORT and OPCUA_PORT must be valid TCP ports.")
        if (ports["api"], ports["ui"], ports["opcua"]) != ("8000", "5173", "4840"):
            raise RuntimeError("API_PORT, FRONTEND_PORT and OPCUA_PORT must remain 8000, 5173 and 4840 to match the verified callback, Vite proxy and generated Gateway config.")

        try:
            sim_env = child_env(values, ("SIM_CONTROL_ENABLED", "SIMULATOR_SEED"))
            sim_env["OPCUA_ENDPOINT"] = f"opc.tcp://127.0.0.1:{ports['opcua']}/freeopcua/server/"
            sim = self.spawn("simulator", [sys.executable, "-m", "uvicorn", "simulator.app:app",
                "--host", "127.0.0.1", "--port", ports["sim"]], ROOT, sim_env)
            readiness_timeout=numeric_setting(values,"SIMULATOR_STARTUP_TIMEOUT_SECONDS",30,5,300)
            probe_timeout=numeric_setting(values,"HEALTHCHECK_REQUEST_TIMEOUT_SECONDS",2,.2,10)
            probe_interval=numeric_setting(values,"HEALTHCHECK_INTERVAL_SECONDS",.5,.1,5)
            wait_http(f"http://127.0.0.1:{ports['sim']}/health",sim,"OPC UA Simulator",readiness_timeout,probe_timeout,probe_interval)

            api_env = child_env(values, ("DATABASE_URL", "APP_ENV", "SUPABASE_URL", "SUPABASE_JWT_ISSUER",
                "SUPABASE_JWT_AUDIENCE", "SUPABASE_SECRET_KEY", "SUPABASE_SERVICE_ROLE_KEY",
                "SUPABASE_AUTH_INVITE_REDIRECT_URL"))
            api_env.update({"MQTT_ACK_LISTENER_ENABLED": "false", "GATEWAY_TOKEN": "", "APP_ENV": "cloud_test"})
            api = self.spawn("api", [sys.executable, "-m", "uvicorn", "app.main:app", "--app-dir", "backend",
                "--host", "127.0.0.1", "--port", ports["api"]], ROOT, api_env)
            api_startup=numeric_setting(values,"API_STARTUP_TIMEOUT_SECONDS",90,10,600)
            wait_http(f"http://127.0.0.1:{ports['api']}/ready",api,"FastAPI readiness",api_startup,probe_timeout,probe_interval)

            node = os.environ.get("NODE_BINARY", "node")
            vite_js = ROOT / "frontend/node_modules/vite/bin/vite.js"
            if not vite_js.is_file():
                raise RuntimeError("Frontend dependencies missing. Run npm ci in frontend/ first.")
            ui_env = child_env(values, ("VITE_APP_ENV", "VITE_SUPABASE_URL", "VITE_SUPABASE_PUBLISHABLE_KEY",
                "VITE_SIM_CONTROL_ENABLED"))
            ui = self.spawn("frontend", [node, str(vite_js), "--host", "127.0.0.1", "--port", ports["ui"]],
                ROOT / "frontend", ui_env)
            ui_startup=numeric_setting(values,"FRONTEND_STARTUP_TIMEOUT_SECONDS",60,5,300)
            wait_http(f"http://127.0.0.1:{ports['ui']}/",ui,"Vite frontend",ui_startup,probe_timeout,probe_interval)

            gateway_env = child_env(values, ("GATEWAY_TOKEN",))
            gateway_env["APP_ENV"] = "cloud_test"
            gateway = self.spawn("gateway", [sys.executable, "gateway/core.py", "--config", str(config_path)], ROOT, gateway_env)
            print("Cloud demo started. UI: http://localhost:" + ports["ui"])
            print("API docs: http://localhost:" + ports["api"] + "/docs")
            print("Simulator API: http://localhost:" + ports["sim"] + "/docs")
            print("Stop in this terminal with Ctrl+C, or from another terminal run: python scripts/cloud_demo.py stop")
            while not STOP_FILE.exists():
                failed = [(name, p.returncode) for name, p in self.children if p.poll() is not None]
                if failed:
                    raise RuntimeError("Owned process exited unexpectedly: " + ", ".join(f"{n}={r}" for n, r in failed))
                time.sleep(0.5)
            return 0
        finally:
            self.stop_children()


def main() -> int:
    command = sys.argv[1] if len(sys.argv) > 1 else "start"
    if command == "stop":
        if not OWNER_FILE.exists():
            print("No active cloud demo supervisor marker; no processes were stopped.")
            return 0
        STOP_FILE.parent.mkdir(parents=True, exist_ok=True)
        STOP_FILE.write_text("stop requested\n", encoding="utf-8")
        print("Stop request sent to the cloud demo supervisor. It will stop only its owned child processes.")
        return 0
    if command != "start":
        print("Usage: python scripts/cloud_demo.py [start|stop]", file=sys.stderr)
        return 2
    try:
        return Supervisor().start()
    except KeyboardInterrupt:
        print("Cloud demo interrupted; stopping owned processes.")
        return 130
    except Exception as exc:
        print(f"Cloud demo not started or stopped safely: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
