"""Runner-local, test-only HTTP fault proxy and production Gateway lifecycle helpers."""
from __future__ import annotations
from gateway_test_process import launch_gateway

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urljoin

import httpx
import uvicorn

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))


class GatewayFaultProxy:
    """Forward normal HTTP to the real API, or fail/drop only selected local requests.

    The proxy binds loopback, is only used by E2E configurations, and does not mock successful
    Gateway API traffic. Blocked requests receive a 503 without reaching the API. Lost-ACK
    ingestion requests are first committed by the real API, then held past the sender's read timeout.
    """

    def __init__(self, upstream: str, *, lost_ack_delay_seconds: float = 35.0):
        self.upstream = upstream.rstrip("/")
        self.lost_ack_delay_seconds = lost_ack_delay_seconds
        self.blocked = False
        self.drop_next_ack = False
        self.blocked_request_count = 0
        self.blocked_batch_count = 0
        self.blocked_heartbeat_count = 0
        self.blocked_other_count = 0
        self.blocked_message_count = 0
        self.total_blocked_request_count = 0
        self.total_blocked_batch_count = 0
        self.total_blocked_heartbeat_count = 0
        self.total_blocked_other_count = 0
        self.total_blocked_message_count = 0
        self.first_blocked_request_at: float | None = None
        self.dropped_ack_count = 0
        self.forwarded_request_count = 0
        self.request_count = 0
        self.heartbeat_request_count = 0
        self.request_count_by_population = {"batch": 0, "heartbeat": 0, "other": 0, "fault_response": 0}
        self.successful_live_response_count = 0
        self.successful_live_response_monotonic: float | None = None
        self.response_observations: list[dict] = []
        self.upstream_transport_error_count = 0
        self.upstream_http_error_count = 0
        self.observed_ids: list[list[str]] = []
        self.dropped_ack_ids: list[str] = []
        self.dropped_ack_statuses: list[int] = []
        self._server: uvicorn.Server | None = None
        self._server_task: asyncio.Task | None = None
        self._port: int | None = None
        self._client: httpx.AsyncClient | None = None

    def reset_fault_window(self) -> None:
        self.blocked_request_count = 0
        self.blocked_batch_count = 0
        self.blocked_heartbeat_count = 0
        self.blocked_other_count = 0
        self.blocked_message_count = 0
        self.first_blocked_request_at = None

    @property
    def url(self) -> str:
        if self._port is None:
            raise RuntimeError("proxy_not_started")
        return f"http://127.0.0.1:{self._port}"

    async def __call__(self, scope, receive, send) -> None:
        request_started = time.monotonic()
        if scope["type"] == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        body = bytearray()
        while True:
            item = await receive()
            if item["type"] == "http.disconnect":
                return
            body.extend(item.get("body", b""))
            if not item.get("more_body", False):
                break
        path = scope.get("path", "/")
        is_ingest = path == "/api/telemetry/ingest/batch"
        is_heartbeat = path == "/api/gateway/heartbeat"
        self.request_count += 1
        self.request_count_by_population["batch" if is_ingest else "heartbeat" if is_heartbeat else "other"] += 1
        self.heartbeat_request_count += int(is_heartbeat)
        if self.blocked:
            self.blocked_request_count += 1
            self.total_blocked_request_count += 1
            self.request_count_by_population["fault_response"] += 1
            if self.first_blocked_request_at is None:
                self.first_blocked_request_at = time.monotonic()
            request_ids = []
            if is_heartbeat:
                self.blocked_heartbeat_count += 1
                self.total_blocked_heartbeat_count += 1
            elif not is_ingest:
                self.blocked_other_count += 1
                self.total_blocked_other_count += 1
            if is_ingest:
                try:
                    body_json = json.loads(body)
                    request_ids = [str(row.get("message_id")) for row in body_json.get("messages", [])
                                   if isinstance(row, dict) and row.get("message_id")]
                except (ValueError, TypeError, AttributeError):
                    pass
                self.blocked_batch_count += 1
                self.blocked_message_count += len(request_ids)
                self.total_blocked_batch_count += 1
                self.total_blocked_message_count += len(request_ids)
            payload = json.dumps({"detail": "runner-local transport interruption"}, separators=(",", ":")).encode()
            await send({"type": "http.response.start", "status": 503,
                        "headers": [(b"content-type", b"application/json"),
                                    (b"content-length", str(len(payload)).encode()),
                                    (b"connection", b"close")]})
            await send({"type": "http.response.body", "body": payload})
            self.response_observations.append({"path": "batch" if is_ingest else "heartbeat" if is_heartbeat else "other",
                "status": 503, "message_count": len(request_ids),
                "latency_ms": (time.monotonic()-request_started)*1000, "monotonic": time.monotonic()})
            return
        request_ids: list[str] = []
        if is_ingest:
            try:
                data = json.loads(body)
                request_ids = [str(row.get("message_id")) for row in data.get("messages", [])
                               if isinstance(row, dict) and row.get("message_id")]
            except (ValueError, TypeError, AttributeError):
                pass
        headers = {key.decode("latin-1"): value.decode("latin-1")
                   for key, value in scope.get("headers", [])
                   if key.lower() not in {b"host", b"content-length", b"connection"}}
        url = urljoin(self.upstream + "/", path.lstrip("/"))
        query = scope.get("query_string", b"")
        if query:
            url += "?" + query.decode("ascii", "replace")
        if self._client is None:
            raise RuntimeError("proxy_client_not_started")
        try:
            response = await self._client.request(scope["method"], url, content=bytes(body), headers=headers)
        except httpx.HTTPError:
            self.upstream_transport_error_count += 1
            payload = b'{"detail":"runner-local upstream transport error"}'
            await send({"type": "http.response.start", "status": 502,
                        "headers": [(b"content-type", b"application/json"),
                                    (b"content-length", str(len(payload)).encode()),
                                    (b"connection", b"close")]})
            await send({"type": "http.response.body", "body": payload})
            self.response_observations.append({"path": "batch" if is_ingest else "heartbeat" if is_heartbeat else "other",
                "status": 502, "message_count": len(request_ids),
                "latency_ms": (time.monotonic()-request_started)*1000, "monotonic": time.monotonic()})
            return
        self.forwarded_request_count += int(is_ingest)
        if not 200 <= response.status_code < 300:
            self.upstream_http_error_count += 1
        if is_ingest:
            self.observed_ids.append(request_ids)
        self.response_observations.append({"path": "batch" if is_ingest else "heartbeat" if is_heartbeat else "other",
            "status": int(response.status_code), "message_count": len(request_ids),
            "latency_ms": (time.monotonic()-request_started)*1000, "monotonic": time.monotonic()})
        if is_ingest and 200 <= response.status_code < 300:
            self.successful_live_response_count += 1
            self.successful_live_response_monotonic = time.monotonic()
        if is_ingest and self.drop_next_ack:
            self.drop_next_ack = False
            self.dropped_ack_count += 1
            self.dropped_ack_ids.extend(request_ids)
            self.dropped_ack_statuses.extend([int(response.status_code)] * len(request_ids))
            await asyncio.sleep(self.lost_ack_delay_seconds)
            return
        response_headers = [(key.lower().encode("latin-1"), value.encode("latin-1"))
                            for key, value in response.headers.items()
                            if key.lower() not in {"content-length", "transfer-encoding", "connection",
                                                   "content-encoding"}]
        response_headers.extend([(b"content-length", str(len(response.content)).encode()),
                                 (b"connection", b"close")])
        await send({"type": "http.response.start", "status": response.status_code,
                    "headers": response_headers})
        await send({"type": "http.response.body", "body": response.content})

    async def start(self) -> None:
        if self._server_task is not None:
            return
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        sock.listen(128)
        sock.setblocking(False)
        self._port = int(sock.getsockname()[1])
        self._client = httpx.AsyncClient(timeout=httpx.Timeout(45.0), trust_env=False)
        config = uvicorn.Config(self, host="127.0.0.1", port=self._port, log_level="error",
                                access_log=False, lifespan="on")
        self._server = uvicorn.Server(config)
        self._server_task = asyncio.create_task(self._server.serve(sockets=[sock]))
        deadline = asyncio.get_running_loop().time() + 10
        while asyncio.get_running_loop().time() < deadline:
            if self._server.started:
                return
            if self._server_task.done():
                raise RuntimeError("proxy_start_failed")
            await asyncio.sleep(.02)
        raise TimeoutError("proxy_start_timeout")

    async def close(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
        if self._server_task is not None:
            try:
                await asyncio.wait_for(self._server_task, timeout=5)
            except asyncio.TimeoutError:
                self._server_task.cancel()
                await asyncio.gather(self._server_task, return_exceptions=True)
        if self._client is not None:
            await self._client.aclose()
        self._server = None
        self._server_task = None
        self._client = None
        self._port = None


class ProductionGatewayRun:
    """Manage real simulator and Gateway subprocesses around one exact SQLite/config pair."""

    def __init__(self, *, workdir: Path, sqlite_path: Path, proxy_url: str, token: str,
                 run_id: str, tenant_id: str, factory_id: str, gateway_id: str,
                 machine_ids: tuple[str, ...], poll_interval_seconds: float = 2.0,
                 read_timeout_seconds: float = 8.0, batch_size: int = 5,
                 shutdown_drain_timeout_seconds: int = 45):
        self.workdir = workdir
        self.sqlite_path = sqlite_path
        self.proxy_url = proxy_url
        self.token = token
        self.run_id = run_id
        self.tenant_id = tenant_id
        self.factory_id = factory_id
        self.gateway_id = gateway_id
        self.machine_ids = machine_ids
        self.poll_interval_seconds = poll_interval_seconds
        self.read_timeout_seconds = read_timeout_seconds
        self.batch_size = batch_size
        self.shutdown_drain_timeout_seconds = shutdown_drain_timeout_seconds
        self.process: subprocess.Popen | None = None
        self.startup_duration_seconds: float | None = None
        self.simulator = None
        self.simulator_task: asyncio.Task | None = None
        self.simulator_stop: asyncio.Event | None = None
        self.config_path = workdir / "gateway-config.json"
        self.status_path = workdir / "gateway-status.json"
        self.log_path = workdir / "gateway.log"

    async def start(self) -> None:
        from gateway_backlog_harness import _poll_simulator, free_port, gateway_config, write_private_json
        from simulator.server import FactorySimulator

        self.workdir.mkdir(parents=True, exist_ok=True)
        endpoint = f"opc.tcp://127.0.0.1:{free_port()}/freeopcua/server/"
        if self.simulator is None:
            self.simulator = FactorySimulator(seed=241)
            for machine, machine_id in zip(self.simulator.machines, self.machine_ids):
                machine.machine_id = machine_id
            await self.simulator.start(endpoint)
            self.simulator_stop = asyncio.Event()
            self.simulator_task = asyncio.create_task(_poll_simulator(self.simulator, self.simulator_stop))
            self.endpoint = endpoint
        config = gateway_config(self.endpoint, self.sqlite_path, self.status_path, self.run_id,
                                self.tenant_id, self.factory_id, self.gateway_id, self.machine_ids)
        config.update({"backend_url": self.proxy_url, "poll_interval_seconds": self.poll_interval_seconds,
                       "http_timeout_seconds": self.read_timeout_seconds,
                       "http_connect_timeout_seconds": 3,
                       "http_read_timeout_seconds": self.read_timeout_seconds,
                       "http_write_timeout_seconds": 3, "http_pool_timeout_seconds": 2,
                       "http_max_connections": 3, "http_max_keepalive_connections": 3,
                       "batch_size": self.batch_size, "max_concurrency": 3,
                       "live_sender_workers": 2, "e2e_audit_enabled": True,
                       "shutdown_drain_timeout_seconds": self.shutdown_drain_timeout_seconds})
        if not self.config_path.exists():
            write_private_json(self.config_path, config)
        else:
            persisted = json.loads(self.config_path.read_text(encoding="utf-8"))
            if (persisted.get("sqlite_path") != str(self.sqlite_path)
                    or persisted.get("endpoint") != self.endpoint
                    or persisted.get("backend_url") != self.proxy_url
                    or persisted.get("benchmark_run_id") != self.run_id):
                raise RuntimeError("restart_configuration_identity_mismatch")
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        log_start_offset = self.log_path.stat().st_size if self.log_path.exists() else 0
        stream = self.log_path.open("ab")
        os.chmod(self.log_path, 0o600)
        env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(ROOT),
               "APP_ENV": "cloud_test", "PYTHONUNBUFFERED": "1", "GATEWAY_TOKEN": self.token,
               "GATEWAY_LOG_LEVEL": "INFO"}
        process_started = time.monotonic()
        self.process = launch_gateway([sys.executable, str(ROOT / "gateway/core.py"),
            "--config", str(self.config_path)], cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
            stdout=stream, stderr=subprocess.STDOUT)
        # Parent can close its descriptor; the Gateway child retains the log handle.
        stream.close()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError("gateway_process_exited_during_startup")
            if self.sqlite_path.exists() and self.log_path.exists():
                try:
                    with self.log_path.open("rb") as log:
                        log.seek(log_start_offset)
                        startup_log = log.read().decode("utf-8", "replace")
                    if "gateway_start transport=" in startup_log:
                        self.startup_duration_seconds = time.monotonic() - process_started
                        return
                except OSError:
                    pass
            await asyncio.sleep(.05)
        raise TimeoutError("gateway_startup_timeout")

    async def terminate_abruptly(self) -> float:
        if self.process is None or self.process.poll() is not None:
            raise RuntimeError("gateway_not_running")
        started = time.monotonic()
        self.process.kill()
        await asyncio.to_thread(self.process.wait, timeout=10)
        return time.monotonic() - started

    async def stop(self, *, graceful: bool = True) -> dict:
        result = {"exit_code": None, "graceful": False}
        if self.process is not None and self.process.poll() is None:
            if graceful:
                self.process.send_signal(signal.SIGTERM)
                try:
                    await asyncio.to_thread(self.process.wait, timeout=60)
                    result = {"exit_code": self.process.returncode, "graceful": self.process.returncode == 0}
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    await asyncio.to_thread(self.process.wait, timeout=10)
                    result = {"exit_code": self.process.returncode, "graceful": False}
            else:
                await self.terminate_abruptly()
                result = {"exit_code": self.process.returncode, "graceful": False}
        if self.simulator_stop is not None:
            self.simulator_stop.set()
        if self.simulator_task is not None:
            await asyncio.gather(self.simulator_task, return_exceptions=True)
        if self.simulator is not None:
            await self.simulator.stop()
            self.simulator = None
        return result
