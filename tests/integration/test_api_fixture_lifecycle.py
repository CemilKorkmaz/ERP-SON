from __future__ import annotations

import socket
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool

from api_fixture_lifecycle import (ApiFixtureLifecycleError, start_fixture_server,
    stop_fixture_server, stop_subprocess, verify_fixture_readiness)


class ReadyApp:
    def __init__(self):
        self.fail_next_batch = 0
        self.partial_ack_message_id = None
        self.drop_next_batch_response = False
        self.response_delays = []
        self.response_delay_cycle = ()
        self.response_delay_index = 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return
        body = b"ready"
        await send({"type": "http.response.start", "status": 200,
            "headers": [(b"content-length", str(len(body)).encode())]})
        await send({"type": "http.response.body", "body": body})


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _context(port):
    engine = create_engine("sqlite://", poolclass=QueuePool, pool_size=3, max_overflow=0)
    sessions = sessionmaker(bind=engine)
    return {"api_url": f"http://127.0.0.1:{port}", "api_host": "127.0.0.1",
        "api_port": port, "state": ReadyApp(), "server": None, "server_thread": None,
        "runtime_engine": engine, "RuntimeSession": sessions,
        "runtime_pool_budget": {"pool_size": 3, "max_overflow": 0,
            "role_connection_limit": 4, "reserved_connections": 1},
        "main": SimpleNamespace(engine=engine, SessionLocal=sessions)}


def test_initial_fixture_readiness_and_shared_budget():
    ctx = _context(_free_port())
    try:
        assert start_fixture_server(ctx) == 200
        evidence = verify_fixture_readiness(ctx)
        assert evidence == {"ready_status": 200, "server_thread_alive": True,
            "endpoint_matches_fixture": True, "shared_engine": True,
            "pool_size": 3, "max_overflow": 0, "checked_out": 0,
            "role_limit": 4, "reserved_connections": 1}
    finally:
        stop_fixture_server(ctx)
        ctx["runtime_engine"].dispose()
    assert ctx["server"] is None and ctx["server_thread"] is None


def test_subprocess_replacement_then_fixture_restoration_on_same_endpoint():
    ctx = _context(_free_port())
    process = None
    try:
        assert start_fixture_server(ctx) == 200
        old_server = ctx["server"]
        stop_fixture_server(ctx)
        assert ctx["server"] is None and ctx["server_thread"] is None
        code = (
            "from http.server import BaseHTTPRequestHandler,HTTPServer\n"
            "class H(BaseHTTPRequestHandler):\n"
            " def do_GET(self):\n"
            "  self.send_response(200 if self.path=='/ready' else 404); self.end_headers(); self.wfile.write(b'ok')\n"
            " def log_message(self,*a): pass\n"
            f"HTTPServer(('127.0.0.1',{ctx['api_port']}),H).serve_forever()\n")
        process = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        import httpx
        deadline = time.monotonic() + 5
        while True:
            try:
                if httpx.get(ctx["api_url"] + "/ready", timeout=.2, trust_env=False).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if process.poll() is not None or time.monotonic() >= deadline:
                pytest.fail("temporary API subprocess did not become ready")
            time.sleep(.03)
        stopped = stop_subprocess(process)
        assert stopped["process_stopped"] is True
        process = None
        assert start_fixture_server(ctx) == 200
        assert ctx["server"] is not old_server
        assert verify_fixture_readiness(ctx)["ready_status"] == 200
    finally:
        if process is not None:
            stop_subprocess(process)
        stop_fixture_server(ctx)
        ctx["runtime_engine"].dispose()


def test_failed_fixture_startup_clears_stale_server_references(monkeypatch):
    ctx = _context(_free_port())
    def fail_thread_start(_thread):
        raise OSError("synthetic startup failure; no endpoint details")
    monkeypatch.setattr(threading.Thread, "start", fail_thread_start)
    try:
        with pytest.raises(ApiFixtureLifecycleError) as exc_info:
            start_fixture_server(ctx, timeout=1)
        assert exc_info.value.stage == "server_start_failure"
        assert exc_info.value.transport_exception_class == "OSError"
        assert ctx["server"] is None
        assert ctx["server_thread"] is None
    finally:
        stop_fixture_server(ctx)
        ctx["runtime_engine"].dispose()


def test_stopped_server_reproduces_connection_failure_and_readiness_fails_fast():
    ctx = _context(_free_port())
    import httpx
    try:
        assert start_fixture_server(ctx) == 200
        stop_fixture_server(ctx)
        with pytest.raises(httpx.ConnectError) as transport_exc:
            httpx.get(ctx["api_url"] + "/ready", timeout=.3, trust_env=False)
        assert type(transport_exc.value).__name__ == "ConnectError"
        with pytest.raises(ApiFixtureLifecycleError) as exc_info:
            verify_fixture_readiness(ctx)
        assert exc_info.value.stage == "server_thread_not_alive"
        assert "127.0.0.1" not in str(exc_info.value)
    finally:
        stop_fixture_server(ctx)
        ctx["runtime_engine"].dispose()
