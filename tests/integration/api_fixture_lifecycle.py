"""Lifecycle helpers for the shared disposable FastAPI fixture used by serial E2E tests."""
from __future__ import annotations

import re
import subprocess
import threading
import time
from urllib.parse import urlsplit


class ApiFixtureLifecycleError(RuntimeError):
    """Sanitized lifecycle/readiness failure; deliberately excludes endpoint and exception text."""
    def __init__(self, stage: str, transport_exception_class: str | None = None):
        super().__init__("disposable HTTP API fixture lifecycle check failed")
        self.stage = stage
        self.transport_exception_class = _safe_transport_exception(transport_exception_class)


def _safe_transport_exception(value: str | None) -> str | None:
    allowed = {"ConnectError", "ConnectTimeout", "ReadTimeout", "WriteTimeout", "PoolTimeout",
        "RemoteProtocolError", "ProtocolError", "TimeoutException", "NetworkError",
        "gaierror", "SSLError", "ConnectionRefusedError", "TimeoutError", "OSError"}
    if not isinstance(value, str):
        return None
    return value if value in allowed else "other"


def reset_fault_state(state) -> None:
    """Disarm only injected faults; retain request/response observations for test attribution."""
    state.fail_next_batch = 0
    state.partial_ack_message_id = None
    state.drop_next_batch_response = False
    state.response_delays.clear()
    state.response_delay_cycle = ()
    state.response_delay_index = 0


def clear_server_references(context) -> None:
    context["server"] = None
    context["server_thread"] = None


def stop_subprocess(process, *, terminate_timeout: float = 10.0, kill_timeout: float = 5.0) -> dict:
    """Terminate and join a disposable API process; report classes only, never argv/env."""
    if process is None:
        return {"process_stopped": True, "exit_code": None, "forced_kill": False,
            "cleanup_error_class": None}
    forced_kill = False
    cleanup_error_class = None
    exit_code = process.poll()
    if exit_code is None:
        try:
            process.terminate()
            exit_code = process.wait(timeout=terminate_timeout)
        except subprocess.TimeoutExpired:
            forced_kill = True
            try:
                process.kill()
                exit_code = process.wait(timeout=kill_timeout)
            except Exception as exc:
                cleanup_error_class = type(exc).__name__
        except Exception as exc:
            cleanup_error_class = type(exc).__name__
    stopped = process.poll() is not None
    return {"process_stopped": stopped, "exit_code": exit_code,
        "forced_kill": forced_kill, "cleanup_error_class": cleanup_error_class}


def stop_fixture_server(context, *, timeout: float = 10.0) -> None:
    server = context.get("server")
    thread = context.get("server_thread")
    if server is None and thread is None:
        return
    if server is not None:
        server.should_exit = True
    if thread is not None:
        thread.join(timeout=max(0.1, timeout))
        if thread.is_alive():
            raise ApiFixtureLifecycleError("server_shutdown_timeout")
    clear_server_references(context)


def _verify_context_endpoint(context) -> None:
    parsed = urlsplit(str(context.get("api_url", "")))
    host = context.get("api_host")
    port = context.get("api_port")
    if (parsed.scheme != "http" or parsed.hostname != host or parsed.port != port
            or parsed.username is not None or parsed.password is not None
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
        raise ApiFixtureLifecycleError("endpoint_mismatch")


def _readiness_request(context, *, timeout: float = 0.5) -> int:
    import httpx
    _verify_context_endpoint(context)
    server = context.get("server")
    thread = context.get("server_thread")
    if server is None or thread is None or not thread.is_alive() or not getattr(server, "started", False):
        raise ApiFixtureLifecycleError("server_thread_not_alive")
    try:
        with httpx.Client(timeout=timeout, trust_env=False, follow_redirects=False) as client:
            response = client.get(str(context["api_url"]).rstrip("/") + "/ready")
        if response.status_code != 200:
            raise ApiFixtureLifecycleError("readiness_non_200")
        return response.status_code
    except ApiFixtureLifecycleError:
        raise
    except Exception as exc:
        raise ApiFixtureLifecycleError("readiness_transport_failure", type(exc).__name__) from None


def start_fixture_server(context, *, timeout: float = 15.0) -> int:
    """Start a fresh Uvicorn Server/thread on the fixture port and require real /ready=200."""
    if context.get("server_thread") is not None and context["server_thread"].is_alive():
        raise ApiFixtureLifecycleError("server_already_running")
    clear_server_references(context)
    reset_fault_state(context["state"])
    try:
        import uvicorn
        server = uvicorn.Server(uvicorn.Config(context["state"],
            host=context["api_host"], port=int(context["api_port"]),
            log_level="error", lifespan="off", access_log=False))
        thread = threading.Thread(target=server.run, name="phase251-fixture-api", daemon=True)
        context["server"], context["server_thread"] = server, thread
        thread.start()
        deadline = time.monotonic() + max(0.5, timeout)
        last_exception_class = None
        while time.monotonic() < deadline:
            if not thread.is_alive():
                raise ApiFixtureLifecycleError("server_thread_exited", last_exception_class)
            try:
                return _readiness_request(context, timeout=min(0.5, max(0.1, deadline-time.monotonic())))
            except ApiFixtureLifecycleError as exc:
                if exc.stage == "readiness_transport_failure":
                    last_exception_class = exc.transport_exception_class
                elif exc.stage not in {"server_thread_not_alive"}:
                    raise
            time.sleep(0.05)
        raise ApiFixtureLifecycleError("readiness_timeout", last_exception_class)
    except Exception as exc:
        try:
            stop_fixture_server(context, timeout=2.0)
        except Exception:
            # Retain live references only if the server thread has not actually stopped,
            # so fixture teardown can retry without losing the current server handle.
            thread = context.get("server_thread")
            if thread is None or not thread.is_alive():
                clear_server_references(context)
        if isinstance(exc, ApiFixtureLifecycleError):
            raise
        raise ApiFixtureLifecycleError("server_start_failure", type(exc).__name__) from None


def verify_fixture_readiness(context, *, timeout: float = 1.0) -> dict:
    """Mandatory pre-comparator endpoint/thread/pool readiness and shared-engine proof."""
    status = _readiness_request(context, timeout=timeout)
    engine = context.get("runtime_engine")
    main = context.get("main")
    sessionmaker = context.get("RuntimeSession")
    if engine is None or main is None or main.engine is not engine:
        raise ApiFixtureLifecycleError("runtime_engine_identity_mismatch")
    if sessionmaker is None or sessionmaker.kw.get("bind") is not engine or main.SessionLocal.kw.get("bind") is not engine:
        raise ApiFixtureLifecycleError("runtime_sessionmaker_identity_mismatch")
    pool = engine.pool
    pool_size = int(pool.size())
    max_overflow = int(getattr(pool, "_max_overflow", -1))
    budget = context.get("runtime_pool_budget") or {}
    if (pool_size != 3 or max_overflow != 0
            or budget.get("pool_size") != 3 or budget.get("max_overflow") != 0
            or budget.get("role_connection_limit") != 4
            or budget.get("reserved_connections") != 1):
        raise ApiFixtureLifecycleError("runtime_pool_budget_mismatch")
    if int(pool.checkedout()) != 0:
        raise ApiFixtureLifecycleError("runtime_pool_checked_out_before_http")
    return {"ready_status": status, "server_thread_alive": True,
        "endpoint_matches_fixture": True, "shared_engine": True,
        "pool_size": pool_size, "max_overflow": max_overflow,
        "checked_out": int(pool.checkedout()), "role_limit": 4, "reserved_connections": 1}
