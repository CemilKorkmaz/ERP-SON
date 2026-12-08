"""Private runner-local registry for live PostgreSQL QueuePool backend sessions.

This file is ephemeral, mode 0600, and never uploaded. Only labelled active DBAPI
connections are recorded; public reports contain aggregate counts, not backend PIDs.
"""
from __future__ import annotations

import json
import os
import re
import stat

_ALLOWED_LABELS = {"cloud_api", "opcua_e2e"}
_MAX_BYTES = 256 * 1024


def _registry_path() -> str:
    return os.getenv("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", "").strip()


def _valid_pid(value) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 2_147_483_647:
        return None
    return value


def record_pool_connection(action: str, backend_pid, process_label: str) -> None:
    """Append a bounded private open/close lifecycle event; diagnostics remain best-effort."""
    path = _registry_path()
    pid = _valid_pid(backend_pid)
    if not path or pid is None or action not in {"open", "close"} or process_label not in _ALLOWED_LABELS:
        return
    encoded = (json.dumps({"action": action, "backend_pid": pid,
        "process_label": process_label}, separators=(",", ":"), allow_nan=False) + "\n").encode()
    flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(path, flags, stat.S_IRUSR | stat.S_IWUSR)
        try:
            os.fchmod(fd, stat.S_IRUSR | stat.S_IWUSR)
            if os.fstat(fd).st_size + len(encoded) > _MAX_BYTES:
                return
            os.write(fd, encoded)
        finally:
            os.close(fd)
    except OSError:
        return


def active_backend_pids(path: str | None, process_label: str) -> set[int]:
    """Return only PIDs whose latest bounded event is open for an allowlisted process."""
    if process_label not in _ALLOWED_LABELS or not path:
        return set()
    try:
        target = os.path.realpath(path)
        if os.path.getsize(target) > _MAX_BYTES:
            return set()
        latest: dict[tuple[str, int], str] = {}
        with open(target, "r", encoding="utf-8") as handle:
            for line in handle:
                try:
                    item = json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if not isinstance(item, dict):
                    continue
                label = item.get("process_label")
                pid = _valid_pid(item.get("backend_pid"))
                action = item.get("action")
                if label in _ALLOWED_LABELS and pid is not None and action in {"open", "close"}:
                    latest[(label, pid)] = action
        return {pid for (label, pid), action in latest.items()
            if label == process_label and action == "open"}
    except (OSError, UnicodeDecodeError, ValueError):
        return set()


def attach_runtime_engine_registry(engine, process_label: str) -> None:
    """Track API/OPC UA engine backend PIDs without logging identifiers to reports."""
    if process_label not in _ALLOWED_LABELS or getattr(engine, "_erp_runtime_registry_attached", False):
        return
    from sqlalchemy import event
    setattr(engine, "_erp_runtime_registry_attached", True)

    def connected(dbapi_connection, connection_record):
        try:
            pid = _valid_pid(int(dbapi_connection.info.backend_pid))
        except (AttributeError, TypeError, ValueError):
            pid = None
        if pid is not None:
            connection_record.info["_erp_backend_pid"] = pid
            record_pool_connection("open", pid, process_label)

    def closed(_dbapi_connection, connection_record):
        pid = _valid_pid(connection_record.info.pop("_erp_backend_pid", None))
        if pid is not None:
            record_pool_connection("close", pid, process_label)

    event.listen(engine, "connect", connected)
    event.listen(engine, "close", closed)


def validated_api_application_name(value: str) -> bool:
    return bool(re.fullmatch(r"erp-son-ci-api-[0-9a-f]{12}", value or ""))


def validated_opcua_application_name(value: str) -> bool:
    return bool(re.fullmatch(r"erp-son-ci-opcua-[0-9a-f]{12}", value or ""))
