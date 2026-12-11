"""Secret-free helpers for the real Gateway → SQLite → MQTT production publisher path."""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def write_private_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8") as stream:
        os.chmod(temp, 0o600)
        json.dump(value, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)
    path.chmod(0o600)


async def start_simulator(machine_ids: tuple[str, ...]):
    """Return a started three-machine OPC UA simulator and its stop task/event."""
    import asyncio
    from simulator.server import FactorySimulator
    from gateway_backlog_harness import _poll_simulator

    endpoint = f"opc.tcp://127.0.0.1:{free_port()}/freeopcua/server/"
    simulator = FactorySimulator(seed=252)
    if len(simulator.machines) != len(machine_ids):
        raise RuntimeError("phase252_simulator_machine_count_mismatch")
    for machine, machine_id in zip(simulator.machines, machine_ids):
        machine.machine_id = machine_id
    await simulator.start(endpoint)
    stopped = asyncio.Event()
    task = asyncio.create_task(_poll_simulator(simulator, stopped))
    return simulator, endpoint, stopped, task


def source_manifest_ids(path: Path, *, strict: bool = False) -> tuple[set[str], list[dict[str, Any]]]:
    """Read a bounded JSONL manifest; strict consumers reject every malformed row."""
    if not path.is_file():
        return set(), []
    if path.stat().st_size > 16 * 1024 * 1024:
        raise RuntimeError("source_manifest_exceeds_limit")
    ids: set[str] = set()
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            if not line.strip():
                if strict:
                    raise RuntimeError("source_manifest_empty_record")
                continue
            try:
                item = json.loads(line)
            except (ValueError, TypeError) as exc:
                if strict:
                    raise RuntimeError("source_manifest_invalid_json") from exc
                continue
            if not isinstance(item, dict):
                if strict:
                    raise RuntimeError("source_manifest_invalid_record")
                continue
            message_id = item.get("message_id")
            if not isinstance(message_id, str) or not message_id:
                if strict:
                    raise RuntimeError("source_manifest_message_id_missing")
                continue
            ids.add(message_id)
            rows.append(item)
            if len(rows) > 100_000:
                raise RuntimeError("source_manifest_record_limit_exceeded")
    return ids, rows


def sqlite_mqtt_snapshot(path: Path) -> dict[str, Any]:
    """Read exact SQLite queue counts and ID sets from the production outbox/audit schema."""
    if not path.is_file():
        return {"available": False, "queue": None, "generated_ids": set(), "source_read_ids": set(),
                "attempted_ids": set(), "broker_puback_ids": set(), "application_ack_ids": set(),
                "acknowledged_ids": set(), "outbound_ids": set(), "error_ids": set(), "event_rows": []}
    uri = f"file:{path.resolve()}?mode=ro"
    with sqlite3.connect(uri, uri=True, timeout=3) as db:
        now = time.time()
        row = db.execute("""
            SELECT count(*),
              coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 THEN 1 ELSE 0 END),0),
              coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 THEN 1 ELSE 0 END),0),
              coalesce(sum(CASE WHEN error_blocked=1 THEN 1 ELSE 0 END),0),
              coalesce(sum(CASE WHEN lease_until>? THEN 1 ELSE 0 END),0),
              coalesce(sum(CASE WHEN retry_after>? AND error_blocked=0 THEN 1 ELSE 0 END),0)
            FROM outbound
        """, (now, now)).fetchone()
        error_queue = int(db.execute("SELECT count(*) FROM error_queue").fetchone()[0])
        retry_deferred = int(row[5])
        final_queue = {
            "pending": int(row[0]), "live_pending": int(row[1]), "history_pending": int(row[2]),
            "in_flight": int(row[4]), "blocked_pending": int(row[3]), "failed": error_queue,
            "error_queue": error_queue, "retry_deferred": retry_deferred,
        }
        outbound_ids = {str(value[0]) for value in db.execute("SELECT message_id FROM outbound")}
        error_ids = {str(value[0]) for value in db.execute("SELECT message_id FROM error_queue")}
        rows = db.execute("""
            SELECT event,message_id,recorded_at,monotonic_ns,duration_ms,remote_utc
            FROM gateway_audit ORDER BY event_id
        """).fetchall()
    event_rows = [(str(event), str(message_id), float(recorded_at), monotonic_ns,
                   duration_ms, remote_utc)
                  for event, message_id, recorded_at, monotonic_ns, duration_ms, remote_utc in rows]
    ids_by_event: dict[str, set[str]] = {}
    for event, message_id, *_ in event_rows:
        ids_by_event.setdefault(event, set()).add(message_id)
    return {
        "available": True,
        "queue": final_queue,
        "generated_ids": ids_by_event.get("generated", set()),
        "source_read_ids": ids_by_event.get("source_read", set()),
        "attempted_ids": ids_by_event.get("mqtt_publish_started", set()),
        "broker_puback_ids": ids_by_event.get("mqtt_broker_puback", set()),
        "application_ack_ids": ids_by_event.get("mqtt_application_ack_received", set()),
        "acknowledged_ids": ids_by_event.get("acknowledged", set()) | ids_by_event.get("duplicate_ack", set()),
        "outbound_ids": outbound_ids,
        "error_ids": error_ids,
        "event_rows": event_rows,
        "event_counts": {name: len(values) for name, values in ids_by_event.items()},
        "event_row_counts": {name: sum(1 for event, *_ in event_rows if event == name)
                             for name in ids_by_event},
        "retry_event_count": sum(1 for event, *_ in event_rows if event == "retry"),
        "integrity": db_integrity(path),
    }


def sqlite_mqtt_queue_state(path: Path) -> dict[str, int] | None:
    """Take a bounded, count-only queue sample without scanning the audit or age history."""
    if not path.is_file():
        return None
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=2) as db:
            now = time.time()
            row = db.execute("""
                SELECT count(*),
                  coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN error_blocked=1 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lease_until>? THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN retry_after>? AND error_blocked=0 THEN 1 ELSE 0 END),0)
                FROM outbound
            """, (now, now)).fetchone()
            failed = int(db.execute("SELECT count(*) FROM error_queue").fetchone()[0])
        return {"pending": int(row[0]), "live_pending": int(row[1]),
            "history_pending": int(row[2]), "blocked_pending": int(row[3]),
            "in_flight": int(row[4]), "retry_deferred": int(row[5]),
            "failed": failed, "error_queue": failed}
    except sqlite3.Error:
        return None


def sqlite_mqtt_pending_ids(path: Path) -> set[str]:
    """Return a private exact set only at explicit recovery checkpoints."""
    if not path.is_file():
        return set()
    with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=3) as db:
        return {str(row[0]) for row in db.execute("SELECT message_id FROM outbound")}


def sqlite_mqtt_message_evidence(path: Path, message_id: str) -> dict[str, Any]:
    """Fetch ordered audit events and queue presence for one selected ID, not whole snapshots."""
    if not path.is_file():
        return {"available": False, "outbound": False, "events": []}
    with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=3) as db:
        present = db.execute("SELECT 1 FROM outbound WHERE message_id=?", (message_id,)).fetchone() is not None
        try:
            rows = db.execute("""SELECT event,recorded_at,duration_ms,remote_utc
                FROM gateway_audit WHERE message_id=? ORDER BY event_id""", (message_id,)).fetchall()
        except sqlite3.Error:
            rows = []
    return {"available": True, "outbound": present,
        "events": [{"event": str(event), "recorded_at": float(recorded_at),
                    "duration_ms": duration, "remote_utc": remote}
                   for event, recorded_at, duration, remote in rows]}


def db_integrity(path: Path) -> str | None:
    if not path.is_file():
        return None
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=3) as db:
            return str(db.execute("PRAGMA integrity_check").fetchone()[0])
    except sqlite3.Error:
        return None


def percentiles(values: list[float]) -> dict[str, float | int | None]:
    clean = sorted(value for value in values if isinstance(value, (int, float)) and value >= 0)
    if not clean:
        return {"count": 0, "p50": None, "p95": None, "max": None}
    def q(fraction: float) -> float:
        return round(float(clean[min(len(clean)-1, max(0, int((len(clean)-1)*fraction)))]), 3)
    return {"count": len(clean), "p50": q(.5), "p95": q(.95), "max": round(float(clean[-1]), 3)}


def proc_sample(pid: int) -> dict[str, float | int] | None:
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="utf-8")
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8").split()
        rss = next(int(line.split()[1]) * 1024 for line in status.splitlines() if line.startswith("VmRSS:"))
        cpu = (int(stat[13]) + int(stat[14])) / os.sysconf("SC_CLK_TCK")
        return {"rss_bytes": rss, "cpu_seconds": cpu}
    except (OSError, StopIteration, ValueError, IndexError):
        return None


class MqttGatewayProcess:
    """Start/restart the production Gateway against one immutable config and SQLite file."""
    def __init__(self, *, config_path: Path, log_path: Path, workdir: Path, env: dict[str, str]):
        self.config_path = config_path
        self.log_path = log_path
        self.workdir = workdir
        self.env = dict(env)
        self.process: subprocess.Popen | None = None
        self.startup_offset = 0
        self.pid_file = self.log_path.with_name(self.log_path.name + ".pid")

    def _record_pid(self, pid: int) -> None:
        temporary = self.pid_file.with_suffix(self.pid_file.suffix + ".tmp")
        temporary.write_text(str(pid), encoding="ascii")
        temporary.chmod(0o600)
        temporary.replace(self.pid_file)
        self.pid_file.chmod(0o600)

    def _clear_recorded_pid(self) -> None:
        try:
            recorded = int(self.pid_file.read_text(encoding="ascii").strip())
        except (OSError, ValueError):
            return
        if self.process is not None and recorded == self.process.pid:
            try:
                self.pid_file.unlink()
            except FileNotFoundError:
                pass

    def start(self, timeout: float = 25.0) -> subprocess.Popen:
        if self.process is not None and self.process.poll() is None:
            raise RuntimeError("gateway_already_running")
        try:
            config = json.loads(self.config_path.read_text(encoding="utf-8"))
            transport = config.get("transport", "http")
        except (OSError, ValueError) as exc:
            raise RuntimeError("gateway_config_unavailable") from exc
        if transport not in {"http", "mqtt"}:
            raise RuntimeError("gateway_transport_invalid")
        self.workdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.log_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.log_path.touch(mode=0o600, exist_ok=True)
        os.chmod(self.log_path, 0o600)
        self.startup_offset = self.log_path.stat().st_size
        stream = self.log_path.open("ab")
        self.process = subprocess.Popen(
            [sys.executable, str(ROOT / "gateway/core.py"), "--config", str(self.config_path)],
            cwd=ROOT, env=self.env, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
            close_fds=True, start_new_session=True,
        )
        stream.close()
        self._record_pid(self.process.pid)
        expected = f"gateway_start transport={transport}".encode("ascii")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError("gateway_exited_during_startup")
            try:
                data = self.log_path.read_bytes()[self.startup_offset:]
            except OSError:
                data = b""
            if expected in data:
                return self.process
            time.sleep(.05)
        raise TimeoutError("gateway_startup_timeout")

    def kill(self, timeout: float = 10.0) -> int:
        if self.process is None:
            raise RuntimeError("gateway_not_started")
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=timeout)
        self._clear_recorded_pid()
        return int(self.process.returncode or 0)

    def stop(self, timeout: float = 210.0) -> dict[str, Any]:
        if self.process is None:
            return {"exit_code": None, "graceful": False}
        timed_out = False
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                self.process.kill()
                self.process.wait(timeout=10)
        self._clear_recorded_pid()
        return {"exit_code": self.process.returncode, "graceful": self.process.returncode == 0 and not timed_out,
                "timed_out": timed_out}
