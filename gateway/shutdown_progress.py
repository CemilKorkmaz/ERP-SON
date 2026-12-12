"""Durable, credential-free Gateway shutdown progress checkpoints."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

STAGES = (
    "signal_received",
    "collector_stopped",
    "drain_started",
    "drain_finished",
    "sender_workers_stopped",
    "heartbeat_stopped",
    "opcua_disconnected",
    "http_client_closed",
    "sqlite_closed",
    "main_coroutine_finished",
    "asyncio_run_shutdown_started",
    "default_executor_shutdown",
    "process_exited",
)


class ShutdownProgress:
    """Atomically persist stage checkpoints so a parent can read the last stage after SIGKILL."""

    def __init__(self, path: str | None):
        self.path = Path(path) if path else None
        self.signal_at: float | None = None
        self.phase_started: dict[str, float] = {}
        self.stages: dict[str, dict[str, Any]] = {
            name: {"completed": False, "elapsed_seconds": None, "duration_seconds": None}
            for name in STAGES
        }
        self.metadata: dict[str, Any] = {
            "shutdown_reason": None,
            "shutdown_duration_seconds": None,
            "queue_drain_duration_seconds": None,
            "queue_start": None,
            "queue_after_source_stop": None,
            "queue_after_drain": None,
            "sender_after_source_stop": None,
            "queue_end": None,
            "in_flight_end": None,
            "error_queue_end": None,
            "blocked_end": None,
            "drain_timed_out": None,
            "opcua_disconnect_fallback": False,
            "shutdown_failure_stage": None,
            "sender_http_requests": 0,
            "sender_http_errors": 0,
            "sender_retry_count": 0,
            "sender_timeouts": 0,
            "sender_rejected": 0,
            "sender_acknowledged": 0,
            "sender_inserted": 0,
            "sender_idempotent_duplicates": 0,
            "mqtt_transport_metrics": None,
            "mqtt_sender_healthy": True,
            "mqtt_sender_fatal_exception_class": None,
            "mqtt_sender_lifecycle": None,
        }
        self._write()

    def begin(self, stage: str) -> None:
        if stage not in self.stages:
            raise ValueError("unknown shutdown stage")
        self.phase_started[stage] = time.monotonic()

    def complete(self, stage: str) -> None:
        if stage not in self.stages:
            raise ValueError("unknown shutdown stage")
        now = time.monotonic()
        if stage == "signal_received" and self.signal_at is None:
            self.signal_at = now
        elapsed = max(0.0, now - self.signal_at) if self.signal_at is not None else 0.0
        started = self.phase_started.get(stage, now)
        self.stages[stage] = {
            "completed": True,
            "elapsed_seconds": round(elapsed, 4),
            "duration_seconds": round(max(0.0, now - started), 4),
        }
        self._write()

    def update(self, **values: Any) -> None:
        allowed = set(self.metadata)
        if set(values) - allowed:
            raise ValueError("unknown shutdown metadata")
        self.metadata.update(values)
        self._write()

    def failure(self, stage: str) -> None:
        if stage not in self.stages:
            raise ValueError("unknown shutdown failure stage")
        self.metadata["shutdown_failure_stage"] = stage
        self._write()

    def snapshot(self) -> dict[str, Any]:
        return {**self.metadata, "shutdown_stages": self.stages}

    def _write(self) -> None:
        if self.path is None:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temp = self.path.with_suffix(self.path.suffix + ".tmp")
            with temp.open("w", encoding="utf-8") as stream:
                json.dump(self.snapshot(), stream, sort_keys=True, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
            temp.chmod(0o600)
            temp.replace(self.path)
        except OSError:
            # A failed diagnostics write must not interrupt the durable telemetry/ACK path.
            return
