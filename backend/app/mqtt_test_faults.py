"""One-shot, runner-local MQTT fault hooks for explicitly enabled cloud-test consumers.

This helper is dormant by default, cannot be enabled outside APP_ENV=cloud_test, accepts only
SHA-256 message fingerprints, and never logs or writes raw telemetry IDs or payloads.
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from pathlib import Path
from typing import Any

PLAN_NAME = "fault-plan.json"
MAX_PLAN_BYTES = 4096
MAX_HOLD_SECONDS = 90.0
MAX_DELAY_MS = 10_000


class MqttTestFaults:
    def __init__(self, control_dir: str | Path):
        self.control_dir = Path(control_dir).resolve()
        self.control_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.control_dir.chmod(0o700)
        self._lock = threading.Lock()
        self._forged_ack_publisher = None

    def set_forged_ack_publisher(self, publisher) -> None:
        """Install an API-consumer-local publisher for the explicit forged-ACK probe."""
        if not callable(publisher):
            raise TypeError("forged ACK publisher must be callable")
        self._forged_ack_publisher = publisher

    @classmethod
    def from_environment(cls) -> "MqttTestFaults | None":
        if os.getenv("ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED", "false").lower() != "true":
            return None
        if os.getenv("APP_ENV", "local").lower() != "cloud_test":
            raise RuntimeError("MQTT test fault injection is restricted to APP_ENV=cloud_test")
        raw_dir = os.getenv("ERPSON_MQTT_TEST_FAULT_CONTROL_DIR", "").strip()
        runner_temp = os.getenv("RUNNER_TEMP", "").strip()
        if not raw_dir or not runner_temp:
            raise RuntimeError("MQTT test fault injection requires a runner-local control directory")
        root = Path(runner_temp).resolve()
        directory = Path(raw_dir).resolve()
        if not directory.is_relative_to(root) or directory == root:
            raise RuntimeError("MQTT test fault control must be contained in RUNNER_TEMP")
        return cls(directory)

    @staticmethod
    def fingerprint(message_id: str) -> str:
        return hashlib.sha256(str(message_id).encode("utf-8")).hexdigest()

    def _load_plan(self) -> dict[str, Any] | None:
        plan_path = self.control_dir / PLAN_NAME
        try:
            if plan_path.stat().st_size > MAX_PLAN_BYTES:
                return None
            value = json.loads(plan_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return value if isinstance(value, dict) else None

    def _load_target(self, key: str) -> str | None:
        value = self._load_plan()
        target = value.get(key) if isinstance(value, dict) else None
        if isinstance(target, str) and len(target) == 64 and all(char in "0123456789abcdef" for char in target):
            return target
        return None

    def _persist_target(self, message_id: str) -> str | None:
        fingerprint = self.fingerprint(message_id)
        explicit = self._load_target("hold_before_persist_sha256")
        if explicit is not None:
            return explicit
        plan = self._load_plan()
        if not isinstance(plan, dict) or plan.get("hold_before_persist_next") is not True:
            return None
        target_path = self.control_dir / "persist-hold-target.json"
        with self._lock:
            try:
                if target_path.is_file():
                    value = json.loads(target_path.read_text(encoding="utf-8"))
                    target = value.get("message_id_sha256") if isinstance(value, dict) else None
                    return target if isinstance(target, str) else None
                descriptor = os.open(target_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                try:
                    value = json.loads(target_path.read_text(encoding="utf-8"))
                    target = value.get("message_id_sha256") if isinstance(value, dict) else None
                    return target if isinstance(target, str) else None
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    return None
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                json.dump({"message_id_sha256": fingerprint}, stream, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
            return fingerprint

    def _claim_fingerprint_once(self, action: str, fingerprint: str) -> str | None:
        with self._lock:
            claimed = self.control_dir / f"{action}.claimed"
            if claimed.exists():
                return None
            try:
                descriptor = os.open(claimed, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                return None
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                json.dump({"message_id_sha256": fingerprint}, stream, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
            return fingerprint

    def _claim_once(self, action: str, key: str, message_id: str) -> str | None:
        fingerprint = self.fingerprint(message_id)
        if self._load_target(key) != fingerprint:
            return None
        return self._claim_fingerprint_once(action, fingerprint)

    def _delay_target(self, message_id: str) -> tuple[str | None, int | None]:
        plan = self._load_plan()
        delay_ms = plan.get("delay_before_persist_ms") if isinstance(plan, dict) else None
        if type(delay_ms) is not int or not 1 <= delay_ms <= MAX_DELAY_MS:
            return None, None
        target = self._load_target("delay_before_persist_sha256")
        if target is not None:
            return target, delay_ms
        if not isinstance(plan, dict) or plan.get("delay_before_persist_next") is not True:
            return None, None
        target_path = self.control_dir / "persist-delay-target.json"
        with self._lock:
            try:
                value = json.loads(target_path.read_text(encoding="utf-8"))
                target = value.get("message_id_sha256") if isinstance(value, dict) else None
                if isinstance(target, str) and len(target) == 64 and all(
                        char in "0123456789abcdef" for char in target):
                    return target, delay_ms
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                pass
            fingerprint = self.fingerprint(message_id)
            try:
                descriptor = os.open(target_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                try:
                    value = json.loads(target_path.read_text(encoding="utf-8"))
                    target = value.get("message_id_sha256") if isinstance(value, dict) else None
                    return (target, delay_ms) if isinstance(target, str) else (None, None)
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    return None, None
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                json.dump({"message_id_sha256": fingerprint}, stream, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
            return fingerprint, delay_ms

    def delay_before_persist(self, message_id: str) -> None:
        """Inject one bounded delay immediately before canonical persistence, for cloud-test only."""
        fingerprint = self.fingerprint(message_id)
        target, delay_ms = self._delay_target(message_id)
        if target != fingerprint or delay_ms is None:
            return
        if self._claim_fingerprint_once("persist-delay", fingerprint) is None:
            return
        started = time.monotonic()
        self._write_evidence("persist-delay-entered.json", {
            "message_id_sha256": fingerprint,
            "requested_delay_ms": delay_ms,
            "entered_unix_seconds": round(time.time(), 3),
        })
        time.sleep(delay_ms / 1000)
        self._write_evidence("persist-delay-applied.json", {
            "message_id_sha256": fingerprint,
            "requested_delay_ms": delay_ms,
            "observed_delay_ms": round((time.monotonic() - started) * 1000, 3),
            "applied_unix_seconds": round(time.time(), 3),
        })

    def _write_evidence(self, name: str, value: dict[str, Any]) -> None:
        path = self.control_dir / name
        temp = path.with_suffix(path.suffix + ".tmp")
        with temp.open("w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o600)
        temp.replace(path)

    def before_persist(self, message_id: str, batch_id: str) -> None:
        """Apply an optional one-shot delay, then hold a targeted ID until runner release.

        Repeated deliveries stay held too. Otherwise a Gateway retry could bypass the first
        one-shot hook on another bounded worker and accidentally commit before the test observes
        broker PUBACK without persistence. Delay injection is independently one-shot and bounded.
        """
        self.delay_before_persist(message_id)
        fingerprint = self.fingerprint(message_id)
        if self._persist_target(message_id) != fingerprint:
            return
        release = self.control_dir / "release-persist-hold"
        if release.is_file():
            return
        claimed = self.control_dir / "persist-hold.claimed"
        first = False
        with self._lock:
            if not claimed.exists():
                try:
                    descriptor = os.open(claimed, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                except FileExistsError:
                    descriptor = None
                if descriptor is not None:
                    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                        json.dump({"message_id_sha256": fingerprint}, stream, sort_keys=True)
                        stream.flush()
                        os.fsync(stream.fileno())
                    first = True
        if first:
            batch_fingerprint = hashlib.sha256(str(batch_id).encode("utf-8")).hexdigest()
            self._write_evidence("persist-hold-entered.json", {
                "message_id_sha256": fingerprint,
                "batch_id_sha256": batch_fingerprint,
                "entered_unix_seconds": round(time.time(), 3),
            })
            plan = self._load_plan() or {}
            if plan.get("publish_forged_ack_for_hold") is True:
                publisher = self._forged_ack_publisher
                if publisher is None or publisher(message_id, batch_id) is not True:
                    self._write_evidence("forged-ack-publish-failed.json", {
                        "message_id_sha256": fingerprint,
                    })
                    raise RuntimeError("MQTT test forged ACK probe could not be published")
                self._write_evidence("forged-ack-published.json", {
                    "message_id_sha256": fingerprint,
                    "batch_id_sha256": batch_fingerprint,
                    "broker_puback_observed": True,
                })
        deadline = time.monotonic() + MAX_HOLD_SECONDS
        while time.monotonic() < deadline:
            if release.is_file():
                return
            time.sleep(0.05)
        if first:
            self._write_evidence("persist-hold-timeout.json", {"message_id_sha256": fingerprint})
        raise TimeoutError("MQTT test persistence hold release timed out")

    def before_ack_publish(self, message_id: str) -> None:
        """Deliberately omit one post-commit application ACK; the stable ID remains retryable."""
        fingerprint = self._claim_once("application-ack-drop", "drop_application_ack_sha256", message_id)
        if fingerprint is None:
            return
        self._write_evidence("application-ack-dropped.json", {
            "message_id_sha256": fingerprint,
            "dropped_unix_seconds": round(time.time(), 3),
            "after_database_commit": True,
        })
        raise RuntimeError("MQTT test application ACK intentionally withheld")
