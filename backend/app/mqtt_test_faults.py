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
MAX_DELAY_COUNT = 8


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

    @staticmethod
    def _valid_fingerprint(value: Any) -> bool:
        return (isinstance(value, str) and len(value) == 64
            and all(char in "0123456789abcdef" for char in value))

    @classmethod
    def _fingerprints_in(cls, value: Any) -> list[str] | None:
        if not isinstance(value, dict):
            return None
        hashes = value.get("message_id_sha256s")
        if hashes is None:
            single = value.get("message_id_sha256")
            hashes = [single] if cls._valid_fingerprint(single) else []
        if (not isinstance(hashes, list) or len(hashes) > MAX_DELAY_COUNT
                or any(not cls._valid_fingerprint(item) for item in hashes)
                or len(set(hashes)) != len(hashes)):
            return None
        return list(hashes)

    def _read_control_json(self, path: Path) -> dict[str, Any] | None:
        try:
            if path.stat().st_size > MAX_PLAN_BYTES:
                return None
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return value if isinstance(value, dict) else None

    @staticmethod
    def _write_private_json(path: Path, value: dict[str, Any]) -> None:
        temp = path.with_suffix(path.suffix + ".tmp")
        with temp.open("w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o600)
        temp.replace(path)

    def _delay_target(self, message_id: str) -> tuple[str | None, int | None, int]:
        plan = self._load_plan()
        delay_ms = plan.get("delay_before_persist_ms") if isinstance(plan, dict) else None
        delay_count = plan.get("delay_before_persist_count", 1) if isinstance(plan, dict) else None
        if (type(delay_ms) is not int or not 1 <= delay_ms <= MAX_DELAY_MS
                or type(delay_count) is not int or not 1 <= delay_count <= MAX_DELAY_COUNT):
            return None, None, 0
        target = self._load_target("delay_before_persist_sha256")
        if target is not None:
            return target, delay_ms, 1
        if not isinstance(plan, dict) or plan.get("delay_before_persist_next") is not True:
            return None, None, 0

        target_path = self.control_dir / "persist-delay-target.json"
        fingerprint = self.fingerprint(message_id)
        with self._lock:
            current = self._read_control_json(target_path)
            if target_path.exists() and current is None:
                return None, None, 0
            targets = self._fingerprints_in(current) if current is not None else []
            if targets is None:
                return None, None, 0
            if fingerprint in targets:
                return fingerprint, delay_ms, delay_count
            if len(targets) >= delay_count:
                return None, None, 0
            targets.append(fingerprint)
            self._write_private_json(target_path, {
                "message_id_sha256": targets[0],
                "message_id_sha256s": targets,
                "target_count": delay_count,
            })
        return fingerprint, delay_ms, delay_count

    def _claim_delay_once(self, fingerprint: str) -> str | None:
        claimed = self.control_dir / "persist-delay.claimed"
        with self._lock:
            current = self._read_control_json(claimed)
            if claimed.exists() and current is None:
                return None
            hashes = self._fingerprints_in(current) if current is not None else []
            if hashes is None or fingerprint in hashes or len(hashes) >= MAX_DELAY_COUNT:
                return None
            hashes.append(fingerprint)
            self._write_private_json(claimed, {
                "message_id_sha256": hashes[0],
                "message_id_sha256s": hashes,
            })
        return fingerprint

    def _record_delay_event(self, name: str, fingerprint: str, delay_ms: int,
                            delay_count: int, *, observed_ms: float | None = None) -> None:
        path = self.control_dir / name
        with self._lock:
            current = self._read_control_json(path) or {}
            hashes = self._fingerprints_in(current) or []
            if fingerprint not in hashes and len(hashes) < MAX_DELAY_COUNT:
                hashes.append(fingerprint)
            now = round(time.time(), 3)
            value: dict[str, Any] = {
                "message_id_sha256": hashes[0] if hashes else fingerprint,
                "message_id_sha256s": hashes,
                "requested_delay_ms": delay_ms,
                "requested_delay_count": delay_count,
            }
            if name == "persist-delay-entered.json":
                value.update({
                    "entered_count": len(hashes),
                    "entered_unix_seconds": current.get("entered_unix_seconds", now),
                    "latest_entered_unix_seconds": now,
                })
            else:
                prior_total = current.get("total_observed_delay_ms", 0.0)
                if (isinstance(prior_total, bool) or not isinstance(prior_total, (int, float))
                        or prior_total < 0):
                    prior_total = 0.0
                prior_max = current.get("observed_delay_ms", 0.0)
                if (isinstance(prior_max, bool) or not isinstance(prior_max, (int, float))
                        or prior_max < 0):
                    prior_max = 0.0
                observed_ms = max(0.0, float(observed_ms or 0.0))
                value.update({
                    "applied_count": len(hashes),
                    "observed_delay_ms": max(float(prior_max), observed_ms),
                    "total_observed_delay_ms": round(float(prior_total) + observed_ms, 3),
                    "applied_unix_seconds": now,
                    "first_applied_unix_seconds": current.get("first_applied_unix_seconds", now),
                })
            self._write_private_json(path, value)

    def delay_before_persist(self, message_id: str) -> None:
        """Inject a bounded one-shot-per-ID delay before persistence in cloud-test only."""
        fingerprint = self.fingerprint(message_id)
        target, delay_ms, delay_count = self._delay_target(message_id)
        if target != fingerprint or delay_ms is None or delay_count <= 0:
            return
        if self._claim_delay_once(fingerprint) is None:
            return
        started = time.monotonic()
        self._record_delay_event("persist-delay-entered.json", fingerprint,
            delay_ms, delay_count)
        time.sleep(delay_ms / 1000)
        observed_ms = round((time.monotonic() - started) * 1000, 3)
        self._record_delay_event("persist-delay-applied.json", fingerprint,
            delay_ms, delay_count, observed_ms=observed_ms)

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
        broker PUBACK without persistence. Delay injection is bounded, and targets each ID once.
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
                try:
                    published = publisher(message_id, batch_id) if publisher is not None else False
                except Exception as exc:
                    self._write_evidence("forged-ack-publish-failed.json", {
                        "message_id_sha256": fingerprint,
                        "failure_reason": "publisher_exception",
                        "publisher_exception_class": type(exc).__name__[:64],
                    })
                    raise RuntimeError("MQTT test forged ACK probe could not be published") from None
                if published is not True:
                    self._write_evidence("forged-ack-publish-failed.json", {
                        "message_id_sha256": fingerprint,
                        "failure_reason": "publisher_returned_false",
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
