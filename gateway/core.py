"""OPC UA polling plus durable SQLite store-and-forward delivery."""
from __future__ import annotations
import json, os, re, sqlite3, sys, time, uuid, threading, statistics, logging, math, hashlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Protocol
import httpx

# Direct script execution sets sys.path[0] to ``gateway/`` rather than the repository root.
# Add the project root before importing package modules so every launcher uses the same path.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from gateway.shutdown_progress import ShutdownProgress


SYNTHETIC_MQTT_STAGE_TRACE_LIMIT = 128
SYNTHETIC_MQTT_STAGE_EVENTS_PER_ID = 32


_AUDIT_CONTEXT_KEYS = frozenset({
    "batch_index", "batch_size", "worker_fingerprint", "lease_active_at_claim",
    "lease_configured_ms", "lease_remaining_ms", "lease_active_at_ack",
    "lease_remaining_at_ack_ms", "request_fingerprint", "request_build_ms",
    "active_live_senders", "active_history_senders", "active_http_requests",
    "active_ordered_ack_waiters", "live_ack_ticket_depth", "ack_ticket_position",
    "live_claim_sequence", "ack_ticket_position_at_response",
    "live_ack_ticket_depth_at_response", "active_ordered_ack_waiters_at_response",
    "pool_active_requests", "pool_queued_requests", "pool_connection_count",
    "pool_max_connections", "pool_wait_observed_queued_span_ms", "pool_wait_upper_bound_ms",
    "pool_wait_observation", "pool_wait_sample_interval_ms", "loop_lag_last_ms",
    "loop_lag_max_ms", "loop_lag_samples", "sqlite_lock_wait_ms",
    "sqlite_transaction_ms", "ordered_ack_wait_ms", "ordered_ack_wait_started_monotonic_ns",
    "claim_transaction_ms", "paho_publish_return_code", "paho_publish_duration_ms",
    "application_ack_validation_ms", "application_ack_condition_notify_ms",
    "application_ack_commit_delay_ms", "sqlite_ack_transaction_ms", "sqlite_lock_wait_ms",
    "application_ack_wait_ms", "retry_attempt_count", "retry_delay_ms", "lease_released",
    "ack_validation_ok", "ack_correlation_ok", "publish_exception_class",
    "enqueue_transaction_ms", "delay_seconds_requested", "delay_start_monotonic_ns",
    "delay_end_monotonic_ns", "api_receive_monotonic_ns", "api_complete_monotonic_ns",
    "api_response_sent_monotonic_ns", "response_status", "lease_state_at_claim",
})


def _synthetic_fingerprint(value: str, *, length: int = 20) -> str:
    """Return a one-way identifier for test-only synthetic IDs; never persist the input."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:length]


def _batch_fingerprint(message_ids: list[str] | tuple[str, ...]) -> str:
    """Fingerprint an ordered synthetic batch without exposing its member IDs."""
    return _synthetic_fingerprint("\0".join(message_ids))


class MqttPublishFailure(RuntimeError):
    """Sanitized publish rejection with the Paho result code, never the broker message."""
    def __init__(self, return_code: int | None, symbol: str | None,
                 source_exception_class: str | None = None, recoverable: bool = True):
        super().__init__("mqtt publish failed")
        self.return_code = return_code
        self.symbol = symbol
        self.source_exception_class = source_exception_class
        self.recoverable = recoverable


def _paho_result_details(return_code: int) -> tuple[str, bool]:
    """Return a symbolic Paho code and whether the result is a transient transport condition."""
    try:
        import paho.mqtt.client as mqtt
        names = {int(getattr(mqtt, name)): name.removeprefix("MQTT_ERR_")
            for name in dir(mqtt) if name.startswith("MQTT_ERR_")}
    except Exception:
        names = {}
    symbol = names.get(int(return_code), "UNKNOWN")
    recoverable = symbol in {"AGAIN", "NO_CONN", "CONN_LOST", "CONN_REFUSED",
        "ERRNO", "QUEUE_SIZE", "KEEPALIVE"}
    return symbol, recoverable


def _mqtt_failure_evidence(exc: BaseException, *, component: str, operation: str,
                           stage: str, primary: bool = True) -> dict[str, Any]:
    import traceback
    frames = traceback.extract_tb(exc.__traceback__) if exc.__traceback__ else []
    frame = frames[-1] if frames else None
    evidence: dict[str, Any] = {"component": component, "operation": operation,
        "stage": stage, "exception_class": type(exc).__name__, "primary": bool(primary),
        "source_function": frame.name if frame else None,
        "source_line": int(frame.lineno) if frame else None}
    if isinstance(exc, MqttPublishFailure):
        evidence.update(paho_return_code=exc.return_code,
            paho_return_symbol=exc.symbol,
            source_exception_class=exc.source_exception_class,
            recoverable=exc.recoverable)
    if isinstance(exc, MqttRecoveryFailure):
        evidence.update(primary_exception_class=exc.primary_exception_class,
            recovery_exception_class=exc.recovery_exception_class, recoverable=False)
    if isinstance(exc, sqlite3.Error):
        evidence.update(sqlite_error_code=getattr(exc, "sqlite_errorcode", None),
            sqlite_error_name=getattr(exc, "sqlite_errorname", None))
    return evidence


def _is_recoverable_mqtt_error(exc: BaseException) -> bool:
    if isinstance(exc, MqttPublishFailure):
        return bool(exc.recoverable)
    if isinstance(exc, (OSError, TimeoutError, ConnectionError, sqlite3.OperationalError)):
        return True
    try:
        import paho.mqtt.client as mqtt
        if isinstance(exc, mqtt.MQTTException):
            return True
    except (ImportError, AttributeError):
        pass
    return False


class MqttRecoveryFailure(RuntimeError):
    """A primary send error could not be safely released from its SQLite lease."""
    def __init__(self, primary_exception_class: str, recovery_exception_class: str):
        super().__init__("mqtt failure recovery could not release the claimed batch")
        self.primary_exception_class = primary_exception_class
        self.recovery_exception_class = recovery_exception_class


class StoreAndForward:
    """Durable SQLite queue with additive migration, latest-per-machine live lane and leases."""
    def __init__(self, path: str = "gateway.sqlite3", audit_enabled: bool = False, *,
                 synthetic_stage_diagnostics: bool = False):
        if synthetic_stage_diagnostics and not audit_enabled:
            raise ValueError("synthetic MQTT stage diagnostics require explicit E2E auditing")
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self.audit_enabled = audit_enabled
        self.synthetic_stage_diagnostics = synthetic_stage_diagnostics
        self._synthetic_stage_trace_ids: set[str] = set()
        self._synthetic_stage_trace_event_count: dict[str, int] = {}
        self.lock = threading.RLock()
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.execute("""CREATE TABLE IF NOT EXISTS outbound (
            message_id TEXT PRIMARY KEY, payload TEXT NOT NULL, created_at TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT)""")
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(outbound)")}
        additions = (("retry_after", "REAL NOT NULL DEFAULT 0"), ("lane", "TEXT NOT NULL DEFAULT 'history'"),
                     ("last_attempt_at", "REAL"), ("lease_owner", "TEXT"), ("lease_until", "REAL"),
                     ("error_blocked", "INTEGER NOT NULL DEFAULT 0"))
        for name, ddl in additions:
            if name not in columns: self.db.execute(f"ALTER TABLE outbound ADD COLUMN {name} {ddl}")
        self.db.execute("""CREATE TABLE IF NOT EXISTS error_queue (
            message_id TEXT PRIMARY KEY, payload TEXT NOT NULL, created_at TEXT NOT NULL,
            moved_at TEXT NOT NULL, attempts INTEGER NOT NULL, last_error TEXT NOT NULL)""")
        self.db.execute("CREATE INDEX IF NOT EXISTS ix_outbound_lane_ready ON outbound(lane,error_blocked,retry_after,lease_until,created_at)")
        # MQTT admission counts durable unexpired leases, including orphaned leases.
        self.db.execute("CREATE INDEX IF NOT EXISTS ix_outbound_active_lease ON outbound(lease_until) WHERE lease_until IS NOT NULL")
        if self.audit_enabled:
            self.db.execute("""CREATE TABLE IF NOT EXISTS gateway_audit (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event TEXT NOT NULL,
                message_id TEXT NOT NULL,
                recorded_at REAL NOT NULL,
                monotonic_ns INTEGER,
                duration_ms REAL,
                remote_utc TEXT,
                batch_fingerprint TEXT,
                lane TEXT,
                context_json TEXT
            )""")
            audit_columns = {row[1] for row in self.db.execute("PRAGMA table_info(gateway_audit)")}
            for name, ddl in (("monotonic_ns", "INTEGER"), ("duration_ms", "REAL"),
                              ("remote_utc", "TEXT"), ("batch_fingerprint", "TEXT"),
                              ("lane", "TEXT"), ("context_json", "TEXT")):
                if name not in audit_columns:
                    self.db.execute(f"ALTER TABLE gateway_audit ADD COLUMN {name} {ddl}")
        self.db.commit()

    def _audit_locked(self, event: str, message_id: str, monotonic_ns: int | None = None,
                      duration_ms: float | None = None, remote_utc: str | None = None, *,
                      recorded_at: float | None = None, batch_fingerprint: str | None = None,
                      lane: str | None = None, context: dict[str, Any] | None = None) -> None:
        if not self.audit_enabled:
            return
        if batch_fingerprint is not None and not re.fullmatch(r"[0-9a-f]{20}", batch_fingerprint):
            raise ValueError("audit batch fingerprint must be a fixed synthetic digest")
        if lane not in {None, "live", "history"}:
            raise ValueError("audit lane is outside the diagnostic allowlist")
        safe_context = {}
        for key, value in (context or {}).items():
            if key not in _AUDIT_CONTEXT_KEYS or not isinstance(key, str):
                continue
            if value is None or isinstance(value, (str, bool, int)):
                safe_context[key] = value
            elif isinstance(value, float) and math.isfinite(value):
                safe_context[key] = value
        context_json = (json.dumps(safe_context, sort_keys=True, separators=(",", ":"), allow_nan=False)
                        if safe_context else None)
        self.db.execute("""INSERT INTO gateway_audit
            (event,message_id,recorded_at,monotonic_ns,duration_ms,remote_utc,batch_fingerprint,lane,context_json)
            VALUES(?,?,?,?,?,?,?,?,?)""",
            (event, message_id, time.time() if recorded_at is None else recorded_at,
             monotonic_ns if monotonic_ns is not None else time.monotonic_ns(), duration_ms,
             remote_utc, batch_fingerprint, lane, context_json))

    def track_synthetic_stage_id(self, message_id: str, payload: Any) -> bool:
        """Bound per-message trace membership to explicit E2E simulation UUIDs only."""
        if (not self.synthetic_stage_diagnostics or not self.audit_enabled
                or not isinstance(message_id, str) or not isinstance(payload, dict)
                or payload.get("message_id") != message_id or payload.get("source") != "simulation"):
            return False
        try:
            if str(uuid.UUID(message_id)) != message_id:
                return False
        except (ValueError, TypeError, AttributeError):
            return False
        with self.lock:
            if message_id in self._synthetic_stage_trace_ids:
                return True
            if len(self._synthetic_stage_trace_ids) >= SYNTHETIC_MQTT_STAGE_TRACE_LIMIT:
                return False
            self._synthetic_stage_trace_ids.add(message_id)
            return True

    def _audit_synthetic_stage_locked(self, event: str, message_id: str, *args, **kwargs) -> bool:
        """Write at most 32 additional trace events per explicitly selected synthetic ID."""
        if (not self.audit_enabled or message_id not in self._synthetic_stage_trace_ids
                or self._synthetic_stage_trace_event_count.get(message_id, 0)
                    >= SYNTHETIC_MQTT_STAGE_EVENTS_PER_ID):
            return False
        self._audit_locked(event, message_id, *args, **kwargs)
        self._synthetic_stage_trace_event_count[message_id] = (
            self._synthetic_stage_trace_event_count.get(message_id, 0) + 1)
        return True

    def source_read(self, payload: dict[str, Any], manifest_path: str | None = None, *,
                    observation_monotonic_ns: int | None = None,
                    observation_epoch_seconds: float | None = None) -> None:
        """Record test-only evidence of a successful source read before its durable queue insert."""
        if not self.audit_enabled:
            return
        message_id = str(payload.get("message_id") or "")
        if not message_id:
            raise ValueError("source-read witness requires a message ID")
        with self.lock:
            if manifest_path:
                manifest = Path(manifest_path)
                manifest.parent.mkdir(parents=True, exist_ok=True)
                values = payload.get("values")
                manifest_record = {"message_id": message_id,
                    "machine_id": str(payload.get("machine_id") or ""),
                    "source_timestamp": str(payload.get("timestamp") or ""),
                    "source_read_at": datetime.now(timezone.utc).isoformat()}
                if isinstance(values, dict):
                    canonical_values = json.dumps(values, sort_keys=True, separators=(",", ":"), allow_nan=False)
                    manifest_record["values_sha256"] = hashlib.sha256(canonical_values.encode("utf-8")).hexdigest()
                encoded = json.dumps(manifest_record, sort_keys=True,
                    separators=(",", ":"), allow_nan=False).encode() + b"\n"
                descriptor = os.open(manifest, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                try:
                    os.write(descriptor, encoded)
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
                manifest.chmod(0o600)
            source_stamp = self._parse_stamp(payload)
            observed_ns = observation_monotonic_ns if observation_monotonic_ns is not None else time.monotonic_ns()
            observed_epoch = observation_epoch_seconds if observation_epoch_seconds is not None else time.time()
            self._audit_locked("source_sample_utc", message_id,
                               remote_utc=source_stamp.isoformat() if source_stamp else None)
            self._audit_locked("source_observed", message_id, monotonic_ns=observed_ns,
                               recorded_at=observed_epoch)
            self._audit_locked("source_read", message_id, monotonic_ns=observed_ns,
                               recorded_at=observed_epoch)
            self._audit_locked("gateway_received", message_id, monotonic_ns=observed_ns,
                               recorded_at=observed_epoch)
            self.db.commit()

    def audit_measurement(self, event: str, message_id: str, duration_ms: float) -> None:
        """Record allowlisted polling diagnostics only when explicit E2E audit is enabled."""
        if not self.audit_enabled or event not in {
                "opcua_machine_read_ms", "poll_start_drift_ms", "poll_elapsed_to_sample_ms"}:
            return
        if not isinstance(duration_ms, (int, float)) or not math.isfinite(float(duration_ms)) or duration_ms < 0:
            raise ValueError("audit timing measurement must be finite and nonnegative")
        with self.lock:
            self._audit_locked(event, message_id, duration_ms=float(duration_ms))

    def audit_summary(self) -> dict[str, Any]:
        if not self.audit_enabled:
            return {"generated_ids": set(), "acknowledged_ids": set(), "retry_count": 0,
                    "duplicate_count": 0, "duplicate_enqueue_count": 0}
        with self.lock:
            generated = {row[0] for row in self.db.execute(
                "SELECT DISTINCT message_id FROM gateway_audit WHERE event='generated'")}
            acknowledged = {row[0] for row in self.db.execute(
                "SELECT DISTINCT message_id FROM gateway_audit WHERE event IN ('acknowledged','duplicate_ack')")}
            retry_count = self.db.execute(
                "SELECT count(*) FROM gateway_audit WHERE event='retry'").fetchone()[0]
            duplicate_count = self.db.execute(
                "SELECT count(*) FROM gateway_audit WHERE event='duplicate_ack'").fetchone()[0]
            duplicate_enqueue_count = self.db.execute(
                "SELECT count(*) FROM gateway_audit WHERE event='duplicate_enqueue'").fetchone()[0]
        return {"generated_ids": generated, "acknowledged_ids": acknowledged,
                "retry_count": int(retry_count), "duplicate_count": int(duplicate_count),
                "duplicate_enqueue_count": int(duplicate_enqueue_count)}

    def queue_ids(self) -> set[str]:
        with self.lock:
            return {row[0] for row in self.db.execute("SELECT message_id FROM outbound")}

    def recover_exclusive_runtime(self) -> int:
        """Recover abandoned leases after the caller acquires the exclusive process lock.

        Only the packaged production runtime may opt in. Do not use with a shared
        queue or a live sender: a committed but unacknowledged message is replayed
        with its original ID, and backend receipt idempotency handles duplicates.
        """
        with self.lock:
            cursor = self.db.execute(
                "UPDATE outbound SET lease_owner=NULL,lease_until=NULL,retry_after=0 "
                "WHERE error_blocked=0 AND (lease_owner IS NOT NULL OR retry_after>0)")
            self.db.commit()
            return cursor.rowcount

    def expedite_recovered_http(self, limit: int) -> int:
        """Release one bounded FIFO slice after a real, complete HTTPS ACK."""
        now = time.time()
        with self.lock, self.db:
            # Never steal a lease, reset attempt counters or bypass a permanent
            # rejection, rate limit, or a credential error.
            cursor = self.db.execute("""
                UPDATE outbound SET retry_after = 0 WHERE message_id IN (
                    SELECT message_id FROM outbound
                    WHERE error_blocked = 0 AND lease_owner IS NULL
                      AND retry_after > ? AND last_attempt_at <= ?
                      AND last_error IN ('timeout','ConnectError','ReadError','WriteError',
                        'RemoteProtocolError','http_500','http_502','http_503','http_504')
                    ORDER BY created_at, message_id LIMIT ?
                )""", (now, now - 2, max(1, min(limit, 250))))
            return cursor.rowcount

    def prepare_shutdown_drain(self) -> None:
        """Make retryable, unleased records eligible for the bounded final delivery window."""
        with self.lock:
            self.db.execute("UPDATE outbound SET retry_after=0 WHERE error_blocked=0 AND lease_owner IS NULL")
            self.db.commit()

    @staticmethod
    def _parse_stamp(payload: dict[str, Any]) -> datetime | None:
        try:
            stamp = datetime.fromisoformat(str(payload.get("timestamp", "")).replace("Z", "+00:00"))
            return stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)
        except (TypeError, ValueError): return None

    def enqueue(self, payload: dict[str, Any], live_window_seconds: float = 30) -> str:
        enqueue_started_ns = time.monotonic_ns() if self.audit_enabled else None
        lock_wait_started_ns = enqueue_started_ns
        message_id = str(payload.get("message_id") or uuid.uuid4())
        payload["message_id"] = message_id
        now = datetime.now(timezone.utc); stamp = self._parse_stamp(payload)
        lane = "live" if stamp and (now - stamp).total_seconds() <= live_window_seconds else "history"
        with self.lock:
            lock_acquired_ns = time.monotonic_ns() if self.audit_enabled else None
            if self.db.execute("SELECT 1 FROM outbound WHERE message_id=?",(message_id,)).fetchone():
                self._audit_locked("duplicate_enqueue", message_id, lane=lane)
                self.db.commit()
                return message_id
            # Recent samples remain live until acknowledged. A newer sample must never demote
            # an older unacknowledged event: live delivery is FIFO and history has its own worker.
            self.db.execute("INSERT OR IGNORE INTO outbound(message_id,payload,created_at,lane) VALUES(?,?,?,?)",
                (message_id,json.dumps(payload,allow_nan=False),now.isoformat(),lane))
            inserted = self.db.execute("SELECT changes()").fetchone()[0] == 1
            if inserted:
                self._audit_locked("generated", message_id, lane=lane)
                self._audit_locked("lane_assigned_live" if lane == "live" else "lane_assigned_history",
                                   message_id, lane=lane)
            self.db.commit()
            if inserted and self.audit_enabled:
                durable_commit_ns = time.monotonic_ns()
                durable_commit_epoch = time.time()
                self._audit_locked("durable_enqueue_commit", message_id, monotonic_ns=durable_commit_ns,
                    recorded_at=durable_commit_epoch, lane=lane,
                    context={"sqlite_lock_wait_ms": (lock_acquired_ns-lock_wait_started_ns)/1_000_000,
                             "enqueue_transaction_ms": (durable_commit_ns-enqueue_started_ns)/1_000_000})
                self.db.commit()
        return message_id

    def refresh_lanes(self, live_window_seconds: float = 30) -> None:
        """Keep persisted lane ownership stable; age never demotes an unacknowledged event."""
        return

    def pending(self, limit: int = 100) -> list[tuple[str, dict[str, Any]]]:
        self.refresh_lanes()
        with self.lock:
            rows=self.db.execute("SELECT message_id,payload FROM outbound WHERE error_blocked=0 AND retry_after<=? AND (lease_owner IS NULL OR lease_until<=?) ORDER BY CASE lane WHEN 'live' THEN 0 ELSE 1 END, created_at LIMIT ?",(time.time(),time.time(),limit)).fetchall()
        return [(r[0],json.loads(r[1])) for r in rows]

    def pending_lanes(self, limit: int = 100) -> list[list[tuple[str, dict[str, Any]]]]:
        self.refresh_lanes()
        with self.lock:
            live=self.db.execute("SELECT message_id,payload FROM outbound WHERE lane='live' AND error_blocked=0 AND retry_after<=? AND (lease_owner IS NULL OR lease_until<=?) ORDER BY created_at LIMIT ?",(time.time(),time.time(),max(1,limit//2))).fetchall()
            history=self.db.execute("SELECT message_id,payload FROM outbound WHERE lane='history' AND error_blocked=0 AND retry_after<=? AND (lease_owner IS NULL OR lease_until<=?) ORDER BY created_at LIMIT ?",(time.time(),time.time(),max(1,limit//2))).fetchall()
        convert=lambda rows:[(r[0],json.loads(r[1])) for r in rows]
        return [convert(live),convert(history)]

    def pending_fair(self, limit: int = 100) -> list[tuple[str, dict[str, Any]]]:
        live,history=self.pending_lanes(limit*2); out=[]
        for i in range(max(len(live),len(history))):
            if i<len(live): out.append(live[i])
            if i<len(history): out.append(history[i])
        return out[:limit]

    def claim(self, lane: str, limit: int, worker_id: str, lease_seconds: float = 45, *,
              active_lease_cap: int | None = None) -> list[tuple[str, dict[str, Any]]]:
        if lane not in {"live","history"}: raise ValueError("Unknown outbound lane")
        self.refresh_lanes()
        now=time.time()
        claim_started_ns=time.monotonic_ns() if self.audit_enabled else None
        lock_wait_started_ns=claim_started_ns
        with self.lock:
            lock_acquired_ns=time.monotonic_ns() if self.audit_enabled else None
            self.db.execute("BEGIN IMMEDIATE")
            try:
                if active_lease_cap is not None:
                    if type(active_lease_cap) is not int or active_lease_cap < 1:
                        raise ValueError("active_lease_cap must be a positive integer")
                    # Clamp inside the same SQLite write transaction as claiming.
                    # A previous interrupted or partially claimed batch may still
                    # own an unexpired lease even after the in-memory lock is free.
                    active = self.db.execute("SELECT count(*) FROM outbound WHERE lease_until>?", (now,)).fetchone()[0]
                    limit = max(0, min(limit, active_lease_cap - active))
                    if not limit:
                        self.db.commit()
                        return []
                rows=self.db.execute("SELECT message_id,payload FROM outbound WHERE lane=? AND error_blocked=0 AND retry_after<=? AND (lease_owner IS NULL OR lease_until<=?) ORDER BY created_at,message_id LIMIT ?",(lane,now,now,limit)).fetchall()
                claimed=[]
                lease_until_by_id={} if self.audit_enabled else None
                for mid,raw in rows:
                    lease_until=now+lease_seconds
                    cur=self.db.execute("UPDATE outbound SET lease_owner=?,lease_until=? WHERE message_id=? AND (lease_owner IS NULL OR lease_until<=?)",(worker_id,lease_until,mid,now))
                    if cur.rowcount==1:
                        claimed.append((mid,json.loads(raw)))
                        if self.audit_enabled:
                            lease_until_by_id[mid]=lease_until
                batch_fingerprint=(_batch_fingerprint([mid for mid,_payload in claimed])
                                   if self.audit_enabled and claimed else None)
                if self.audit_enabled:
                    for index,(mid,_payload) in enumerate(claimed):
                        shared={"batch_index":index,"batch_size":len(claimed),"worker_fingerprint":_synthetic_fingerprint(worker_id),
                                "lease_active_at_claim":True,"lease_configured_ms":round(lease_seconds*1000,3)}
                        self._audit_locked("eligible", mid, batch_fingerprint=batch_fingerprint, lane=lane, context=shared)
                        self._audit_locked("claimed", mid, batch_fingerprint=batch_fingerprint, lane=lane, context=shared)
                        self._audit_locked(f"lane_claimed_{lane}", mid, batch_fingerprint=batch_fingerprint, lane=lane, context=shared)
                self.db.commit()
                if claimed and self.audit_enabled:
                    claim_committed_ns=time.monotonic_ns()
                    claim_committed_epoch=time.time()
                    try:
                        for index,(mid,_payload) in enumerate(claimed):
                            context={"batch_index":index,"batch_size":len(claimed),
                                "worker_fingerprint":_synthetic_fingerprint(worker_id),
                                "lease_active_at_claim":lease_until_by_id[mid]>claim_committed_epoch,
                                "lease_configured_ms":round(lease_seconds*1000,3),
                                "lease_remaining_ms":round(max(0.0,lease_until_by_id[mid]-claim_committed_epoch)*1000,3),
                                "sqlite_lock_wait_ms":(lock_acquired_ns-lock_wait_started_ns)/1_000_000,
                                "claim_transaction_ms":(claim_committed_ns-claim_started_ns)/1_000_000}
                            self._audit_locked("claim_commit_complete", mid, monotonic_ns=claim_committed_ns,
                                recorded_at=claim_committed_epoch,
                                duration_ms=(claim_committed_ns-claim_started_ns)/1_000_000,
                                batch_fingerprint=batch_fingerprint,lane=lane,context=context)
                        self.db.commit()
                    except sqlite3.Error:
                        self.db.rollback()
                        logging.warning("gateway_audit_write_failed event=claim_commit_complete")
                return claimed
            except Exception:
                self.db.rollback(); raise

    def acknowledged_batch(self, acknowledgements: list[tuple[str, dict[str, Any]]],
                           worker_id: str) -> set[str]:
        """Durably delete the signed ACKs currently ready, without waiting for batch peers."""
        deleted: set[str] = set()
        lock_wait_started_ns = time.monotonic_ns()
        with self.lock:
            transaction_started_ns = time.monotonic_ns()
            transaction_started_epoch = time.time()
            for message_id, evidence in acknowledgements:
                cursor = self.db.execute(
                    "DELETE FROM outbound WHERE message_id=? AND lease_owner=?",
                    (message_id, worker_id))
                if cursor.rowcount != 1:
                    continue
                if self.audit_enabled:
                    traced = message_id in self._synthetic_stage_trace_ids
                    batch_fingerprint = evidence.get("batch_fingerprint")
                    if not isinstance(batch_fingerprint, str):
                        batch_fingerprint = None
                    if traced:
                        self._audit_synthetic_stage_locked("sqlite_ack_commit_started", message_id,
                            monotonic_ns=transaction_started_ns, recorded_at=transaction_started_epoch,
                            batch_fingerprint=batch_fingerprint,
                            context={"sqlite_lock_wait_ms":
                                (transaction_started_ns - lock_wait_started_ns) / 1_000_000})
                    callback_ns = evidence.get("application_ack_callback_started_monotonic_ns")
                    if type(callback_ns) is not int:
                        callback_ns = evidence.get("application_ack_received_monotonic_ns")
                    callback_epoch = evidence.get("application_ack_callback_started_unix_seconds")
                    if not isinstance(callback_epoch, (int, float)):
                        callback_epoch = evidence.get("application_ack_received_unix_seconds")
                    ack_context = ({
                        "application_ack_validation_ms": evidence.get("application_ack_validation_ms"),
                        "application_ack_condition_notify_ms": evidence.get("application_ack_condition_notify_ms"),
                        "application_ack_wait_ms": evidence.get("application_ack_wait_ms"),
                        "ack_validation_ok": True, "ack_correlation_ok": True,
                    } if traced else None)
                    self._audit_locked("mqtt_database_commit_confirmed", message_id,
                        remote_utc=evidence.get("committed_at"), batch_fingerprint=batch_fingerprint)
                    self._audit_locked("mqtt_application_ack_received", message_id,
                        monotonic_ns=callback_ns,
                        recorded_at=(callback_epoch if traced else None),
                        duration_ms=evidence.get("application_ack_latency_ms"),
                        remote_utc=evidence.get("committed_at"),
                        batch_fingerprint=batch_fingerprint, context=ack_context)
                    self._audit_locked("valid_ack_received", message_id,
                        batch_fingerprint=batch_fingerprint)
                    self._audit_locked("duplicate_ack" if evidence.get("duplicate") else "acknowledged",
                        message_id, batch_fingerprint=batch_fingerprint)
                deleted.add(message_id)
            # This commit is the durable application-ACK decision and queue deletion.
            self.db.commit()
            if deleted and self.audit_enabled:
                commit_complete_ns = time.monotonic_ns()
                commit_complete_epoch = time.time()
                transaction_ms = (commit_complete_ns - transaction_started_ns) / 1_000_000
                try:
                    for message_id, evidence in acknowledgements:
                        if message_id not in deleted:
                            continue
                        if message_id not in self._synthetic_stage_trace_ids:
                            self._audit_locked("sqlite_ack_commit_complete", message_id,
                                batch_fingerprint=evidence.get("batch_fingerprint"))
                            continue
                        callback_ns = evidence.get("application_ack_callback_started_monotonic_ns")
                        if type(callback_ns) is not int:
                            callback_ns = evidence.get("application_ack_received_monotonic_ns")
                        commit_delay_ms = ((commit_complete_ns - callback_ns) / 1_000_000
                            if type(callback_ns) is int and commit_complete_ns >= callback_ns else None)
                        self._audit_locked("sqlite_ack_commit_complete", message_id,
                            monotonic_ns=commit_complete_ns, recorded_at=commit_complete_epoch,
                            duration_ms=transaction_ms,
                            batch_fingerprint=evidence.get("batch_fingerprint"),
                            context={"sqlite_ack_transaction_ms": transaction_ms,
                                "application_ack_commit_delay_ms": commit_delay_ms})
                    self.db.commit()
                except sqlite3.Error as audit_exc:
                    # The ACK/deletion transaction above is already durable. A secondary
                    # diagnostic-audit failure must not turn it into a retry or lose its count.
                    self.db.rollback()
                    failure = _mqtt_failure_evidence(audit_exc, component="gateway",
                        operation="ack_completion_audit", stage="sqlite_ack_completion_audit",
                        primary=False)
                    logging.error("gateway_mqtt_failure %s", json.dumps(failure,
                        sort_keys=True, separators=(",", ":")))
        return deleted

    def acknowledged(self, message_id: str, worker_id: str | None = None, duplicate: bool = False, *,
                     batch_fingerprint: str | None = None, lane: str | None = None,
                     context: dict[str, Any] | None = None) -> bool:
        if not self.audit_enabled:
            with self.lock:
                if worker_id:
                    cursor=self.db.execute("DELETE FROM outbound WHERE message_id=? AND lease_owner=?",(message_id,worker_id))
                else:
                    cursor=self.db.execute("DELETE FROM outbound WHERE message_id=?",(message_id,))
                self.db.commit()
                return cursor.rowcount==1
        lock_wait_started_ns=time.monotonic_ns()
        with self.lock:
            lock_acquired_ns=time.monotonic_ns()
            ack_started_ns=lock_acquired_ns
            row=self.db.execute("SELECT lane,lease_owner,lease_until FROM outbound WHERE message_id=?",
                                (message_id,)).fetchone()
            ack_context=dict(context or {})
            if row is not None:
                actual_lane=str(row[0]) if row[0] in {"live","history"} else lane
                ack_context.update({"lease_active_at_ack": bool(row[1] and row[1]==worker_id
                    and row[2] is not None and float(row[2])>time.time()),
                    "lease_remaining_at_ack_ms": round(max(0.0,(float(row[2] or 0)-time.time())*1000),3)})
                lane=actual_lane
            if worker_id:
                cursor=self.db.execute("DELETE FROM outbound WHERE message_id=? AND lease_owner=?",(message_id,worker_id))
            else:
                cursor=self.db.execute("DELETE FROM outbound WHERE message_id=?",(message_id,))
            if cursor.rowcount == 1:
                ack_context["sqlite_lock_wait_ms"]=(lock_acquired_ns-lock_wait_started_ns)/1_000_000
                self._audit_locked("sqlite_ack_commit_started", message_id, batch_fingerprint=batch_fingerprint,
                                   lane=lane, context=ack_context)
                self._audit_locked("valid_ack_received", message_id, batch_fingerprint=batch_fingerprint,
                                   lane=lane, context=ack_context)
                self._audit_locked("duplicate_ack" if duplicate else "acknowledged", message_id,
                                   batch_fingerprint=batch_fingerprint,lane=lane,context=ack_context)
            self.db.commit()
            ack_committed_ns=time.monotonic_ns()
            ack_committed_epoch=time.time()
            if cursor.rowcount == 1 and self.audit_enabled:
                ack_context["sqlite_transaction_ms"]=(ack_committed_ns-ack_started_ns)/1_000_000
                try:
                    self._audit_locked("sqlite_ack_commit_complete", message_id,
                        monotonic_ns=ack_committed_ns,recorded_at=ack_committed_epoch,
                        duration_ms=(ack_committed_ns-ack_started_ns)/1_000_000,
                        batch_fingerprint=batch_fingerprint,lane=lane,context=ack_context)
                    self.db.commit()
                except sqlite3.Error:
                    self.db.rollback()
                    logging.warning("gateway_audit_write_failed event=sqlite_ack_commit_complete")
            return cursor.rowcount==1

    def failed(self, message_id: str, error: str, permanent: bool = False, worker_id: str | None = None, *, live_transport: bool = False, **_legacy) -> None:
        """Retry transient failures forever with capped backoff; permanent rejects remain in SQLite and are manually reprocessable."""
        with self.lock:
            row=self.db.execute("SELECT payload,created_at,attempts,lease_owner FROM outbound WHERE message_id=?",(message_id,)).fetchone()
            if not row or (worker_id is not None and row[3] != worker_id): return
            attempts=row[2]+1
            if permanent:
                self.db.execute("INSERT OR REPLACE INTO error_queue(message_id,payload,created_at,moved_at,attempts,last_error) VALUES(?,?,?,?,?,?)",
                    (message_id,row[0],row[1],datetime.now(timezone.utc).isoformat(),attempts,error[:500]))
                self.db.execute("UPDATE outbound SET attempts=?,last_error=?,error_blocked=1,lease_owner=NULL,lease_until=NULL,retry_after=0 WHERE message_id=?",
                    (attempts,error[:500],message_id))
                self._audit_locked("rejected", message_id)
            else:
                jittered=.5*(2**min(attempts,9))*(.8+(uuid.uuid4().int%4000)/10000)
                delay=min(300.0,jittered)
                if live_transport and attempts == 1 and error in {
                        "ConnectError", "ReadError", "WriteError", "RemoteProtocolError", "timeout"}:
                    # One short retry for a broken live TLS stream. HTTP status
                    # errors, history and persistent failures retain backoff.
                    delay = .15 * jittered
                retry_started_ns=time.monotonic_ns()
                retry_started_epoch=time.time()
                self.db.execute("UPDATE outbound SET attempts=?,last_error=?,retry_after=?,last_attempt_at=?,lease_owner=NULL,lease_until=NULL WHERE message_id=?",
                    (attempts,error[:500],retry_started_epoch+delay,retry_started_epoch,message_id))
                if message_id in self._synthetic_stage_trace_ids:
                    self._audit_locked("retry", message_id, monotonic_ns=retry_started_ns,
                        recorded_at=retry_started_epoch, duration_ms=delay*1000,
                        context={"retry_attempt_count":attempts,"retry_delay_ms":delay*1000,
                                 "lease_released":True})
                else:
                    self._audit_locked("retry", message_id)
            self.db.commit()

    def requeue_errors(self, limit: int = 100) -> int:
        with self.lock:
            rows=self.db.execute("SELECT message_id,payload,created_at FROM error_queue ORDER BY moved_at LIMIT ?",(limit,)).fetchall()
            for mid,payload,created in rows:
                self.db.execute("INSERT OR IGNORE INTO outbound(message_id,payload,created_at,lane) VALUES(?,?,?,'history')",(mid,payload,created))
                self.db.execute("UPDATE outbound SET error_blocked=0,retry_after=0,attempts=0,last_error=NULL,lease_owner=NULL,lease_until=NULL WHERE message_id=?",(mid,))
                self.db.execute("DELETE FROM error_queue WHERE message_id=?",(mid,))
            self.db.commit(); return len(rows)

    def metrics(self) -> dict[str, Any]:
        now=datetime.now(timezone.utc)
        with self.lock:
            rows=self.db.execute("SELECT created_at FROM outbound").fetchall()
            counts={"pending":len(rows),"live_pending":int(self.db.execute("SELECT count(*) FROM outbound WHERE lane='live' AND error_blocked=0").fetchone()[0]),
                "history_pending":int(self.db.execute("SELECT count(*) FROM outbound WHERE lane='history' AND error_blocked=0").fetchone()[0]),
                "error_queue":int(self.db.execute("SELECT count(*) FROM error_queue").fetchone()[0]),
                "blocked_pending":int(self.db.execute("SELECT count(*) FROM outbound WHERE error_blocked=1").fetchone()[0]),
                "in_flight":int(self.db.execute("SELECT count(*) FROM outbound WHERE lease_until>?",(time.time(),)).fetchone()[0])}
            ages=[]
            for (created,) in rows:
                try:
                    stamp=datetime.fromisoformat(created); stamp=stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)
                    ages.append(max(0,(now-stamp).total_seconds()))
                except ValueError: continue
            counts["oldest_pending_age_seconds"]=round(max(ages),2) if ages else 0.0
            counts["newest_pending_age_seconds"]=round(min(ages),2) if ages else 0.0
            return counts

    def diagnostic_snapshot(self) -> dict[str, Any]:
        """Return bounded count/age evidence without loading payloads or enumerating message IDs."""
        now = time.time()
        with self.lock:
            row = self.db.execute("""
                SELECT count(*),
                    coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN error_blocked=1 THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN lease_until>? THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN retry_after>? AND error_blocked=0 THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN error_blocked=0 AND retry_after<=? AND
                        (lease_owner IS NULL OR lease_until<=?) THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN lease_owner IS NOT NULL THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN lease_owner IS NOT NULL AND lease_until>? THEN 1 ELSE 0 END),0),
                    coalesce(sum(CASE WHEN lease_owner IS NOT NULL AND
                        (lease_until IS NULL OR lease_until<=?) THEN 1 ELSE 0 END),0),
                    min(created_at)
                FROM outbound
            """, (now, now, now, now, now, now)).fetchone()
            failed = int(self.db.execute("SELECT count(*) FROM error_queue").fetchone()[0])
        oldest_age = None
        if row[10] is not None:
            try:
                created = datetime.fromisoformat(str(row[10]))
                created = created.replace(tzinfo=timezone.utc) if created.tzinfo is None else created.astimezone(timezone.utc)
                oldest_age = round(max(0.0, datetime.now(timezone.utc).timestamp() - created.timestamp()), 3)
            except (TypeError, ValueError, OverflowError):
                pass
        return {"pending": int(row[0]), "live_pending": int(row[1]),
            "history_pending": int(row[2]), "blocked_pending": int(row[3]),
            "in_flight": int(row[4]), "retry_deferred": int(row[5]),
            "eligible_pending": int(row[6]), "lease_owned": int(row[7]),
            "active_leases": int(row[8]), "expired_leases": int(row[9]),
            "failed": failed, "error_queue": failed,
            "oldest_pending_age_seconds": oldest_age}

    def count(self) -> int:
        with self.lock: return int(self.db.execute("SELECT count(*) FROM outbound").fetchone()[0])
    def contains(self,message_id:str)->bool:
        with self.lock: return self.db.execute("SELECT 1 FROM outbound WHERE message_id=?",(message_id,)).fetchone() is not None
    def close(self):
        with self.lock:
            self.db.execute("UPDATE outbound SET lease_owner=NULL,lease_until=NULL WHERE lease_until<=?",(time.time(),))
            self.db.close()

class DeliveryTransport(Protocol):
    """Common outbound transport contract. Both implementations retain SQLite ACK ownership."""
    def send_lane_once(self, lane: str, worker_id: str | None = None) -> int: ...
    def heartbeat(self, metrics: dict[str, Any]) -> bool: ...
    def close(self) -> None: ...


class MqttDelivery:
    """Bounded QoS-1 publisher that deletes outbox rows only after signed DB-commit ACKs."""
    def __init__(self, store: StoreAndForward, config: dict[str, Any]):
        import paho.mqtt.client as mqtt
        from mqtt_protocol import topic_for, validate_identity
        from mqtt_runtime import ReconnectingMqttLoop, configure_client

        self.store, self.config = store, config
        self.identity = validate_identity(config.get("tenant_id"), config.get("factory_id"), config.get("gateway_id"))
        self.telemetry_topic = topic_for(*self.identity, "telemetry")
        self.ack_topic = topic_for(*self.identity, "ingestion-ack")
        self.health_topic = topic_for(*self.identity, "health")
        self.ack_secret = config.get("ack_secret") or os.getenv("MQTT_ACK_SECRET")
        if not isinstance(self.ack_secret, str) or len(self.ack_secret) < 32:
            if os.getenv("APP_ENV", "local").lower() not in {"local", "demo", "test"}:
                raise RuntimeError("A per-Gateway MQTT application ACK secret is required")
            raise ValueError("MQTT application ACK secret must be at least 32 characters")
        self.max_inflight = int(config.get("mqtt_max_inflight", 16))
        self.max_queued = int(config.get("mqtt_max_queued", max(32, self.max_inflight)))
        self.puback_timeout = float(config.get("mqtt_puback_timeout_seconds", 3.0))
        self.app_ack_timeout = float(config.get("mqtt_application_ack_timeout_seconds", 8.0))
        self.lease_seconds = float(config.get("mqtt_lease_seconds", max(20.0, self.puback_timeout + self.app_ack_timeout + 5)))
        if not 1 <= self.max_inflight <= 32 or not self.max_inflight <= self.max_queued <= 128:
            raise ValueError("MQTT in-flight and queued message limits are outside bounded ranges")
        if not 0.1 <= self.puback_timeout <= 30 or not 0.1 <= self.app_ack_timeout <= 60:
            raise ValueError("MQTT acknowledgement timeouts are outside bounded ranges")
        if not self.puback_timeout + self.app_ack_timeout + 1 <= self.lease_seconds <= 120:
            raise ValueError("MQTT queue lease must cover both bounded acknowledgement timeouts")
        client_id = "gw-" + "-".join(self.identity)
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                                  protocol=mqtt.MQTTv5)
        configure_client(self.client, app_env=os.getenv("APP_ENV", "local"),
            username=config.get("mqtt_username") or os.getenv("MQTT_USERNAME"),
            password=config.get("mqtt_password") or os.getenv("MQTT_PASSWORD"),
            tls_ca_file=config.get("mqtt_tls_ca_file") or os.getenv("MQTT_TLS_CA"),
            tls_cert_file=config.get("mqtt_tls_cert_file") or os.getenv("MQTT_TLS_CERT"),
            tls_key_file=config.get("mqtt_tls_key_file") or os.getenv("MQTT_TLS_KEY"), max_inflight=self.max_inflight,
            max_queued=self.max_queued)
        self._condition = threading.Condition()
        self._send_lock = threading.Lock()
        self._active: dict[str, dict[str, Any]] = {}
        self._connected = threading.Event()
        self._subscribe_request_rc: int | None = None
        self._subscribe_reason_codes: list[int] = []
        self.metrics = {"published": 0, "broker_puback": 0, "application_ack": 0,
                        "application_ack_duplicate": 0, "application_ack_timeout": 0,
                        "application_ack_callback_received": 0,
                        "application_ack_callback_valid": 0,
                        "application_ack_callback_unmatched": 0,
                        "application_ack_callback_batch_mismatch": 0,
                        "application_ack_callback_invalid": 0,
                        "application_ack_callback_late": 0,
                        "application_ack_callback_duplicate": 0,
                        "ack_subscription_error": 0, "publish_error": 0, "inflight_max_observed": 0,
                        "send_calls": 0, "busy_skips": 0, "disconnected_skips": 0,
                        "empty_claims": 0, "claimed_batches": 0, "claimed_messages": 0,
                        "transport_latency_ms": [], "application_ack_latency_ms": []}
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        host = config.get("mqtt_host", "127.0.0.1")
        port = int(config.get("mqtt_port", 1883))
        self.network = ReconnectingMqttLoop(self.client, host, port,
            keepalive=int(config.get("mqtt_keepalive_seconds", 30)),
            session_expiry_seconds=int(config.get("mqtt_session_expiry_seconds", 3600)),
            reconnect_min_seconds=float(config.get("mqtt_reconnect_min_seconds", .25)),
            reconnect_max_seconds=float(config.get("mqtt_reconnect_max_seconds", 15)))
        self.network.start()

    def _record_sample(self, name: str, value: float) -> None:
        values = self.metrics[name]
        values.append(float(value))
        if len(values) > 4096:
            del values[:len(values)-4096]

    @staticmethod
    def _percentile(values: list[float], q: float) -> float | None:
        if not values: return None
        ordered = sorted(values)
        return round(ordered[min(len(ordered)-1, max(0, int((len(ordered)-1)*q)))], 3)

    def metrics_snapshot(self) -> dict[str, Any]:
        return {"published": self.metrics["published"], "broker_puback": self.metrics["broker_puback"],
            "application_ack": self.metrics["application_ack"],
            "application_ack_duplicate": self.metrics["application_ack_duplicate"],
            "application_ack_timeout": self.metrics["application_ack_timeout"],
            **{key: int(self.metrics.get(key, 0)) for key in (
                "application_ack_callback_received", "application_ack_callback_valid",
                "application_ack_callback_unmatched", "application_ack_callback_batch_mismatch",
                "application_ack_callback_invalid", "application_ack_callback_late",
                "application_ack_callback_duplicate")},
            "ack_subscription_request_rc": getattr(self, "_subscribe_request_rc", None),
            "ack_subscription_reason_codes": list(getattr(self, "_subscribe_reason_codes", [])),
            "ack_subscription_ready": self._connected.is_set(),
            "ack_subscription_error": int(self.metrics.get("ack_subscription_error", 0)),
            "publish_error": self.metrics["publish_error"],
            "last_failure": dict(self.metrics.get("last_failure", {})) or None,
            "inflight_max_observed": self.metrics["inflight_max_observed"],
            "send_calls": self.metrics["send_calls"], "busy_skips": self.metrics["busy_skips"],
            "disconnected_skips": self.metrics["disconnected_skips"],
            "empty_claims": self.metrics["empty_claims"],
            "claimed_batches": self.metrics["claimed_batches"],
            "claimed_messages": self.metrics["claimed_messages"],
            "transport_ready": self._connected.is_set(),
            "network_loop_alive": bool(self.network.thread and self.network.thread.is_alive()),
            "network_error_category": self.network.last_error_category,
            "active_messages": len(self._active), "send_lock_busy": self._send_lock.locked(),
            "max_inflight_configured": self.max_inflight,
            "puback_timeout_seconds": self.puback_timeout,
            "application_ack_timeout_seconds": self.app_ack_timeout,
            "lease_seconds": self.lease_seconds,
            "transport_latency_ms": {"count": len(self.metrics["transport_latency_ms"]),
                "p50": self._percentile(self.metrics["transport_latency_ms"], .5),
                "p95": self._percentile(self.metrics["transport_latency_ms"], .95),
                "max": max(self.metrics["transport_latency_ms"], default=None)},
            "application_ack_latency_ms": {"count": len(self.metrics["application_ack_latency_ms"]),
                "p50": self._percentile(self.metrics["application_ack_latency_ms"], .5),
                "p95": self._percentile(self.metrics["application_ack_latency_ms"], .95),
                "max": max(self.metrics["application_ack_latency_ms"], default=None)}}

    @staticmethod
    def _mqtt_reason_code_value(reason_code: Any) -> int | None:
        value = getattr(reason_code, "value", reason_code)
        return int(value) if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 255 else None

    def _on_connect(self, client, _userdata, _flags, reason_code, _properties):
        if self._mqtt_reason_code_value(reason_code) != 0:
            self._connected.clear()
            return
        self._connected.clear()
        result, mid = client.subscribe(self.ack_topic, qos=1)
        self._subscribe_request_rc = (int(result)
            if isinstance(result, int) and not isinstance(result, bool) else None)
        if result == 0:
            self._subscribe_mid = mid
        else:
            self.metrics["ack_subscription_error"] = self.metrics.get("ack_subscription_error", 0) + 1

    def _on_subscribe(self, _client, _userdata, mid, reason_codes, _properties):
        if mid != getattr(self, "_subscribe_mid", None):
            return
        values = [self._mqtt_reason_code_value(code) for code in (reason_codes or [])]
        self._subscribe_reason_codes = [value for value in values if value is not None][:8]
        if values and all(value is not None and value < 0x80 for value in values):
            self._connected.set()
        else:
            self._connected.clear()
            self.metrics["ack_subscription_error"] = self.metrics.get("ack_subscription_error", 0) + 1

    def _on_disconnect(self, _client, _userdata, _disconnect_flags, _reason_code, _properties):
        self._connected.clear()
        with self._condition:
            self._condition.notify_all()

    def _on_message(self, _client, _userdata, message):
        from mqtt_protocol import parse_topic, validate_application_ack

        callback_started_ns = time.monotonic_ns()
        callback_started_monotonic = callback_started_ns / 1_000_000_000
        callback_started_epoch = time.time()
        with self._condition:
            self.metrics["application_ack_callback_received"] = (
                self.metrics.get("application_ack_callback_received", 0) + 1)
        try:
            if message.retain or message.qos != 1 or message.topic != self.ack_topic:
                with self._condition:
                    self.metrics["application_ack_callback_invalid"] = (
                        self.metrics.get("application_ack_callback_invalid", 0) + 1)
                return
            if len(message.payload) > 8192:
                with self._condition:
                    self.metrics["application_ack_callback_invalid"] = (
                        self.metrics.get("application_ack_callback_invalid", 0) + 1)
                return
            ack = json.loads(message.payload)
            identity = parse_topic(message.topic, "ingestion-ack")
            if identity != self.identity or not isinstance(ack, dict):
                with self._condition:
                    self.metrics["application_ack_callback_invalid"] = (
                        self.metrics.get("application_ack_callback_invalid", 0) + 1)
                return
            message_id, batch_id = ack.get("message_id"), ack.get("batch_id")
            with self._condition:
                active = self._active.get(message_id)
                if not active:
                    self.metrics["application_ack_callback_unmatched"] = (
                        self.metrics.get("application_ack_callback_unmatched", 0) + 1)
                    return
                if active.get("batch_id") != batch_id:
                    self.metrics["application_ack_callback_batch_mismatch"] = (
                        self.metrics.get("application_ack_callback_batch_mismatch", 0) + 1)
                    return
                validation_started_ns = time.monotonic_ns()
                try:
                    verified = validate_application_ack(ack, secret=self.ack_secret,
                        identity=self.identity, message_id=message_id, batch_id=batch_id)
                except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                    self.metrics["application_ack_callback_invalid"] = (
                        self.metrics.get("application_ack_callback_invalid", 0) + 1)
                    return
                validated_ns = time.monotonic_ns()
                ack_deadline = active.get("application_ack_deadline_monotonic")
                if (active.get("application_ack_timed_out") is True
                        or (isinstance(ack_deadline, (int, float))
                            and callback_started_monotonic > ack_deadline)):
                    active["application_ack_timed_out"] = True
                    self.metrics["application_ack_callback_late"] = (
                        self.metrics.get("application_ack_callback_late", 0) + 1)
                    return
                if active.get("ack") is not None:
                    self.metrics["application_ack_callback_duplicate"] = (
                        self.metrics.get("application_ack_callback_duplicate", 0) + 1)
                    return
                active["ack"] = verified
                active["application_ack_received_monotonic"] = callback_started_monotonic
                active["application_ack_received_monotonic_ns"] = callback_started_ns
                active["application_ack_received_unix_seconds"] = callback_started_epoch
                active["application_ack_callback_started_monotonic_ns"] = callback_started_ns
                active["application_ack_callback_started_unix_seconds"] = callback_started_epoch
                active["application_ack_validation_complete_monotonic_ns"] = validated_ns
                active["application_ack_validation_ms"] = max(
                    0.0, (validated_ns - validation_started_ns) / 1_000_000)
                active["application_ack_condition_notify_ms"] = max(
                    0.0, (time.monotonic_ns() - validated_ns) / 1_000_000)
                self.metrics["application_ack_callback_valid"] = (
                    self.metrics.get("application_ack_callback_valid", 0) + 1)
                self._condition.notify_all()
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            with self._condition:
                self.metrics["application_ack_callback_invalid"] = (
                    self.metrics.get("application_ack_callback_invalid", 0) + 1)
            return

    def _claim_fair(self, owner: str):
        cap = self.max_inflight
        def claim(lane, limit):
            return self.store.claim(lane, limit, owner, self.lease_seconds, active_lease_cap=cap)
        if cap == 1:
            first, second = ("live", "history") if getattr(self, "_next_single_lane", "live") == "live" else ("history", "live")
            self._next_single_lane = second
            claimed = claim(first, 1)
            return claimed or claim(second, 1)
        live = claim("live", max(1, cap // 2))
        history = claim("history", max(1, cap - len(live)))
        claimed_live = claim("live", max(0, cap - len(live) - len(history))) if len(live) + len(history) < cap else []
        live.extend(claimed_live)
        selected = []
        for index in range(max(len(live), len(history))):
            if index < len(live) and len(selected) < cap: selected.append(live[index])
            if index < len(history) and len(selected) < cap: selected.append(history[index])
        return selected

    def send_lane_once(self, lane: str = "live", worker_id: str | None = None) -> int:
        # The shared cap is across all scheduler lanes and callers, not per invocation.
        self.metrics["send_calls"] += 1
        if not self._send_lock.acquire(blocking=False):
            self.metrics["busy_skips"] += 1
            return 0
        try:
            return self._send_batch_once(lane, worker_id)
        finally:
            self._send_lock.release()

    def _send_batch_once(self, lane: str = "live", worker_id: str | None = None) -> int:
        del lane  # MQTT fairly drains both existing SQLite scheduling lanes.
        acknowledged = 0  # Every recoverable path has a truthful, durable ACK count.
        if not self._connected.is_set():
            self.metrics["disconnected_skips"] += 1
            return 0
        from mqtt_protocol import telemetry_envelope
        owner = worker_id or f"mqtt-{os.getpid()}-{uuid.uuid4().hex[:12]}"
        batch = self._claim_fair(owner)
        if not batch:
            self.metrics["empty_claims"] += 1
            return 0
        self.metrics["claimed_batches"] += 1
        self.metrics["claimed_messages"] += len(batch)
        batch_id = str(uuid.uuid4())
        trace_ids: set[str] = set()
        track_trace_id = getattr(self.store, "track_synthetic_stage_id", None)
        if callable(track_trace_id):
            for message_id, payload in batch:
                if track_trace_id(message_id, payload):
                    trace_ids.add(message_id)
        batch_fingerprint = (_batch_fingerprint([message_id for message_id, _payload in batch])
            if self.store.audit_enabled else None)
        now = time.monotonic()
        registered_ns = time.monotonic_ns()
        registered_epoch = time.time()
        with self._condition:
            for message_id, _payload in batch:
                self._active[message_id] = {"batch_id": batch_id, "ack": None, "worker_id": owner,
                    "published_at": now, "published_monotonic_ns": registered_ns,
                    "ack_slot_registered_monotonic_ns": registered_ns,
                    "ack_slot_registered_unix_seconds": registered_epoch, "puback": False,
                    "ack_commit_started": False, "application_ack_timed_out": False}
            self.metrics["inflight_max_observed"] = max(self.metrics["inflight_max_observed"], len(batch))
        published = []
        publish_audit_events = []
        stage = "publish_audit"
        def persist_publish_audit_events() -> None:
            if not self.store.audit_enabled or not publish_audit_events:
                return
            with self.store.lock:
                for event in publish_audit_events:
                    self.store._audit_synthetic_stage_locked("mqtt_publish_called", event["message_id"],
                        monotonic_ns=event["started_ns"], recorded_at=event["started_epoch"],
                        batch_fingerprint=batch_fingerprint)
                    duration_ms = max(0.0,
                        (event["completed_ns"] - event["started_ns"]) / 1_000_000)
                    if event.get("exception_class"):
                        self.store._audit_synthetic_stage_locked("mqtt_publish_exception", event["message_id"],
                            monotonic_ns=event["completed_ns"], recorded_at=event["completed_epoch"],
                            duration_ms=duration_ms, batch_fingerprint=batch_fingerprint,
                            context={"publish_exception_class": event["exception_class"],
                                "paho_publish_duration_ms": duration_ms})
                    else:
                        self.store._audit_synthetic_stage_locked("mqtt_publish_returned", event["message_id"],
                            monotonic_ns=event["completed_ns"], recorded_at=event["completed_epoch"],
                            duration_ms=duration_ms, batch_fingerprint=batch_fingerprint,
                            context={"paho_publish_return_code": event["return_code"],
                                "paho_publish_duration_ms": duration_ms})
                self.store.db.commit()
            publish_audit_events.clear()
        try:
            if self.store.audit_enabled:
                with self.store.lock:
                    for message_id, _payload in batch:
                        if message_id in trace_ids:
                            self.store._audit_synthetic_stage_locked("mqtt_ack_slot_registered", message_id,
                                monotonic_ns=registered_ns, recorded_at=registered_epoch,
                                batch_fingerprint=batch_fingerprint)
                        self.store._audit_locked("mqtt_publish_started", message_id,
                            monotonic_ns=registered_ns, recorded_at=registered_epoch,
                            batch_fingerprint=batch_fingerprint)
                    self.store.db.commit()
            for message_id, payload in batch:
                stage = "telemetry_envelope_encode"
                envelope = telemetry_envelope(payload, batch_id)
                serialized = json.dumps(envelope, separators=(",", ":"), allow_nan=False)
                published_at = time.monotonic()
                publish_started_ns = time.monotonic_ns()
                publish_started_epoch = time.time()
                with self._condition:
                    active = self._active.get(message_id)
                    if active and active.get("batch_id") == batch_id:
                        active["published_at"] = published_at
                        active["published_monotonic_ns"] = publish_started_ns
                stage = "mqtt_publish"
                try:
                    info = self.client.publish(self.telemetry_topic, serialized, qos=1, retain=False)
                except (OSError, TimeoutError, ConnectionError) as publish_exc:
                    # Paho can raise on connection/queue state as well as return a nonzero rc.
                    # Keep only the exception type; never serialize its text.
                    completed_ns = time.monotonic_ns()
                    completed_epoch = time.time()
                    if message_id in trace_ids:
                        publish_audit_events.append({"message_id": message_id,
                            "started_ns": publish_started_ns, "started_epoch": publish_started_epoch,
                            "completed_ns": completed_ns, "completed_epoch": completed_epoch,
                            "return_code": None, "exception_class": type(publish_exc).__name__})
                        persist_publish_audit_events()
                    raise MqttPublishFailure(None, None, type(publish_exc).__name__, True) from publish_exc
                except Exception as publish_exc:
                    completed_ns = time.monotonic_ns()
                    completed_epoch = time.time()
                    if message_id in trace_ids:
                        publish_audit_events.append({"message_id": message_id,
                            "started_ns": publish_started_ns, "started_epoch": publish_started_epoch,
                            "completed_ns": completed_ns, "completed_epoch": completed_epoch,
                            "return_code": None, "exception_class": type(publish_exc).__name__})
                        persist_publish_audit_events()
                    raise
                publish_returned_ns = time.monotonic_ns()
                publish_returned_epoch = time.time()
                return_code = int(info.rc)
                if message_id in trace_ids:
                    publish_audit_events.append({"message_id": message_id,
                        "started_ns": publish_started_ns, "started_epoch": publish_started_epoch,
                        "completed_ns": publish_returned_ns, "completed_epoch": publish_returned_epoch,
                        "return_code": return_code})
                if return_code != 0:
                    persist_publish_audit_events()
                    symbol, recoverable = _paho_result_details(return_code)
                    raise MqttPublishFailure(return_code, symbol, "PahoReturnCode", recoverable)
                published.append((message_id, info, published_at, publish_started_ns))
                self.metrics["published"] += 1
            persist_publish_audit_events()
            # PUBACK is tracked as transport evidence only. It never authorizes SQLite deletion.
            stage = "puback_wait"
            puback_deadline = time.monotonic() + self.puback_timeout
            puback_audit_events = []
            for message_id, info, started, started_ns in published:
                remaining = max(0.0, puback_deadline - time.monotonic())
                try:
                    info.wait_for_publish(timeout=remaining)
                except (ValueError, RuntimeError):
                    pass
                if info.is_published():
                    observed_ns = time.monotonic_ns()
                    observed_epoch = time.time()
                    with self._condition:
                        active = self._active.get(message_id)
                        if active and active["batch_id"] == batch_id:
                            active["puback"] = True
                            active["telemetry_puback_monotonic_ns"] = observed_ns
                    latency_ms = max(0.0, (observed_ns - started_ns) / 1_000_000)
                    self.metrics["broker_puback"] += 1
                    self._record_sample("transport_latency_ms", latency_ms)
                    if self.store.audit_enabled:
                        puback_audit_events.append((message_id, latency_ms, observed_ns, observed_epoch))
            if puback_audit_events:
                stage = "puback_audit"
                with self.store.lock:
                    for message_id, latency_ms, observed_ns, observed_epoch in puback_audit_events:
                        self.store._audit_locked("mqtt_broker_puback", message_id,
                            monotonic_ns=observed_ns, recorded_at=observed_epoch,
                            duration_ms=latency_ms, batch_fingerprint=batch_fingerprint)
                    self.store.db.commit()
            stage = "application_ack_wait"
            ack_wait_started_monotonic = time.monotonic()
            ack_wait_started_ns = time.monotonic_ns()
            ack_wait_started_epoch = time.time()
            ack_deadline = ack_wait_started_monotonic + self.app_ack_timeout
            with self._condition:
                for message_id, _payload in batch:
                    active = self._active.get(message_id)
                    if active and active.get("batch_id") == batch_id:
                        active["application_ack_wait_started_monotonic"] = ack_wait_started_monotonic
                        active["application_ack_wait_started_monotonic_ns"] = ack_wait_started_ns
                        active["application_ack_wait_started_unix_seconds"] = ack_wait_started_epoch
                        active["application_ack_deadline_monotonic"] = ack_deadline
            if trace_ids and self.store.audit_enabled:
                with self.store.lock:
                    for message_id in trace_ids:
                        self.store._audit_synthetic_stage_locked("mqtt_application_ack_wait_started", message_id,
                            monotonic_ns=ack_wait_started_ns, recorded_at=ack_wait_started_epoch,
                            batch_fingerprint=batch_fingerprint)
                    self.store.db.commit()
            timed_out_ids = []
            timeout_observed_ns = None
            timeout_observed_epoch = None
            while True:
                accepted_acks = []
                unresolved_ids = []
                with self._condition:
                    for message_id, _payload in batch:
                        active = self._active.get(message_id)
                        if not active or active.get("batch_id") != batch_id:
                            continue
                        if active.get("ack") is not None and not active.get("ack_commit_started"):
                            active["ack_commit_started"] = True
                            evidence = dict(active["ack"])
                            callback_ns = active.get("application_ack_callback_started_monotonic_ns")
                            if type(callback_ns) is not int:
                                callback_ns = active.get("application_ack_received_monotonic_ns")
                            callback_epoch = active.get("application_ack_callback_started_unix_seconds")
                            if not isinstance(callback_epoch, (int, float)):
                                callback_epoch = active.get("application_ack_received_unix_seconds")
                            wait_started_ns = active.get("application_ack_wait_started_monotonic_ns")
                            wait_ms = ((callback_ns - wait_started_ns) / 1_000_000
                                if type(callback_ns) is int and type(wait_started_ns) is int
                                and callback_ns >= wait_started_ns else None)
                            published_at = active.get("published_at", now)
                            evidence.update({
                                "application_ack_received_monotonic_ns": callback_ns,
                                "application_ack_received_unix_seconds": callback_epoch,
                                "application_ack_callback_started_monotonic_ns": callback_ns,
                                "application_ack_callback_started_unix_seconds": callback_epoch,
                                "application_ack_validation_ms": active.get("application_ack_validation_ms"),
                                "application_ack_condition_notify_ms": active.get("application_ack_condition_notify_ms"),
                                "application_ack_wait_ms": wait_ms,
                                "application_ack_latency_ms": max(0.0,
                                    (active.get("application_ack_received_monotonic", published_at)
                                     - published_at) * 1000),
                                "batch_fingerprint": batch_fingerprint,
                            })
                            accepted_acks.append((message_id, evidence))
                        elif active.get("ack") is None:
                            unresolved_ids.append(message_id)
                    remaining = ack_deadline - time.monotonic()
                    if not accepted_acks:
                        if not unresolved_ids:
                            break
                        if remaining <= 0:
                            for message_id in unresolved_ids:
                                active = self._active.get(message_id)
                                if active and active.get("batch_id") == batch_id:
                                    active["application_ack_timed_out"] = True
                            timed_out_ids = unresolved_ids
                            timeout_observed_ns = time.monotonic_ns()
                            timeout_observed_epoch = time.time()
                            break
                        self._condition.wait(timeout=min(.1, max(0.0, remaining)))
                        continue
                # Persist every valid ACK currently available, even if another ID in the
                # same claimed batch has not responded. SQLite remains the commit authority.
                stage = "sqlite_ack_commit"
                deleted_ids = self.store.acknowledged_batch(accepted_acks, worker_id=owner)
                # Keep the durable count current before metrics or retry bookkeeping can fail.
                acknowledged += len(deleted_ids)
                for message_id, evidence in accepted_acks:
                    if message_id not in deleted_ids:
                        self.store.failed(message_id, "application_ack_timeout", worker_id=owner)
                        self.metrics["application_ack_timeout"] += 1
                        continue
                    self.metrics["application_ack"] += 1
                    if evidence.get("duplicate"):
                        self.metrics["application_ack_duplicate"] += 1
                    latency_ms = evidence.get("application_ack_latency_ms")
                    if isinstance(latency_ms, (int, float)):
                        self._record_sample("application_ack_latency_ms", latency_ms)
                with self._condition:
                    for message_id, _evidence in accepted_acks:
                        active = self._active.get(message_id)
                        if active and active.get("batch_id") == batch_id:
                            active["ack_commit_complete"] = message_id in deleted_ids
                    self._condition.notify_all()
                stage = "application_ack_wait"
            if timed_out_ids and timeout_observed_ns is not None and trace_ids:
                elapsed_wait_ms = max(0.0,
                    (timeout_observed_ns - ack_wait_started_ns) / 1_000_000)
                with self.store.lock:
                    for message_id in timed_out_ids:
                        if message_id in trace_ids:
                            self.store._audit_synthetic_stage_locked("mqtt_application_ack_timeout", message_id,
                                monotonic_ns=timeout_observed_ns,
                                recorded_at=timeout_observed_epoch,
                                duration_ms=elapsed_wait_ms,
                                batch_fingerprint=batch_fingerprint,
                                context={"application_ack_wait_ms": elapsed_wait_ms})
                    self.store.db.commit()
            for message_id in timed_out_ids:
                self.store.failed(message_id, "application_ack_timeout", worker_id=owner)
                self.metrics["application_ack_timeout"] += 1
        except Exception as exc:
            self.metrics["publish_error"] += 1
            evidence = _mqtt_failure_evidence(exc, component="gateway", operation="send_batch",
                stage=stage, primary=True)
            self.metrics["last_failure"] = evidence
            logging.error("gateway_mqtt_failure %s", json.dumps(evidence,
                sort_keys=True, separators=(",", ":")))
            if isinstance(exc, sqlite3.Error):
                try:
                    with self.store.lock:
                        if getattr(self.store.db, "in_transaction", False):
                            self.store.db.rollback()
                except Exception as rollback_exc:
                    rollback_evidence = _mqtt_failure_evidence(rollback_exc, component="gateway",
                        operation="send_batch_recovery", stage="sqlite_rollback", primary=False)
                    logging.error("gateway_mqtt_failure %s", json.dumps(rollback_evidence,
                        sort_keys=True, separators=(",", ":")))
                    raise
            retry_category = (f"mqtt_publish_{exc.symbol.lower()}" if isinstance(exc, MqttPublishFailure)
                and exc.symbol else type(exc).__name__.lower())
            recovery_errors = []
            for message_id, _payload in batch:
                try:
                    # Already committed rows are absent; this only releases/retries unresolved IDs.
                    self.store.failed(message_id, retry_category[:80], worker_id=owner)
                except Exception as recovery_exc:
                    recovery_errors.append(recovery_exc)
                    recovery_evidence = _mqtt_failure_evidence(recovery_exc, component="gateway",
                        operation="release_failed_batch_lease", stage="retry_lease_release", primary=False)
                    logging.error("gateway_mqtt_failure %s", json.dumps(recovery_evidence,
                        sort_keys=True, separators=(",", ":")))
            if recovery_errors:
                raise MqttRecoveryFailure(type(exc).__name__,
                    type(recovery_errors[0]).__name__) from recovery_errors[0]
            if not _is_recoverable_mqtt_error(exc):
                raise
            # A transient failure is contained; stable IDs remain queued with bounded Store backoff.
        finally:
            with self._condition:
                for message_id, _payload in batch:
                    current = self._active.get(message_id)
                    if current and current.get("batch_id") == batch_id:
                        self._active.pop(message_id, None)
                self._condition.notify_all()
        return acknowledged

    def heartbeat(self, metrics: dict[str, Any]) -> bool:
        if not self._connected.is_set(): return False
        try:
            body = {"schema_version": 1, "tenant_id": self.identity[0], "factory_id": self.identity[1],
                "gateway_id": self.identity[2], "observed_at": datetime.now(timezone.utc).isoformat(),
                "pending_count": int(metrics.get("pending", 0)),
                "live_pending": int(metrics.get("live_pending", 0)),
                "history_pending": int(metrics.get("history_pending", 0)),
                "in_flight": int(metrics.get("in_flight", 0))}
            info = self.client.publish(self.health_topic, json.dumps(body, separators=(",", ":")),
                                       qos=1, retain=False)
            info.wait_for_publish(timeout=2)
            return info.is_published()
        except Exception:
            return False

    def close(self) -> None:
        self.network.close(timeout=3)


async def _run_mqtt_sender_loop(delivery, stop_event, scheduler: dict[str, Any],
                               lifecycle: dict[str, Any], *, interval: float,
                               drain_complete, on_fatal) -> None:
    """Keep transient sender faults bounded/retryable; surface programming/fatal faults."""
    import asyncio
    delay = max(0.05, float(interval))
    while True:
        if stop_event.is_set():
            try:
                if drain_complete():
                    return
            except Exception as exc:
                evidence = _mqtt_failure_evidence(exc, component="gateway",
                    operation="sender_drain_check", stage="shutdown_queue_check", primary=True)
                lifecycle["healthy"] = False
                lifecycle["fatal_exception_class"] = type(exc).__name__
                lifecycle["last_failure"] = evidence
                evidence["fatal"] = True
                logging.error("gateway_sender_failed %s", json.dumps(evidence,
                    sort_keys=True, separators=(",", ":")))
                on_fatal(evidence)
                return
        scheduler["loop_iterations"] += 1
        scheduler["send_calls"] += 1
        started = time.monotonic()
        scheduler["in_send_call"] = True
        try:
            acknowledged = await asyncio.to_thread(delivery.send_lane_once)
            if type(acknowledged) is not int or acknowledged < 0:
                raise TypeError("MQTT sender returned an invalid acknowledgement count")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            evidence = _mqtt_failure_evidence(exc, component="gateway", operation="send_lane_once",
                stage=getattr(exc, "stage", "sender_dispatch"), primary=True)
            evidence["sender_loop_iterations"] = scheduler["loop_iterations"]
            evidence["last_successful_send_calls"] = lifecycle.get("successful_send_calls", 0)
            evidence["last_successful_ack_count"] = lifecycle.get("last_ack_count", 0)
            last_success = lifecycle.get("last_success_monotonic")
            evidence["seconds_since_last_success"] = (round(time.monotonic()-last_success, 3)
                if isinstance(last_success, (int, float)) else None)
            lifecycle["last_failure"] = evidence
            lifecycle["last_exception_class"] = type(exc).__name__
            lifecycle["last_progress_monotonic"] = lifecycle.get("last_success_monotonic")
            if _is_recoverable_mqtt_error(exc):
                lifecycle["consecutive_recoverable_failures"] = int(
                    lifecycle.get("consecutive_recoverable_failures", 0)) + 1
                evidence["consecutive_failures"] = lifecycle["consecutive_recoverable_failures"]
                logging.error("gateway_sender_recoverable_failure %s", json.dumps(evidence,
                    sort_keys=True, separators=(",", ":")))
                scheduler["last_send_exception_class"] = type(exc).__name__
                scheduler["in_send_call"] = False
                scheduler["last_send_duration_ms"] = round((time.monotonic()-started)*1000, 3)
                # Capped, explicit scheduler backoff; message-level retry policy stays in SQLite.
                await asyncio.sleep(delay)
                delay = min(8.0, max(delay * 2.0, 0.05))
                continue
            lifecycle["healthy"] = False
            lifecycle["fatal_exception_class"] = type(exc).__name__
            evidence["fatal"] = True
            logging.error("gateway_sender_failed %s", json.dumps(evidence,
                sort_keys=True, separators=(",", ":")))
            scheduler["last_send_exception_class"] = type(exc).__name__
            scheduler["in_send_call"] = False
            scheduler["last_send_duration_ms"] = round((time.monotonic()-started)*1000, 3)
            on_fatal(evidence)
            return
        finally:
            scheduler["in_send_call"] = False
            scheduler["last_send_duration_ms"] = round((time.monotonic()-started)*1000, 3)
        lifecycle["successful_send_calls"] = int(lifecycle.get("successful_send_calls", 0)) + 1
        lifecycle["last_success_monotonic"] = time.monotonic()
        lifecycle["last_ack_count"] = int(acknowledged or 0)
        lifecycle["consecutive_recoverable_failures"] = 0
        delay = max(0.05, float(interval))
        scheduler["last_send_exception_class"] = None
        if acknowledged:
            scheduler["acknowledged_messages"] += int(acknowledged)
            logging.info("mqtt_application_ack_committed count=%d", acknowledged)
        else:
            scheduler["zero_ack_returns"] += 1
        if stop_event.is_set():
            await asyncio.sleep(min(0.25, delay))
        else:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass


class GatewayMetrics:
    def __init__(self):
        self.lock=threading.Lock(); self.counts={}; self.totals={}; self.samples={}; self.last_read_at=None; self.last_report=None; self.last_pending=None; self.opcua_connected=False; self.opcua_disconnect_fallback=False
    def increment(self,key:str,n:int=1):
        with self.lock:
            self.counts[key]=self.counts.get(key,0)+n;self.totals[key]=self.totals.get(key,0)+n
    def observe(self,key:str,value:float):
        with self.lock:
            values=self.samples.setdefault(key,[]); values.append(float(value))
            if len(values)>1000: del values[:len(values)-1000]
    def mark_read(self):
        with self.lock: self.last_read_at=datetime.now(timezone.utc).isoformat()
    def totals_snapshot(self)->dict[str,int]:
        allowed=("http_request","http_error","retry","timeout","rejected","ack","inserted","duplicate")
        with self.lock:return {key:int(self.totals.get(key,0)) for key in allowed}
    @staticmethod
    def _percentile(values:list[float],percentile:float)->float:
        if not values:return 0.0
        ordered=sorted(values); index=min(len(ordered)-1,max(0,int((len(ordered)-1)*percentile)))
        return round(ordered[index],2)
    def snapshot(self,store:StoreAndForward,poll_interval:float,opcua_connected:bool)->dict[str,Any]:
        now=time.monotonic(); queue=store.metrics()
        with self.lock:
            previous=self.last_report or (now-30); elapsed=max(.001,now-previous); self.last_report=now
            net_delta=queue["pending"]-(self.last_pending if self.last_pending is not None else queue["pending"])
            self.last_pending=queue["pending"]
            counts=dict(self.counts); totals=dict(self.totals); self.counts.clear(); samples={k:list(v) for k,v in self.samples.items()}
            for values in self.samples.values(): values.clear()
            return {"opcua_connected":opcua_connected,"poll_interval_seconds":poll_interval,
                "last_successful_read_at":self.last_read_at,"new_messages":counts.get("new",0),
                "total_generated":totals.get("new",0),"total_acknowledged":totals.get("ack",0),
                "http_requests":counts.get("http_request",0),
                "live_pending":queue["live_pending"],"history_pending":queue["history_pending"],
                "pending":queue["pending"],"in_flight":queue["in_flight"],"blocked_pending":queue["blocked_pending"],"error_queue":queue["error_queue"],
                "oldest_pending_age_seconds":queue["oldest_pending_age_seconds"],
                "newest_pending_age_seconds":queue["newest_pending_age_seconds"],
                "inserted":counts.get("inserted",0),"duplicates":counts.get("duplicate",0),
                "retry":counts.get("retry",0),"rejected":counts.get("rejected",0),"timeouts":counts.get("timeout",0),
                "opcua_read_errors":counts.get("opcua_read_error",0),"opcua_reconnects":counts.get("opcua_reconnect",0),
                "acked_per_second":round(counts.get("ack",0)/elapsed,2),"new_per_second":round(counts.get("new",0)/elapsed,2),
                "net_queue_delta":net_delta,
                "http_ms_p50":self._percentile(samples.get("http_ms",[]),.50),
                "http_ms_p95":self._percentile(samples.get("http_ms",[]),.95),
                "backend_ms_p50":self._percentile(samples.get("backend_ms",[]),.50),
                "backend_ms_p95":self._percentile(samples.get("backend_ms",[]),.95),
                "db_ms_p50":self._percentile(samples.get("db_ms",[]),.50),
                "db_ms_p95":self._percentile(samples.get("db_ms",[]),.95),
                "db_transaction_ms_p50":self._percentile(samples.get("db_tx_ms",[]),.50),
                "db_transaction_ms_p95":self._percentile(samples.get("db_tx_ms",[]),.95),
                "db_statements_p50":self._percentile(samples.get("db_statements",[]),.50),
                "e2e_ms_p50":self._percentile(samples.get("e2e_ms",[]),.50),
                "e2e_ms_p95":self._percentile(samples.get("e2e_ms",[]),.95),
                "live_e2e_ms_p50":self._percentile(samples.get("e2e_live_ms",[]),.50),
                "live_e2e_ms_p95":self._percentile(samples.get("e2e_live_ms",[]),.95),
                "history_e2e_ms_p95":self._percentile(samples.get("e2e_history_ms",[]),.95),
                "poll_ms_p95":self._percentile(samples.get("poll_ms",[]),.95),
                "batch_size_p50":self._percentile(samples.get("batch_size",[]),.50),
                "batch_size_p95":self._percentile(samples.get("batch_size",[]),.95)}

class HttpDelivery:
    """Persistent pooled HTTP client and lease-backed, independently callable lane sender."""
    def __init__(self,store:StoreAndForward,api_url:str,token:str,timeout:float=8,batch_size:int=100,
                 max_concurrency:int=2,identity:dict[str,str]|None=None,connect_timeout:float=5,
                 read_timeout:float|None=None,write_timeout:float|None=None,pool_timeout:float=5,
                 max_connections:int|None=None,keepalive_connections:int|None=None,run_id:str|None=None,
                 live_sender_workers:int=1, *, secure_http_context=None):
        self.store,self.api_url,self.token=store,api_url.rstrip("/"),token
        self.batch_size=max(1,min(500,batch_size)); self.max_concurrency=max(2,min(8,max_concurrency))
        # Keep one live-batch slot beyond the actual live sender count. This lets a sender
        # whose HTTP response is waiting behind an older FIFO ACK return to claim the next
        # batch, while the bounded ticket window prevents claimed live leases from piling up.
        self.live_sender_workers=max(1,min(self.max_concurrency-1,int(live_sender_workers)))
        self._live_ack_window=self.live_sender_workers+1
        self._last_live_rtt_seconds = 0.0
        self._live_ack_slots=threading.BoundedSemaphore(self._live_ack_window)
        self._live_settlement_executor=ThreadPoolExecutor(max_workers=self._live_ack_window,
            thread_name_prefix="gateway-http-live-ack")
        self.identity=identity or {}; self.worker_id=f"{os.getpid()}-{uuid.uuid4().hex[:12]}"
        self.run_id=run_id
        if self.run_id is not None and not re.fullmatch(r"[0-9a-f]{12}",self.run_id):
            raise ValueError("benchmark run identifier must be twelve lowercase hexadecimal characters")
        pool_size=max(self.max_concurrency+1,int(max_connections or self.max_concurrency+2))
        keepalive=max(1,min(pool_size,int(keepalive_connections or pool_size)))
        limits=httpx.Limits(max_connections=pool_size,max_keepalive_connections=keepalive)
        self.secure_http = secure_http_context is not None
        self._recovery_lock = threading.Lock()
        self._next_recovery = 0.0
        self._retry_pending = False
        secure_options = ({"verify": secure_http_context, "trust_env": False, "follow_redirects": False}
                          if self.secure_http else {})
        self.client=httpx.Client(timeout=httpx.Timeout(connect=connect_timeout,read=read_timeout or timeout,
            write=write_timeout or timeout,pool=pool_timeout),limits=limits,**secure_options)
        self.lease_seconds=max(45.0,connect_timeout+(read_timeout or timeout)+(write_timeout or timeout)+pool_timeout+10)
        self.metrics=GatewayMetrics()
        # Live HTTP requests may finish out of order; the bounded settlement window keeps
        # their durable response effects in the same FIFO order as the claims.
        self._live_claim_lock=threading.Lock()
        self._live_ack_condition=threading.Condition()
        self._live_ack_tickets=[]
        self._live_claim_sequence=0
        self._live_ticket_sequences={}
        self._activity_lock=threading.Lock()
        self._active_senders={"live":0,"history":0}
        self._active_http_requests=0
        self._active_ordered_ack_waiters=0
        self._event_loop_probe={"last_lag_ms":None,"max_lag_ms":None,"samples":0,
                                "observed_monotonic_ns":None}
        self._event_loop_probe_lock=threading.Lock()
        self._pool_sample_interval_ms=10.0
        self._pool_monitor_stop=threading.Event()
        self._pool_wait_lock=threading.Lock()
        self._pool_wait_active={}
        self._pool_wait_results={}
        self._pool_monitor_thread=None
        if self.store.audit_enabled and self.run_id:
            self._pool_monitor_thread=threading.Thread(target=self._monitor_http_pool,
                name="gateway-http-pool-diagnostics",daemon=True)
            self._pool_monitor_thread.start()

    def set_event_loop_probe(self, *, last_lag_ms: float | None, max_lag_ms: float | None,
                             samples: int) -> None:
        with self._event_loop_probe_lock:
            self._event_loop_probe={"last_lag_ms":last_lag_ms,"max_lag_ms":max_lag_ms,
                "samples":int(samples),"observed_monotonic_ns":time.monotonic_ns()}

    def _pool_object(self):
        transport=getattr(self.client,"_transport",None)
        return getattr(transport,"_pool",None)

    def _pool_snapshot(self) -> dict[str,Any]:
        pool=self._pool_object()
        if pool is None:
            return {"pool_active_requests":None,"pool_queued_requests":None,
                    "pool_connection_count":None,"pool_max_connections":None}
        lock=getattr(pool,"_optional_thread_lock",None)
        try:
            if lock is None:
                requests=list(getattr(pool,"_requests",[]))
                connections=list(getattr(pool,"_connections",[]))
            else:
                with lock:
                    requests=list(getattr(pool,"_requests",[]))
                    connections=list(getattr(pool,"_connections",[]))
            queued=sum(1 for item in requests if item.is_queued())
            return {"pool_active_requests":len(requests)-queued,"pool_queued_requests":queued,
                    "pool_connection_count":len(connections),
                    "pool_max_connections":getattr(pool,"_max_connections",None)}
        except Exception:
            return {"pool_active_requests":None,"pool_queued_requests":None,
                    "pool_connection_count":None,"pool_max_connections":None}

    def _monitor_http_pool(self) -> None:
        """Sample httpcore queue membership only for the explicitly audited E2E profile."""
        pool=self._pool_object()
        if pool is None or not hasattr(pool,"_requests"):
            return
        while not self._pool_monitor_stop.is_set():
            now_ns=time.monotonic_ns()
            queued={}
            assigned={}
            lock=getattr(pool,"_optional_thread_lock",None)
            try:
                if lock is None:
                    requests=list(pool._requests)
                else:
                    with lock: requests=list(pool._requests)
                for item in requests:
                    request=getattr(item,"request",None)
                    extensions=getattr(request,"extensions",{})
                    request_fp=extensions.get("phase232_request_fingerprint")
                    batch_fp=extensions.get("phase232_batch_fingerprint")
                    send_started_ns=extensions.get("phase232_transport_started_monotonic_ns")
                    if (not isinstance(request_fp,str) or not re.fullmatch(r"[0-9a-f]{20}",request_fp)
                            or not isinstance(batch_fp,str) or not re.fullmatch(r"[0-9a-f]{20}",batch_fp)):
                        continue
                    item_data={"request_fingerprint":request_fp,"batch_fingerprint":batch_fp,
                        "send_started_monotonic_ns":send_started_ns if isinstance(send_started_ns,int) else None}
                    (queued if item.is_queued() else assigned)[request_fp]=item_data
            except Exception:
                self._pool_monitor_stop.wait(self._pool_sample_interval_ms/1000)
                continue
            with self._pool_wait_lock:
                for request_fp,item_data in queued.items():
                    state=self._pool_wait_active.setdefault(request_fp,{**item_data,"queued_first_seen_ns":now_ns})
                    state["last_queued_seen_ns"]=now_ns
                for request_fp,item_data in assigned.items():
                    state=self._pool_wait_active.pop(request_fp,None)
                    if state is not None:
                        send_ns=state.get("send_started_monotonic_ns")
                        first_ns=state.get("queued_first_seen_ns")
                        last_ns=state.get("last_queued_seen_ns")
                        self._pool_wait_results[request_fp]={"request_fingerprint":request_fp,
                            "batch_fingerprint":state.get("batch_fingerprint"),
                            "observation":"queued_then_assigned",
                            "pool_wait_observed_queued_span_ms":max(0.0,(last_ns-first_ns)/1_000_000)
                                if first_ns is not None and last_ns is not None else None,
                            "pool_wait_upper_bound_ms":max(0.0,(now_ns-send_ns)/1_000_000) if send_ns else None,
                            "pool_wait_sample_interval_ms":self._pool_sample_interval_ms}
                    else:
                        self._pool_wait_results.setdefault(request_fp,{"request_fingerprint":request_fp,
                            "batch_fingerprint":item_data.get("batch_fingerprint"),
                            "observation":"assigned_without_queued_sample",
                            "pool_wait_observed_queued_span_ms":None,"pool_wait_upper_bound_ms":None,
                            "pool_wait_sample_interval_ms":self._pool_sample_interval_ms})
                if len(self._pool_wait_results)>4096:
                    for request_fp in list(self._pool_wait_results)[:len(self._pool_wait_results)-4096]:
                        self._pool_wait_results.pop(request_fp,None)
            self._pool_monitor_stop.wait(self._pool_sample_interval_ms/1000)

    def _take_pool_wait_result(self, request_fingerprint: str,
                               response_received_ns: int | None = None) -> dict[str,Any] | None:
        with self._pool_wait_lock:
            result=self._pool_wait_results.pop(request_fingerprint,None)
            state=self._pool_wait_active.pop(request_fingerprint,None)
            if result is not None or state is None:
                return result
            first_ns=state.get("queued_first_seen_ns")
            last_ns=state.get("last_queued_seen_ns")
            send_ns=state.get("send_started_monotonic_ns")
            return {"request_fingerprint":request_fingerprint,
                "batch_fingerprint":state.get("batch_fingerprint"),
                "observation":"queued_assignment_not_sampled",
                "pool_wait_observed_queued_span_ms":max(0.0,(last_ns-first_ns)/1_000_000)
                    if first_ns is not None and last_ns is not None else None,
                "pool_wait_upper_bound_ms":max(0.0,(response_received_ns-send_ns)/1_000_000)
                    if type(response_received_ns) is int and type(send_ns) is int else None,
                "pool_wait_sample_interval_ms":self._pool_sample_interval_ms}

    def _activity_snapshot(self, ticket=None) -> dict[str,Any]:
        with self._activity_lock:
            snapshot={"active_live_senders":self._active_senders["live"],
                "active_history_senders":self._active_senders["history"],
                "active_http_requests":self._active_http_requests,
                "active_ordered_ack_waiters":self._active_ordered_ack_waiters}
        with self._live_ack_condition:
            snapshot["live_ack_ticket_depth"]=len(self._live_ack_tickets)
            snapshot["ack_ticket_position"]=(self._live_ack_tickets.index(ticket)
                if ticket is not None and ticket in self._live_ack_tickets else None)
            snapshot["live_claim_sequence"]=(getattr(self,"_live_ticket_sequences",{}).get(ticket)
                if ticket is not None else None)
        with self._event_loop_probe_lock:
            probe=dict(self._event_loop_probe)
        snapshot.update({"loop_lag_last_ms":probe.get("last_lag_ms"),
            "loop_lag_max_ms":probe.get("max_lag_ms"),"loop_lag_samples":probe.get("samples")})
        snapshot.update(self._pool_snapshot())
        return snapshot

    def _audit_batch_events(self, batch: list[tuple[str,dict[str,Any]]], *,
                            batch_fingerprint: str, lane: str, worker_id: str,
                            request_fingerprint: str | None = None,
                            events: list[dict[str,Any]]) -> None:
        if not self.store.audit_enabled or not events:
            return
        with self.store.lock:
            for index,(message_id,_payload) in enumerate(batch):
                for item in events:
                    event_context={"batch_index":index,"batch_size":len(batch),
                        "worker_fingerprint":_synthetic_fingerprint(worker_id)}
                    if request_fingerprint:
                        event_context["request_fingerprint"]=request_fingerprint
                    event_context.update(item.get("context") or {})
                    self.store._audit_locked(item["event"],message_id,
                        monotonic_ns=item.get("monotonic_ns"),duration_ms=item.get("duration_ms"),
                        remote_utc=item.get("remote_utc"),batch_fingerprint=batch_fingerprint,
                        lane=lane,context=event_context)
            try:
                self.store.db.commit()
            except sqlite3.Error:
                self.store.db.rollback()
                logging.warning("gateway_audit_write_failed event=batch_diagnostic")

    def _audit_batch_event(self, event: str, batch: list[tuple[str,dict[str,Any]]], *,
                           batch_fingerprint: str, lane: str, worker_id: str,
                           request_fingerprint: str | None = None, monotonic_ns: int | None = None,
                           duration_ms: float | None = None, context: dict[str,Any] | None = None) -> None:
        self._audit_batch_events(batch,batch_fingerprint=batch_fingerprint,lane=lane,
            worker_id=worker_id,request_fingerprint=request_fingerprint,events=[{
                "event":event,"monotonic_ns":monotonic_ns,"duration_ms":duration_ms,
                "context":context or {}}])

    def should_group_live_scan(self, poll_interval: float, machines: int) -> bool:
        """Under slow HTTP, avoid occupying the last worker with a partial batch.

        Keep the first sender available immediately. The other sender can group
        up to two scans, bounded by oldest enqueue age even if collection stops.
        Never hold an alarm, retry, or full batch for another scan.
        """
        if (self.live_sender_workers < 2 or poll_interval <= 0 or machines < 1
                or self._last_live_rtt_seconds <= poll_interval):
            return False
        with self._live_ack_condition:
            if len(self._live_ack_tickets) < self.live_sender_workers - 1:
                return False
        target = min(self.batch_size, 2 * machines)
        now = time.time()
        with self.store.lock:
            rows = self.store.db.execute(
                "SELECT created_at, attempts, payload FROM outbound WHERE lane='live' "
                "AND error_blocked=0 AND retry_after<=? AND (lease_owner IS NULL OR lease_until<=?) "
                "ORDER BY created_at,message_id LIMIT ?", (now, now, target)).fetchall()
        if not rows or len(rows) >= target:
            return False
        age = now - datetime.fromisoformat(rows[0][0]).timestamp()
        if not 0 <= age < min(2.1, poll_interval + .1):
            return False
        for _, attempts, raw in rows:
            if attempts:
                return False
            values = json.loads(raw).get("values", {})
            if any(value for key, value in values.items()
                   if key in {"alarm_active", "fault"} or key.endswith("_alarm")):
                return False
        return True

    def _claim_lane_batch(self,lane:str,limit:int,owner:str):
        if lane!="live":
            return self.store.claim(lane,limit,owner,self.lease_seconds),None
        if not self._live_ack_slots.acquire(blocking=False):
            self.metrics.increment("live_ack_window_full")
            return [],None
        batch=[]
        ticket_registered=False
        try:
            with self._live_claim_lock:
                batch=self.store.claim(lane,limit,owner,self.lease_seconds)
                if not batch:return batch,None
                with self.store.lock:
                    row=self.store.db.execute("SELECT created_at FROM outbound WHERE message_id=?",(batch[0][0],)).fetchone()
                ticket=(row[0] if row else "",batch[0][0])
                with self._live_ack_condition:
                    self._live_claim_sequence+=1
                    self._live_ticket_sequences[ticket]=self._live_claim_sequence
                    self._live_ack_tickets.append(ticket)
                    self._live_ack_tickets.sort()
                    ticket_registered=True
                    self._live_ack_condition.notify_all()
                return batch,ticket
        except Exception:
            if batch and not ticket_registered:
                for message_id,_payload in batch:
                    try:
                        self.store.failed(message_id,"live_claim_ticket_registration_failed",worker_id=owner)
                    except Exception:
                        pass
            raise
        finally:
            if not ticket_registered:
                self._live_ack_slots.release()

    def _wait_live_ack_turn(self,ticket,wait_started_ns:int|None=None):
        if ticket is None:return 0.0
        if wait_started_ns is None:
            wait_started_ns=time.monotonic_ns()
        with self._live_ack_condition:
            while ticket in self._live_ack_tickets and self._live_ack_tickets[0]!=ticket:
                self._live_ack_condition.wait()
        return max(0.0,(time.monotonic_ns()-wait_started_ns)/1_000_000)

    def _finish_live_ack_turn(self,ticket):
        if ticket is None:return
        with self._live_ack_condition:
            if ticket in self._live_ack_tickets:
                self._live_ack_tickets.remove(ticket)
            getattr(self,"_live_ticket_sequences",{}).pop(ticket,None)
            self._live_ack_condition.notify_all()

    def _dispatch_http_completion(self, completion:dict[str,Any])->int:
        """Settle live HTTP results in FIFO order without pinning an HTTP sender while it waits."""
        ticket=completion.get("ticket")
        current_position=None
        if ticket is not None:
            with self._live_ack_condition:
                if ticket in self._live_ack_tickets:
                    current_position=self._live_ack_tickets.index(ticket)
        response_context=completion.get("response_context")
        if not isinstance(response_context,dict):
            response_context={}
        response_position=response_context.get("ack_ticket_position")
        completion["ack_ticket_position_at_response"]=(response_position
            if isinstance(response_position,int) else current_position)
        completion["live_ack_ticket_depth_at_response"]=response_context.get("live_ack_ticket_depth")
        completion["active_ordered_ack_waiters_at_response"]=response_context.get("active_ordered_ack_waiters")
        completion["ordered_ack_wait_started_ns"]=time.monotonic_ns()
        blocked_on_order=(ticket is not None and current_position is not None and current_position>0)
        register_waiter=bool(blocked_on_order and completion.get("response_received")
            and completion.get("diagnostic_enabled"))
        completion["ordered_ack_waiter_registered"]=register_waiter
        if register_waiter:
            with self._activity_lock:
                self._active_ordered_ack_waiters+=1
        if blocked_on_order:
            try:
                # The claim semaphore bounds this executor's live work to one batch beyond the
                # configured sender count; an older slow response always has a worker available.
                self._live_settlement_executor.submit(self._settle_http_completion,completion)
            except Exception:
                # Shutdown races or executor submission faults must not strand a leased ticket.
                return self._settle_http_completion(completion)
            return 0
        return self._settle_http_completion(completion)

    def _settle_http_completion(self, completion:dict[str,Any])->int:
        ticket=completion.get("ticket")
        batch=completion["batch"]
        owner=completion["owner"]
        waiter_registered=bool(completion.get("ordered_ack_waiter_registered"))
        ordered_ack_wait_ms=0.0
        try:
            if ticket is not None:
                ordered_ack_wait_ms=self._wait_live_ack_turn(ticket,
                    completion.get("ordered_ack_wait_started_ns"))
            if waiter_registered:
                with self._activity_lock:
                    self._active_ordered_ack_waiters=max(0,self._active_ordered_ack_waiters-1)
                waiter_registered=False
            if completion.get("diagnostic_enabled") and completion.get("response_received"):
                order_turn_ns=time.monotonic_ns()
                order_context=self._activity_snapshot(ticket)
                order_context["ordered_ack_wait_ms"]=round(ordered_ack_wait_ms,3)
                order_context["ack_ticket_position_at_response"]=completion.get("ack_ticket_position_at_response")
                order_context["live_ack_ticket_depth_at_response"]=completion.get("live_ack_ticket_depth_at_response")
                order_context["active_ordered_ack_waiters_at_response"]=completion.get(
                    "active_ordered_ack_waiters_at_response")
                order_context["ordered_ack_wait_started_monotonic_ns"]=completion.get(
                    "ordered_ack_wait_started_ns")
                self._audit_batch_event("ordered_ack_turn_granted",batch,
                    batch_fingerprint=completion["batch_fingerprint"],lane=completion["lane"],
                    worker_id=owner,request_fingerprint=completion.get("request_fingerprint"),
                    monotonic_ns=order_turn_ns,duration_ms=ordered_ack_wait_ms,context=order_context)
            return self._apply_http_completion(completion,ordered_ack_wait_ms)
        except Exception as exc:
            self.metrics.increment("http_error")
            self.metrics.increment("retry",len(batch))
            for message_id,_payload in batch:
                try:
                    self.store.failed(message_id,type(exc).__name__,worker_id=owner)
                except Exception:
                    pass
            logging.error("gateway_batch_retry lane=%s category=%s",completion["lane"],type(exc).__name__)
            return 0
        finally:
            if waiter_registered:
                with self._activity_lock:
                    self._active_ordered_ack_waiters=max(0,self._active_ordered_ack_waiters-1)
            if ticket is not None:
                self._finish_live_ack_turn(ticket)
                self._live_ack_slots.release()

    def _apply_http_completion(self, completion:dict[str,Any], ordered_ack_wait_ms:float)->int:
        batch=completion["batch"]
        owner=completion["owner"]
        lane=completion["lane"]
        ticket=completion.get("ticket")
        failure_type=completion.get("failure_type")
        if self.secure_http and (failure_type is not None or
                                completion.get("response_status") in (500, 502, 503, 504)):
            with self._recovery_lock:
                self._retry_pending = True
        if failure_type is not None:
            category=str(completion.get("failure_category") or failure_type)
            if failure_type=="timeout":
                self.metrics.increment("http_error")
                self.metrics.increment("timeout")
                self.metrics.increment("retry",len(batch))
                for message_id,_payload in batch:
                    self.store.failed(message_id,"timeout",worker_id=owner,
                                      live_transport=self.secure_http and lane == "live")
                logging.warning("gateway_batch_retry lane=%s category=timeout batch_size=%d",lane,len(batch))
                return 0
            if failure_type=="http_status":
                status=int(completion.get("response_status") or 0)
                self.metrics.increment("http_error")
                permanent=status in (400,401,403,404,413,422) and not (self.secure_http and status in (401,403))
                for message_id,_payload in batch:
                    self.store.failed(message_id,category,permanent=permanent,worker_id=owner)
                self.metrics.increment("rejected" if permanent else "retry",len(batch))
                return 0
            self.metrics.increment("http_error")
            for message_id,_payload in batch:
                self.store.failed(message_id,category,worker_id=owner,
                                  live_transport=self.secure_http and lane == "live")
            self.metrics.increment("retry",len(batch))
            logging.error("gateway_batch_retry lane=%s category=%s",lane,category)
            return 0

        response_status=int(completion["response_status"])
        if response_status>=400:
            self.metrics.increment("http_error")
            permanent=response_status in (400,401,403,404,413,422) and not (self.secure_http and response_status in (401,403))
            category=f"http_{response_status}"
            for message_id,_payload in batch:
                self.store.failed(message_id,category,permanent=permanent,worker_id=owner)
            self.metrics.increment("rejected" if permanent else "retry",len(batch))
            logging.error("gateway_batch_failed lane=%s status=%s batch_size=%s",lane,response_status,len(batch))
            return 0

        response=completion["response"]
        body=response.json()
        perf=body.get("performance",{})
        if completion.get("diagnostic_enabled") and isinstance(perf,dict):
            remote_receive=perf.get("server_received_at_utc")
            duration_fields={
                "api_authentication_ms":"authentication_ms",
                "api_pool_acquisition_ms":"pool_acquisition_ms",
                "api_transaction_execution_ms":"transaction_execution_ms",
                "api_db_transaction_ms":"db_transaction_ms",
                "api_db_execute_ms":"db_execute_ms",
                "api_commit_ms":"commit_ms",
                "api_advisory_lock_wait_ms":"advisory_lock_wait_ms",
                "api_advisory_lock_query_ms":"advisory_lock_query_ms",
                "api_advisory_lock_round_trip_ms":"advisory_lock_round_trip_ms",
                "api_snapshot_lock_wait_ms":"snapshot_lock_wait_ms",
                "api_persistence_ms":"persistence_ms",
                "api_request_total_ms":"request_total_ms",
            }
            response_context=completion.get("response_context")
            api_context={"request_build_ms":round(completion["request_build_ms"],3)
                if completion.get("request_build_ms") is not None else None,
                **(response_context if isinstance(response_context,dict) else self._activity_snapshot(ticket))}
            api_events=[]
            if isinstance(remote_receive,str):
                api_events.append({"event":"server_receive_utc","remote_utc":remote_receive,
                    "context":api_context})
            for event,field in duration_fields.items():
                value=perf.get(field)
                if isinstance(value,(int,float)) and not isinstance(value,bool) \
                        and math.isfinite(float(value)) and value>=0:
                    api_events.append({"event":event,"duration_ms":float(value),"context":api_context})
            self._audit_batch_events(batch,batch_fingerprint=completion["batch_fingerprint"],lane=lane,
                worker_id=owner,request_fingerprint=completion.get("request_fingerprint"),events=api_events)
        if perf:
            self.metrics.observe("backend_ms",float(perf.get("persistence_ms",0)))
            self.metrics.observe("db_ms",float(perf.get("db_execute_ms",0)))
            self.metrics.observe("db_tx_ms",float(perf.get("db_transaction_ms",0)))
            self.metrics.observe("db_statements",float(perf.get("sql_statements",0)))
        self.metrics.observe("batch_size",len(batch))
        outcomes={str(item.get("message_id")):item for item in body.get("results",[])}
        acked=0
        for message_index,(message_id,queued_payload) in enumerate(batch):
            item=outcomes.get(message_id)
            if item and item.get("accepted") is True:
                if completion.get("diagnostic_enabled"):
                    ack_context={"batch_index":message_index,"batch_size":len(batch),
                        "worker_fingerprint":_synthetic_fingerprint(owner),
                        "ordered_ack_wait_ms":round(ordered_ack_wait_ms,3),
                        "request_build_ms":(round(completion["request_build_ms"],3)
                            if completion.get("request_build_ms") is not None else None),
                        **self._activity_snapshot(ticket)}
                    if completion.get("request_fingerprint"):
                        ack_context["request_fingerprint"]=completion["request_fingerprint"]
                    ack_succeeded=self.store.acknowledged(message_id,worker_id=owner,
                        duplicate=bool(item.get("duplicate")),batch_fingerprint=completion["batch_fingerprint"],
                        lane=lane,context=ack_context)
                else:
                    ack_succeeded=self.store.acknowledged(message_id,worker_id=owner,
                        duplicate=bool(item.get("duplicate")))
                if ack_succeeded:
                    acked+=1
                    self.metrics.increment("duplicate" if item.get("duplicate") else "inserted")
                    stamp=self.store._parse_stamp(queued_payload)
                    if stamp:
                        age_ms=max(0,(datetime.now(timezone.utc)-stamp).total_seconds()*1000)
                        self.metrics.observe("e2e_ms",age_ms)
                        self.metrics.observe("e2e_live_ms" if lane=="live" else "e2e_history_ms",age_ms)
                else:
                    self.metrics.increment("lease_lost")
            elif item and item.get("status")=="rejected":
                category=str(item.get("error_category") or item.get("status"))
                self.store.failed(message_id,category,permanent=True,worker_id=owner)
                self.metrics.increment("rejected")
            else:
                category=str((item or {}).get("error_category","missing_per_message_ack"))
                self.store.failed(message_id,category,worker_id=owner)
                self.metrics.increment("retry")
        self.metrics.increment("ack",acked)
        if self.secure_http and acked and acked == len(batch):
            # A positive per-message acknowledgement is stronger evidence than
            # a successful TCP handshake. Throttle recovery during flapping.
            with self._recovery_lock:
                now = time.monotonic()
                if self._retry_pending and now >= self._next_recovery:
                    self._next_recovery = now + 2
                    try:
                        released = self.store.expedite_recovered_http(self.batch_size)
                        if released:
                            logging.info("http_recovery_ready count=%d", released)
                        if not released and self.store.count() == 0:
                            self._retry_pending = False
                    except sqlite3.Error as exc:
                        logging.warning("http_recovery_deferred category=%s", type(exc).__name__)
        backend_processing_ms=response.headers.get("X-Backend-Processing-Ms")
        if backend_processing_ms:
            self.metrics.observe("backend_ms",float(backend_processing_ms))
        http_elapsed_ms=float(completion.get("http_elapsed_ms") or 0.0)
        logging.info("gateway_batch lane=%s sent=%d acked=%d inserted=%d duplicate=%d retry=%d rejected=%d http_ms=%.2f backend_ms=%.2f db_ms=%.2f db_tx_ms=%.2f db_statements=%s",
            lane,len(batch),acked,sum(x.get("status")=="inserted" for x in outcomes.values()),
            sum(bool(x.get("duplicate")) for x in outcomes.values()),
            sum(x.get("status")=="retry" for x in outcomes.values()),body.get("rejected_count",0),http_elapsed_ms,
            perf.get("persistence_ms",0),perf.get("db_execute_ms",0),perf.get("db_transaction_ms",0),perf.get("sql_statements","n/a"))
        return acked

    def heartbeat(self,metrics:dict[str,Any])->bool:
        if not all(self.identity.get(k) for k in ("tenant_id","factory_id","gateway_id")):return False
        body={**self.identity,"pending_count":metrics.get("pending",0),"live_pending":metrics.get("live_pending",0),
            "history_pending":metrics.get("history_pending",0),"error_queue":metrics.get("error_queue",0),
            "oldest_pending_age_seconds":metrics.get("oldest_pending_age_seconds",0),
            "newest_pending_age_seconds":metrics.get("newest_pending_age_seconds",0),
            "blocked_pending":metrics.get("blocked_pending",0)}
        try:
            self.metrics.increment("http_request")
            response=self.client.post(self.api_url+"/api/gateway/heartbeat",json=body,headers={"X-Gateway-Token":self.token})
            response.raise_for_status();return bool(response.json().get("accepted"))
        except httpx.TimeoutException:
            self.metrics.increment("http_error");self.metrics.increment("timeout");logging.warning("gateway_heartbeat_failed category=timeout");return False
        except httpx.HTTPStatusError as exc:
            self.metrics.increment("http_error")
            logging.warning("gateway_heartbeat_failed category=http_status status=%s",exc.response.status_code);return False
        except Exception as exc:
            self.metrics.increment("http_error")
            logging.warning("gateway_heartbeat_failed category=%s",type(exc).__name__);return False

    def send_lane_once(self,lane:str,worker_id:str|None=None)->int:
        """Attempt one batch; an out-of-order live result may settle asynchronously and return zero."""
        owner=worker_id or f"{self.worker_id}:{lane}:{uuid.uuid4().hex[:8]}"
        batch,ticket=self._claim_lane_batch(lane,self.batch_size,owner)
        if not batch:return 0
        diagnostic_enabled=bool(self.store.audit_enabled)
        batch_fingerprint=_batch_fingerprint([message_id for message_id,_payload in batch]) if diagnostic_enabled else None
        if diagnostic_enabled:
            with self._activity_lock:
                self._active_senders[lane]+=1
        request_fingerprint=None
        request_started_ns=None
        response_received_ns=None
        response_context=None
        request_build_ms=None
        completion_submitted=False
        request_start=time.perf_counter()

        def make_completion(**values):
            return {"batch":batch,"ticket":ticket,"owner":owner,"lane":lane,
                "diagnostic_enabled":diagnostic_enabled,"batch_fingerprint":batch_fingerprint,
                "request_fingerprint":request_fingerprint,"request_build_ms":request_build_ms,
                "response_context":response_context,**values}

        def dispatch(completion):
            nonlocal completion_submitted
            result=self._dispatch_http_completion(completion)
            if ticket is not None:
                completion_submitted=True
            return result

        try:
            self.metrics.increment("http_request")
            headers={"X-Gateway-Token":self.token}
            if self.run_id:
                headers["X-Benchmark-Run-Id"]=self.run_id
            if diagnostic_enabled:
                request_build_started_ns=time.monotonic_ns()
                request_fingerprint=_synthetic_fingerprint(
                    f"{batch_fingerprint}:{request_build_started_ns}:{uuid.uuid4().hex}")
                if self.run_id:
                    headers["X-Gateway-Diagnostic-Batch"]=batch_fingerprint
                    headers["X-Gateway-Diagnostic-Request"]=request_fingerprint
            request_body={"messages":[payload for _,payload in batch]}
            if diagnostic_enabled and hasattr(self.client,"build_request") and hasattr(self.client,"send"):
                request=self.client.build_request("POST",self.api_url+"/api/telemetry/ingest/batch",
                    json=request_body,headers=headers)
                request_build_complete_ns=time.monotonic_ns()
                request_build_ms=(request_build_complete_ns-request_build_started_ns)/1_000_000
                request.extensions["phase232_batch_fingerprint"]=batch_fingerprint
                request.extensions["phase232_request_fingerprint"]=request_fingerprint
                request_started_ns=time.monotonic_ns()
                request.extensions["phase232_transport_started_monotonic_ns"]=request_started_ns
                with self._activity_lock:
                    self._active_http_requests+=1
                http_request_start_context=self._activity_snapshot(ticket)
                http_request_start_context["request_build_ms"]=round(request_build_ms,3)
                try:
                    response=self.client.send(request)
                finally:
                    with self._activity_lock:
                        self._active_http_requests=max(0,self._active_http_requests-1)
            else:
                request_started_ns=time.monotonic_ns() if diagnostic_enabled else None
                if diagnostic_enabled:
                    with self._activity_lock:
                        self._active_http_requests+=1
                    http_request_start_context=self._activity_snapshot(ticket)
                try:
                    response=self.client.post(self.api_url+"/api/telemetry/ingest/batch",
                        json=request_body,headers=headers)
                finally:
                    if diagnostic_enabled:
                        with self._activity_lock:
                            self._active_http_requests=max(0,self._active_http_requests-1)
            response_received_ns=time.monotonic_ns() if diagnostic_enabled else None
            elapsed=(time.perf_counter()-request_start)*1000
            self.metrics.observe("http_ms",elapsed)
            if diagnostic_enabled:
                pool_wait=(self._take_pool_wait_result(request_fingerprint,response_received_ns)
                    if request_fingerprint else None)
                response_context=self._activity_snapshot(ticket)
                response_context["request_build_ms"]=(round(request_build_ms,3)
                    if request_build_ms is not None else None)
                if pool_wait:
                    pool_context={
                        "pool_wait_observed_queued_span_ms":pool_wait.get("pool_wait_observed_queued_span_ms"),
                        "pool_wait_upper_bound_ms":pool_wait.get("pool_wait_upper_bound_ms"),
                        "pool_wait_observation":pool_wait.get("observation"),
                        "pool_wait_sample_interval_ms":pool_wait.get("pool_wait_sample_interval_ms")}
                else:
                    pool_context={"pool_wait_observed_queued_span_ms":None,
                        "pool_wait_upper_bound_ms":None,"pool_wait_observation":"not_observed",
                        "pool_wait_sample_interval_ms":self._pool_sample_interval_ms}
                http_request_start_context.update(pool_context)
                response_context.update(pool_context)
                self._audit_batch_events(batch,batch_fingerprint=batch_fingerprint,lane=lane,
                    worker_id=owner,request_fingerprint=request_fingerprint,events=[
                        {"event":"http_request_started","monotonic_ns":request_started_ns,
                         "context":http_request_start_context},
                        {"event":"http_response_received","monotonic_ns":response_received_ns,
                         "context":{**response_context,"response_status":int(response.status_code)}},
                        {"event":"http_pool_acquisition_observation",
                         "monotonic_ns":request_started_ns,"context":response_context}])

            response_status=int(response.status_code)
            if lane == "live":
                self._last_live_rtt_seconds = elapsed / 1000 if 200 <= response_status < 300 else 0.0
            completion=make_completion(response_received=True,response_status=response_status,
                response=response,http_elapsed_ms=elapsed)
            return dispatch(completion)
        except httpx.TimeoutException:
            return dispatch(make_completion(failure_type="timeout",failure_category="timeout"))
        except httpx.HTTPStatusError as exc:
            status=int(exc.response.status_code)
            return dispatch(make_completion(failure_type="http_status",failure_category=f"http_{status}",
                response_status=status))
        except Exception as exc:
            return dispatch(make_completion(failure_type="exception",
                failure_category=type(exc).__name__))
        finally:
            if ticket is not None and not completion_submitted:
                # Even an unexpected interruption must not leave the FIFO queue or lease window stuck.
                self._settle_http_completion(make_completion(failure_type="exception",
                    failure_category="sender_interrupted"))
            if diagnostic_enabled:
                if request_fingerprint:
                    self._take_pool_wait_result(request_fingerprint,response_received_ns)
                with self._activity_lock:
                    self._active_senders[lane]=max(0,self._active_senders[lane]-1)

    def close(self):
        self._pool_monitor_stop.set()
        if self._pool_monitor_thread is not None:
            self._pool_monitor_thread.join(timeout=1.0)
        self._live_settlement_executor.shutdown(wait=True,cancel_futures=False)
        self.client.close()


def create_delivery(config: dict[str, Any], store: StoreAndForward, token: str | None = None, *, secure_http_context=None) -> DeliveryTransport:
    """Select exactly one explicitly configured transport; HTTP remains the safe default."""
    transport = config.get("transport", "http")
    if transport == "mqtt":
        return MqttDelivery(store, config)
    if transport != "http":
        raise ValueError("transport must be either 'http' or 'mqtt'")
    if not token:
        raise RuntimeError("HTTP transport requires a Gateway API token")
    timeout=float(config.get("http_timeout_seconds",8))
    return HttpDelivery(store,config["backend_url"],token,timeout=timeout,
        batch_size=int(config.get("batch_size",100)),max_concurrency=int(config.get("max_concurrency",2)),
        identity={key:str(config[key]) for key in ("tenant_id","factory_id","gateway_id")},
        connect_timeout=float(config.get("http_connect_timeout_seconds",min(timeout,5))),
        read_timeout=float(config.get("http_read_timeout_seconds",timeout)),
        write_timeout=float(config.get("http_write_timeout_seconds",timeout)),
        pool_timeout=float(config.get("http_pool_timeout_seconds",min(timeout,5))),
        max_connections=int(config.get("http_max_connections",int(config.get("max_concurrency",2))+2)),
        keepalive_connections=int(config.get("http_max_keepalive_connections",int(config.get("max_concurrency",2))+2)),
        run_id=config.get("benchmark_run_id"),
        live_sender_workers=int(config.get("live_sender_workers",1)),
        **({"secure_http_context":secure_http_context} if secure_http_context is not None else {}))

async def poll_opcua(config: dict[str, Any], store: StoreAndForward,
                     metrics: GatewayMetrics | None = None,
                     stop_event=None, *, configure_client=None, poll_complete=None) -> None:
    """Poll the configured reader until quiesced, then close the client with an explicit finite timeout."""
    import asyncio
    protocol = config.get("input_protocol", "opcua")
    if protocol != "opcua":
        from gateway.field_reader import Reader, validate
        validate(config, configure_client is not None)
    else:
        from asyncua import Client
    endpoint = config["endpoint"]
    tenant_id, factory_id, gateway_id = config["tenant_id"], config["factory_id"], config["gateway_id"]
    interval = float(config.get("poll_interval_seconds", 2))
    disconnect_timeout = float(config.get("opcua_disconnect_timeout_seconds", 5))
    reconnect_attempt = 0

    def stopping() -> bool:
        return stop_event is not None and stop_event.is_set()

    async def sleep_or_stop(seconds: float) -> None:
        if stop_event is None:
            await asyncio.sleep(seconds)
            return
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    while not stopping():
        client = (Client(url=endpoint, timeout=float(config.get("timeout_seconds", 5)))
                  if protocol == "opcua" else Reader(config))
        connected = False
        try:
            if configure_client is not None:
                await configure_client(client)
            await client.connect()
            connected = True
            reconnect_attempt = 0
            previous_poll_started = None
            if metrics: metrics.opcua_connected = True
            while not stopping():
                poll_started = time.perf_counter()
                poll_start_drift_ms = (max(0.0, (poll_started - previous_poll_started - interval) * 1000)
                                       if previous_poll_started is not None else 0.0)
                previous_poll_started = poll_started
                if poll_complete is not None:
                    poll_complete.clear()
                read_any = False
                for machine in config["machines"]:
                    machine_read_started = time.perf_counter()
                    if stopping(): break
                    values, source_ts, quality = {}, None, "GOOD"
                    for tag in machine["tags"]:
                        if stopping(): break
                        try:
                            if protocol != "opcua":
                                values[tag["name"]] = await asyncio.to_thread(client.read, tag)
                                read_any = True
                                continue
                            dv = await client.get_node(tag["node_id"]).read_data_value()
                            values[tag["name"]] = dv.Value.Value
                            read_any = True
                            if dv.SourceTimestamp:
                                stamp = dv.SourceTimestamp.astimezone(timezone.utc)
                                source_ts = max(source_ts, stamp) if source_ts else stamp
                            if not dv.StatusCode.is_good(): quality = "UNCERTAIN"
                        except asyncio.CancelledError:
                            raise
                        except (ConnectionError, asyncio.TimeoutError):
                            if metrics: metrics.increment("opcua_read_error")
                            raise
                        except Exception:
                            if metrics: metrics.increment("opcua_read_error")
                            quality = "BAD"
                    if values:
                        source_observation_monotonic_ns = time.monotonic_ns() if store.audit_enabled else None
                        source_observation_epoch_seconds = time.time() if store.audit_enabled else None
                        machine_read_ms = (time.perf_counter() - machine_read_started) * 1000
                        poll_elapsed_to_sample_ms = (time.perf_counter() - poll_started) * 1000
                        if values.get("sensor_quality") == "BAD": quality = "BAD"
                        elif values.get("sensor_quality") == "UNCERTAIN" and quality == "GOOD": quality = "UNCERTAIN"
                        sample = {"schema_version": 1, "message_id": str(uuid.uuid4()),
                            "tenant_id": tenant_id, "factory_id": factory_id, "gateway_id": gateway_id,
                            "machine_id": machine["machine_id"], "timestamp": (source_ts or datetime.now(timezone.utc)).isoformat(),
                            "gateway_received_at": datetime.now(timezone.utc).isoformat(),
                            "source": "simulation" if config.get("source") == "simulation" else "opcua",
                            "values": values, "quality": quality}
                        store.source_read(sample, config.get("e2e_live_manifest_path"),
                            observation_monotonic_ns=source_observation_monotonic_ns,
                            observation_epoch_seconds=source_observation_epoch_seconds)
                        store.audit_measurement("opcua_machine_read_ms", sample["message_id"], machine_read_ms)
                        store.audit_measurement("poll_start_drift_ms", sample["message_id"], poll_start_drift_ms)
                        store.audit_measurement("poll_elapsed_to_sample_ms", sample["message_id"], poll_elapsed_to_sample_ms)
                        store.enqueue(sample)
                        if metrics: metrics.increment("new"); metrics.mark_read()
                if poll_complete is not None:
                    poll_complete.set()
                if not read_any and not stopping():
                    raise ConnectionError("No OPC UA tags could be read")
                if metrics: metrics.observe("poll_ms", (time.perf_counter()-poll_started)*1000)
                if stopping(): break
                await sleep_or_stop(interval)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if poll_complete is not None:
                poll_complete.set()
            if stopping(): break
            if metrics: metrics.opcua_connected = False; metrics.increment("opcua_reconnect")
            reconnect_attempt += 1
            base = float(config.get("reconnect_delay_seconds", 1))
            delay = min(float(config.get("reconnect_max_seconds", 60)), base * (2 ** min(reconnect_attempt - 1, 8)))
            jittered = min(float(config.get("reconnect_max_seconds", 60)), delay * (0.8 + (uuid.uuid4().int % 4000) / 10000))
            print(f"{protocol if protocol != 'opcua' else 'OPC UA'} unavailable ({type(exc).__name__}); retry in {jittered:.1f}s")
            await sleep_or_stop(jittered)
        finally:
            if connected:
                try:
                    await asyncio.wait_for(client.disconnect(), timeout=disconnect_timeout)
                except asyncio.TimeoutError:
                    # Closing the socket is the bounded fallback; queued telemetry remains intact.
                    client.disconnect_socket()
                    if metrics: metrics.opcua_disconnect_fallback = True
                except asyncio.CancelledError:
                    client.disconnect_socket()
                    raise
                except Exception:
                    client.disconnect_socket()
                    if metrics: metrics.opcua_disconnect_fallback = True
            if metrics: metrics.opcua_connected = False


async def _coalesce_live_poll(poll_complete, interval: float) -> None:
    """Let one fast multi-machine scan share a request without waiting on a stalled PLC."""
    import asyncio
    if not poll_complete.is_set():
        try:
            await asyncio.wait_for(poll_complete.wait(), timeout=min(.1, interval))
        except asyncio.TimeoutError:
            pass


def run_http_gateway(config_path: str, *, stop_requested: Callable[[], bool] | None = None,
                     config_override=None, gateway_token=None, secure_http_context=None, configure_client=None,
                     exclusive_queue_recovery: bool = False) -> None:
    import asyncio, sys
    logging.basicConfig(level=getattr(logging,str(os.getenv("GATEWAY_LOG_LEVEL","INFO")).upper(),logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",stream=sys.stdout,force=True)
    config=(json.loads(Path(config_path).read_text(encoding="utf-8")) if config_override is None else config_override)
    transport=config.get("transport","http")
    if config.get("input_protocol", "opcua") != "opcua":
        from gateway.field_reader import validate
        validate(config, secure_http_context is not None or configure_client is not None)
    if secure_http_context is not None or configure_client is not None:
        if (transport != "http" or secure_http_context is None or configure_client is None
                or not gateway_token or not config["backend_url"].startswith("https://")):
            raise ValueError("Secure runtime requires HTTPS, secured OPC UA and explicit credentials")
    if transport not in {"http", "mqtt"}:
        raise ValueError("transport must be either 'http' or 'mqtt'")
    progress=ShutdownProgress(config.get("shutdown_status_path"))
    token=gateway_token if gateway_token is not None else os.getenv("GATEWAY_TOKEN")
    if transport == "http" and not token:
        if os.getenv("APP_ENV","local").lower() not in {"local","demo","test"}:
            raise RuntimeError("GATEWAY_TOKEN is required outside local/demo/test mode")
        token="demo-gateway-token"
    audit_enabled = bool(config.get("e2e_audit_enabled", False))
    synthetic_stage_diagnostics = config.get("synthetic_mqtt_stage_diagnostics", False)
    if type(synthetic_stage_diagnostics) is not bool:
        raise ValueError("synthetic MQTT stage diagnostic flag must be boolean")
    if synthetic_stage_diagnostics and (
            not audit_enabled or transport != "mqtt" or os.getenv("APP_ENV", "local").lower() != "cloud_test"):
        raise RuntimeError("synthetic MQTT stage diagnostics are restricted to audited cloud tests")
    store=StoreAndForward(config.get("sqlite_path","gateway-data/gateway.sqlite3"),
        audit_enabled=audit_enabled,
        synthetic_stage_diagnostics=synthetic_stage_diagnostics)
    if exclusive_queue_recovery:
        logging.info("gateway_recovered_abandoned_queue_rows count=%s",store.recover_exclusive_runtime())
    stats=GatewayMetrics()
    delivery=create_delivery(config, store, token, **({"secure_http_context":secure_http_context}
        if secure_http_context is not None else {}))
    logging.info("gateway_start transport=%s tenant=%s factory=%s gateway=%s poll_interval_s=%s batch_size=%s concurrency=%s queue=%s",
        transport,config.get("tenant_id","n/a"),config.get("factory_id","n/a"),config.get("gateway_id","n/a"),
        config.get("poll_interval_seconds",2),config.get("batch_size",100),getattr(delivery,"max_concurrency",1),store.metrics())

    async def run():
        import signal
        stop_event=asyncio.Event();collector_stopped=asyncio.Event()
        sender_tasks=[];background_tasks=[];heartbeat_task=None;report_task=None
        mqtt_scheduler={"loop_iterations":0,"send_calls":0,"in_send_call":False,
            "last_send_duration_ms":None,"last_send_exception_class":None,
            "zero_ack_returns":0,"acknowledged_messages":0}
        mqtt_sender_lifecycle={"healthy":True,"successful_send_calls":0,
            "last_ack_count":0,"last_success_monotonic":None,
            "consecutive_recoverable_failures":0,"last_exception_class":None,
            "fatal_exception_class":None,"last_failure":None}
        shutdown_reason={"value":"normal_exit"};shutdown_started={"at":None}
        drain_timeout=float(config.get("shutdown_drain_timeout_seconds",20))
        collector_timeout=float(config.get("shutdown_collector_timeout_seconds",12))
        disconnect_timeout=float(config.get("opcua_disconnect_timeout_seconds",5))
        ua_request_timeout=float(config.get("timeout_seconds",5))
        if not 0.1 <= disconnect_timeout <= 30:
            raise ValueError("opcua_disconnect_timeout_seconds must be between 0.1 and 30")
        if collector_timeout < ua_request_timeout + disconnect_timeout + 1:
            raise ValueError("shutdown_collector_timeout_seconds must cover one OPC UA request and disconnect")
        if not 0 <= drain_timeout <= 300:
            raise ValueError("shutdown_drain_timeout_seconds must be between 0 and 300")
        if not 1 <= collector_timeout <= 60:
            raise ValueError("shutdown_collector_timeout_seconds must be between 1 and 60")
        def request_stop(sig=None):
            if shutdown_started["at"] is None:
                shutdown_started["at"]=time.monotonic()
            if sig is not None:
                shutdown_reason["value"]=f"signal_{sig.name.lower()}"
                progress.update(shutdown_reason=shutdown_reason["value"])
                progress.complete("signal_received")
            stop_event.set()
        async def sleep_or_stop(seconds:float):
            try:await asyncio.wait_for(stop_event.wait(),timeout=seconds)
            except asyncio.TimeoutError:pass
        loop=asyncio.get_running_loop()
        async def external_stop_probe():
            # Optional process-local lifecycle adapter for packaged launchers.
            # Default CLI/service behavior is unchanged when no callback is supplied.
            while not stop_event.is_set():
                if stop_requested is not None and stop_requested():
                    shutdown_reason["value"]="external_stop"
                    progress.update(shutdown_reason="external_stop")
                    request_stop()
                    return
                await sleep_or_stop(0.25)
        async def event_loop_schedule_probe():
            interval=0.1
            target=loop.time()+interval
            maximum=0.0
            samples=0
            while not stop_event.is_set():
                await asyncio.sleep(max(0.0,target-loop.time()))
                observed=loop.time()
                lag_ms=max(0.0,(observed-target)*1000)
                maximum=max(maximum,lag_ms)
                samples+=1
                delivery.set_event_loop_probe(last_lag_ms=round(lag_ms,3),
                    max_lag_ms=round(maximum,3),samples=samples)
                target+=interval
                if target<=observed:
                    target=observed+interval
        for sig in (signal.SIGINT,signal.SIGTERM):
            try:loop.add_signal_handler(sig,request_stop,sig)
            except (NotImplementedError,RuntimeError):
                try:signal.signal(sig,lambda *_args,sig=sig:loop.call_soon_threadsafe(request_stop,sig))
                except (ValueError,AttributeError):pass
        async def send_one(lane:str,worker_id:str)->int:
            try:return await asyncio.to_thread(delivery.send_lane_once,lane,worker_id)
            except asyncio.CancelledError:raise
            except Exception as exc:
                logging.error("gateway_sender_failed lane=%s category=%s",lane,type(exc).__name__)
                return 0
        poll_complete = asyncio.Event()
        poll_complete.set()
        async def sender(lane:str):
            worker_id=f"{delivery.worker_id}:{lane}:{uuid.uuid4().hex[:8]}"
            interval=float(config.get("live_flush_interval_seconds",.25) if lane=="live" else config.get("flush_interval_seconds",1))
            while True:
                if stop_event.is_set() and collector_stopped.is_set():
                    if store.count()==0 or time.monotonic()>=drain_deadline["at"]:
                        return
                if lane == "live" and not stop_event.is_set():
                    await _coalesce_live_poll(poll_complete, interval)
                    if await asyncio.to_thread(delivery.should_group_live_scan,
                            float(config.get("poll_interval_seconds", 2)), len(config["machines"])):
                        await sleep_or_stop(min(.05, interval))
                        continue
                sent=await send_one(lane,worker_id)
                if stop_event.is_set():
                    # Stop after the collector is quiescent only when the real durable queue is
                    # empty or the configured bounded drain window expires. Never fake an ACK.
                    await asyncio.sleep(min(.25,interval) if sent else min(.5,max(.05,interval)))
                else:
                    if sent and lane == "live":
                        # Check for work accumulated during HTTP latency immediately.
                        await asyncio.sleep(0)
                    else:
                        await sleep_or_stop(min(.05,interval) if sent else interval)
        async def heartbeat_loop():
            interval=max(5.0,float(config.get("heartbeat_interval_seconds",30)))
            while not stop_event.is_set():
                await sleep_or_stop(interval)
                if not stop_event.is_set():await asyncio.to_thread(delivery.heartbeat,store.metrics())
        async def report_loop():
            interval=max(5.0,float(config.get("metrics_interval_seconds",10)))
            async def emit_snapshot():
                snapshot=stats.snapshot(store,float(config.get("poll_interval_seconds",2)),bool(stats.opcua_connected))
                if transport=="mqtt":
                    task_health=[]
                    for task in sender_tasks:
                        error_class=None
                        if task.done() and not task.cancelled():
                            try:
                                error=task.exception()
                                error_class=type(error).__name__ if error is not None else None
                            except Exception as exc:
                                error_class=type(exc).__name__
                        task_health.append({"name":task.get_name(),"done":task.done(),
                            "cancelled":task.cancelled(),"exception_class":error_class})
                    snapshot["sampled_unix_seconds"]=round(time.time(),3)
                    snapshot["mqtt_delivery"]=delivery.metrics_snapshot()
                    snapshot["mqtt_scheduler"]={**mqtt_scheduler,
                        "sender_tasks":task_health,
                        "sender_task_count":len(sender_tasks),
                        "sender_lifecycle":{**{key:value for key,value in mqtt_sender_lifecycle.items()
                            if key not in {"last_success_monotonic", "last_progress_monotonic"}},
                            "seconds_since_last_success":(round(time.monotonic()-mqtt_sender_lifecycle["last_success_monotonic"],3)
                                if mqtt_sender_lifecycle.get("last_success_monotonic") is not None else None)}}
                if transport=="http":
                    # HTTP delivery owns durable acknowledgement counters; the collector
                    # stats must not be mistaken for sender acknowledgements.
                    snapshot["http_delivery_totals"]=delivery.metrics.totals_snapshot()
                logging.info("gateway_metrics %s",json.dumps(snapshot,sort_keys=True,separators=(",",":")))

            if transport=="mqtt":
                # Publish the first sender sample as soon as a real broker connection is
                # available. Waiting a full metrics interval can leave the first readiness
                # observations unverified for the entire fixed 20-second gate.
                while not stop_event.is_set():
                    try:
                        transport_state=delivery.metrics_snapshot()
                    except Exception:
                        transport_state={}
                    if (transport_state.get("transport_ready") is True
                            and transport_state.get("network_loop_alive") is True):
                        await emit_snapshot()
                        break
                    await sleep_or_stop(min(0.1,interval))
            while not stop_event.is_set():
                await sleep_or_stop(interval)
                if not stop_event.is_set():
                    await emit_snapshot()
        def mqtt_drain_complete():
            return collector_stopped.is_set() and (store.count()==0
                or time.monotonic()>=drain_deadline["at"])
        def mqtt_sender_fatal(evidence):
            shutdown_reason["value"]="mqtt_sender_fatal"
            if shutdown_started["at"] is None:
                shutdown_started["at"]=time.monotonic()
            progress.update(shutdown_reason="mqtt_sender_fatal",
                mqtt_sender_healthy=False,
                mqtt_sender_fatal_exception_class=evidence.get("exception_class"))
            stop_event.set()
        async def mqtt_sender():
            await _run_mqtt_sender_loop(delivery, stop_event, mqtt_scheduler,
                mqtt_sender_lifecycle, interval=float(config.get("flush_interval_seconds",.25)),
                drain_complete=mqtt_drain_complete, on_fatal=mqtt_sender_fatal)
        drain_deadline={"at":float("inf")}
        collector=asyncio.create_task(poll_opcua(config,store,stats,stop_event,
            poll_complete=poll_complete if transport=="http" and len(config["machines"])>1 else None,
            **({"configure_client":configure_client}
            if configure_client is not None else {})),name="opcua-collector")
        if transport=="mqtt":
            sender_tasks.append(asyncio.create_task(mqtt_sender(),name="mqtt-sender"))
        else:
            live_workers=max(1,min(delivery.max_concurrency-1,int(config.get("live_sender_workers",1))))
            history_workers=max(1,delivery.max_concurrency-live_workers)
            sender_tasks.extend(asyncio.create_task(sender("live"),name=f"live-telemetry-sender-{i}") for i in range(live_workers))
            sender_tasks.extend(asyncio.create_task(sender("history"),name=f"history-batch-sender-{i}") for i in range(history_workers))
        heartbeat_task=asyncio.create_task(heartbeat_loop(),name="gateway-heartbeat")
        report_task=asyncio.create_task(report_loop(),name="gateway-metrics")
        background_tasks.extend((heartbeat_task,report_task))
        if stop_requested is not None:
            background_tasks.append(asyncio.create_task(external_stop_probe(), name="external-stop-probe"))
        if transport=="http" and store.audit_enabled and getattr(delivery,"run_id",None):
            background_tasks.append(asyncio.create_task(event_loop_schedule_probe(),
                name="gateway-event-loop-schedule-probe"))
        try:
            await stop_event.wait()
        finally:
            request_stop()
            progress.begin("main_coroutine_finished")
            # Signal the poller cooperatively; it finishes the current bounded UA read and
            # performs a separately timed disconnect instead of being cancelled inside __aexit__.
            progress.begin("collector_stopped")
            progress.begin("opcua_disconnected")
            try:
                await asyncio.wait_for(asyncio.shield(collector), timeout=collector_timeout)
            except asyncio.TimeoutError:
                # Bounded fallback: cancel only after the cooperative stop deadline expires.
                collector.cancel()
                await asyncio.gather(collector,return_exceptions=True)
            collector_stopped.set()
            progress.complete("collector_stopped")
            progress.complete("opcua_disconnected")
            # This checkpoint distinguishes the live-sampling queue from the later
            # graceful-drain/final queue. Diagnostic failures must never alter shutdown.
            try:
                queue_after_source_stop = store.diagnostic_snapshot()
            except Exception:
                queue_after_source_stop = None
            try:
                progress.update(opcua_disconnect_fallback=bool(stats.opcua_disconnect_fallback),
                    queue_after_source_stop=queue_after_source_stop)
            except Exception:
                pass
            sender_after_source_stop = None
            if transport == "mqtt":
                try:
                    transport_metrics = delivery.metrics_snapshot()
                except Exception:
                    transport_metrics = None
                try:
                    lifecycle_snapshot = {**{key:value for key,value in mqtt_sender_lifecycle.items()
                        if key not in {"last_success_monotonic", "last_progress_monotonic"}},
                        "seconds_since_last_success":(round(time.monotonic()-mqtt_sender_lifecycle["last_success_monotonic"],3)
                            if mqtt_sender_lifecycle.get("last_success_monotonic") is not None else None)}
                except Exception:
                    lifecycle_snapshot = None
                sender_after_source_stop = {
                    "mqtt_transport_metrics": transport_metrics,
                    "mqtt_sender_lifecycle": lifecycle_snapshot,
                    "mqtt_sender_healthy": (mqtt_sender_lifecycle.get("healthy")
                        if isinstance(mqtt_sender_lifecycle.get("healthy"), bool) else None),
                    "mqtt_sender_fatal_exception_class": mqtt_sender_lifecycle.get("fatal_exception_class"),
                }
            try:
                progress.update(sender_after_source_stop=sender_after_source_stop)
            except Exception:
                pass

            drain_started=time.monotonic()
            queue_start=store.count()
            store.prepare_shutdown_drain()
            drain_deadline["at"]=drain_started+drain_timeout
            progress.update(queue_start=queue_start)
            progress.begin("drain_started")
            progress.complete("drain_started")
            sender_future=asyncio.gather(*sender_tasks,return_exceptions=True)
            background_future=asyncio.gather(*background_tasks,return_exceptions=True)
            progress.begin("drain_finished")
            progress.begin("sender_workers_stopped")
            progress.begin("heartbeat_stopped")
            await sender_future
            # If workers stop early with durable rows still pending, preserve the full configured
            # drain window before declaring failure; this is bounded by drain_deadline.
            if store.count() and time.monotonic() < drain_deadline["at"]:
                await asyncio.sleep(drain_deadline["at"] - time.monotonic())
            progress.complete("drain_finished")
            progress.complete("sender_workers_stopped")
            await background_future
            progress.complete("heartbeat_stopped")

            shutdown_duration=time.monotonic()-(shutdown_started["at"] or time.monotonic())
            queue=store.metrics()
            try:
                queue_after_drain = store.diagnostic_snapshot()
            except Exception:
                queue_after_drain = None
            drain_duration=time.monotonic()-drain_started
            sender_totals=delivery.metrics.totals_snapshot() if transport!="mqtt" else {}
            mqtt_metrics=delivery.metrics_snapshot() if transport=="mqtt" else None
            status={"shutdown_reason":shutdown_reason["value"],"shutdown_duration_seconds":round(shutdown_duration,3),
                "queue_drain_duration_seconds":round(drain_duration,3),"queue_start":queue_start,
                "queue_after_drain":queue_after_drain,
                "queue_end":queue["pending"],"in_flight_end":queue["in_flight"],
                "error_queue_end":queue["error_queue"],"blocked_end":queue["blocked_pending"],
                "sender_http_requests":sender_totals.get("http_request",0),
                "sender_http_errors":sender_totals.get("http_error",0),
                "sender_retry_count":sender_totals.get("retry",0),
                "sender_timeouts":sender_totals.get("timeout",0),
                "sender_rejected":sender_totals.get("rejected",0),
                "sender_acknowledged":sender_totals.get("ack",0),
                "sender_inserted":sender_totals.get("inserted",0),
                "sender_idempotent_duplicates":sender_totals.get("duplicate",0),
                "mqtt_transport_metrics":mqtt_metrics,
                "mqtt_sender_lifecycle":{**{key:value for key,value in mqtt_sender_lifecycle.items()
                    if key not in {"last_success_monotonic", "last_progress_monotonic"}},
                    "seconds_since_last_success":(round(time.monotonic()-mqtt_sender_lifecycle["last_success_monotonic"],3)
                        if mqtt_sender_lifecycle.get("last_success_monotonic") is not None else None)},
                "mqtt_sender_healthy":mqtt_sender_lifecycle["healthy"],
                "mqtt_sender_fatal_exception_class":mqtt_sender_lifecycle["fatal_exception_class"],
                "drain_timed_out":bool(queue["pending"] and time.monotonic()>=drain_deadline["at"])}
            progress.update(**status)
            logging.info("gateway_shutdown reason=%s shutdown_duration_s=%.3f queue_drain_duration_s=%.3f queue_start=%d queue_end=%d in_flight=%d error_queue=%d blocked=%d drain_timed_out=%s",
                status["shutdown_reason"],status["shutdown_duration_seconds"],status["queue_drain_duration_seconds"],
                status["queue_start"],queue["pending"],queue["in_flight"],queue["error_queue"],queue["blocked_pending"],status["drain_timed_out"])
            try:
                progress.begin("http_client_closed")
                if hasattr(delivery,"close"):
                    delivery.close()
                progress.complete("http_client_closed")
            finally:
                progress.begin("sqlite_closed")
                store.close()
                progress.complete("sqlite_closed")
            progress.update(shutdown_duration_seconds=round(time.monotonic()-(shutdown_started["at"] or time.monotonic()),3))
            progress.complete("main_coroutine_finished")
    async def run_managed():
        try:
            await run()
        finally:
            # asyncio.run begins async-generator/task cleanup after this wrapper returns.
            progress.begin("asyncio_run_shutdown_started")

    asyncio.run(run_managed())
    # asyncio.run returns only after async generators and the default executor have shut down.
    progress.complete("asyncio_run_shutdown_started")
    progress.complete("default_executor_shutdown")


if __name__ == "__main__":
    import argparse
    p=argparse.ArgumentParser(description="OPC UA Factory Gateway (read-only)")
    p.add_argument("--config", default="gateway/config.json"); args=p.parse_args()
    run_http_gateway(args.config)
