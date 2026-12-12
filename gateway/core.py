"""OPC UA polling plus durable SQLite store-and-forward delivery."""
from __future__ import annotations
import json, os, re, sqlite3, sys, time, uuid, threading, statistics, logging, math, hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol
import httpx

# Direct script execution sets sys.path[0] to ``gateway/`` rather than the repository root.
# Add the project root before importing package modules so every launcher uses the same path.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from gateway.shutdown_progress import ShutdownProgress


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
    def __init__(self, path: str = "gateway.sqlite3", audit_enabled: bool = False):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self.audit_enabled = audit_enabled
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
        if self.audit_enabled:
            self.db.execute("""CREATE TABLE IF NOT EXISTS gateway_audit (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event TEXT NOT NULL,
                message_id TEXT NOT NULL,
                recorded_at REAL NOT NULL,
                monotonic_ns INTEGER
            )""")
            audit_columns = {row[1] for row in self.db.execute("PRAGMA table_info(gateway_audit)")}
            if "monotonic_ns" not in audit_columns:
                self.db.execute("ALTER TABLE gateway_audit ADD COLUMN monotonic_ns INTEGER")
            if "duration_ms" not in audit_columns:
                self.db.execute("ALTER TABLE gateway_audit ADD COLUMN duration_ms REAL")
            if "remote_utc" not in audit_columns:
                self.db.execute("ALTER TABLE gateway_audit ADD COLUMN remote_utc TEXT")
        self.db.commit()

    def _audit_locked(self, event: str, message_id: str, monotonic_ns: int | None = None,
                      duration_ms: float | None = None, remote_utc: str | None = None) -> None:
        if self.audit_enabled:
            self.db.execute("INSERT INTO gateway_audit(event,message_id,recorded_at,monotonic_ns,duration_ms,remote_utc) VALUES(?,?,?,?,?,?)",
                            (event, message_id, time.time(), monotonic_ns if monotonic_ns is not None else time.monotonic_ns(),
                             duration_ms, remote_utc))

    def source_read(self, payload: dict[str, Any], manifest_path: str | None = None) -> None:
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
            self._audit_locked("source_sample_utc", message_id,
                               remote_utc=source_stamp.isoformat() if source_stamp else None)
            self._audit_locked("source_read", message_id)
            self._audit_locked("gateway_received", message_id)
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
        message_id = str(payload.get("message_id") or uuid.uuid4())
        payload["message_id"] = message_id
        now = datetime.now(timezone.utc); stamp = self._parse_stamp(payload)
        lane = "live" if stamp and (now - stamp).total_seconds() <= live_window_seconds else "history"
        with self.lock:
            if self.db.execute("SELECT 1 FROM outbound WHERE message_id=?",(message_id,)).fetchone():
                self._audit_locked("duplicate_enqueue", message_id)
                self.db.commit()
                return message_id
            # Recent samples remain live until acknowledged. A newer sample must never demote
            # an older unacknowledged event: live delivery is FIFO and history has its own worker.
            self.db.execute("INSERT OR IGNORE INTO outbound(message_id,payload,created_at,lane) VALUES(?,?,?,?)",
                (message_id,json.dumps(payload,allow_nan=False),now.isoformat(),lane))
            if self.db.execute("SELECT changes()").fetchone()[0] == 1:
                self._audit_locked("generated", message_id)
                self._audit_locked("lane_assigned_live" if lane == "live" else "lane_assigned_history", message_id)
            self.db.commit()
            if self.audit_enabled:
                self._audit_locked("durable_enqueue_commit", message_id)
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

    def claim(self, lane: str, limit: int, worker_id: str, lease_seconds: float = 45) -> list[tuple[str, dict[str, Any]]]:
        if lane not in {"live","history"}: raise ValueError("Unknown outbound lane")
        self.refresh_lanes()
        now=time.time()
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                rows=self.db.execute("SELECT message_id,payload FROM outbound WHERE lane=? AND error_blocked=0 AND retry_after<=? AND (lease_owner IS NULL OR lease_until<=?) ORDER BY created_at,message_id LIMIT ?",(lane,now,now,limit)).fetchall()
                claimed=[]
                for mid,raw in rows:
                    cur=self.db.execute("UPDATE outbound SET lease_owner=?,lease_until=? WHERE message_id=? AND (lease_owner IS NULL OR lease_until<=?)",(worker_id,now+lease_seconds,mid,now))
                    if cur.rowcount==1:
                        claimed.append((mid,json.loads(raw)))
                        self._audit_locked("eligible", mid)
                        self._audit_locked("claimed", mid)
                        self._audit_locked(f"lane_claimed_{lane}", mid)
                self.db.commit(); return claimed
            except Exception:
                self.db.rollback(); raise

    def acknowledged_batch(self, acknowledgements: list[tuple[str, dict[str, Any]]],
                           worker_id: str) -> set[str]:
        """Durably delete individually validated ACKs with two commits per batch, not per ID."""
        deleted: set[str] = set()
        with self.lock:
            for message_id, evidence in acknowledgements:
                cursor = self.db.execute(
                    "DELETE FROM outbound WHERE message_id=? AND lease_owner=?",
                    (message_id, worker_id))
                if cursor.rowcount != 1:
                    continue
                if self.audit_enabled:
                    self._audit_locked("mqtt_database_commit_confirmed", message_id,
                        remote_utc=evidence.get("committed_at"))
                    self._audit_locked("mqtt_application_ack_received", message_id,
                        monotonic_ns=evidence.get("application_ack_received_monotonic_ns"),
                        duration_ms=evidence.get("application_ack_latency_ms"))
                    self._audit_locked("valid_ack_received", message_id)
                    self._audit_locked("duplicate_ack" if evidence.get("duplicate") else "acknowledged", message_id)
                deleted.add(message_id)
            # This commit is the durable application-ACK decision and queue deletion.
            self.db.commit()
            if deleted and self.audit_enabled:
                try:
                    for message_id in deleted:
                        self._audit_locked("sqlite_ack_commit_complete", message_id)
                    self.db.commit()
                except sqlite3.Error as audit_exc:
                    # The ACK/deletion transaction above is already durable. A secondary
                    # diagnostic-audit failure must not turn it into a retry or lose its count.
                    self.db.rollback()
                    evidence = _mqtt_failure_evidence(audit_exc, component="gateway",
                        operation="ack_completion_audit", stage="sqlite_ack_completion_audit",
                        primary=False)
                    logging.error("gateway_mqtt_failure %s", json.dumps(evidence,
                        sort_keys=True, separators=(",", ":")))
        return deleted

    def acknowledged(self, message_id: str, worker_id: str | None = None, duplicate: bool = False) -> bool:
        with self.lock:
            if worker_id:
                cursor=self.db.execute("DELETE FROM outbound WHERE message_id=? AND lease_owner=?",(message_id,worker_id))
            else:
                cursor=self.db.execute("DELETE FROM outbound WHERE message_id=?",(message_id,))
            if cursor.rowcount == 1:
                self._audit_locked("valid_ack_received", message_id)
                self._audit_locked("duplicate_ack" if duplicate else "acknowledged", message_id)
            self.db.commit()
            if cursor.rowcount == 1 and self.audit_enabled:
                self._audit_locked("sqlite_ack_commit_complete", message_id)
                self.db.commit()
            return cursor.rowcount==1

    def failed(self, message_id: str, error: str, permanent: bool = False, worker_id: str | None = None, **_legacy) -> None:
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
                self.db.execute("UPDATE outbound SET attempts=?,last_error=?,retry_after=?,last_attempt_at=?,lease_owner=NULL,lease_until=NULL WHERE message_id=?",
                    (attempts,error[:500],time.time()+delay,time.time(),message_id))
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
        self.metrics = {"published": 0, "broker_puback": 0, "application_ack": 0,
                        "application_ack_duplicate": 0, "application_ack_timeout": 0,
                        "publish_error": 0, "inflight_max_observed": 0,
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

    def _on_connect(self, client, _userdata, _flags, reason_code, _properties):
        if reason_code != 0:
            self._connected.clear()
            return
        self._connected.clear()
        result, mid = client.subscribe(self.ack_topic, qos=1)
        if result == 0: self._subscribe_mid = mid

    def _on_subscribe(self, _client, _userdata, mid, reason_codes, _properties):
        if mid == getattr(self, "_subscribe_mid", None) and reason_codes and all(code < 0x80 for code in reason_codes):
            self._connected.set()

    def _on_disconnect(self, _client, _userdata, _disconnect_flags, _reason_code, _properties):
        self._connected.clear()
        with self._condition:
            self._condition.notify_all()

    def _on_message(self, _client, _userdata, message):
        from mqtt_protocol import parse_topic, validate_application_ack
        try:
            if message.retain or message.qos != 1 or message.topic != self.ack_topic:
                return
            if len(message.payload) > 8192:
                return
            ack = json.loads(message.payload)
            identity = parse_topic(message.topic, "ingestion-ack")
            if identity != self.identity or not isinstance(ack, dict):
                return
            message_id, batch_id = ack.get("message_id"), ack.get("batch_id")
            with self._condition:
                active = self._active.get(message_id)
                if not active or active["batch_id"] != batch_id:
                    return
                verified = validate_application_ack(ack, secret=self.ack_secret, identity=self.identity,
                    message_id=message_id, batch_id=batch_id)
                active["ack"] = verified
                ack_received_at = time.monotonic()
                active["application_ack_received_monotonic"] = ack_received_at
                self._condition.notify_all()
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            return

    def _claim_fair(self, owner: str):
        cap = self.max_inflight
        if cap == 1:
            first, second = ("live", "history") if getattr(self, "_next_single_lane", "live") == "live" else ("history", "live")
            self._next_single_lane = second
            claimed = self.store.claim(first, 1, owner, self.lease_seconds)
            return claimed or self.store.claim(second, 1, owner, self.lease_seconds)
        live = self.store.claim("live", max(1, cap // 2), owner, self.lease_seconds)
        history = self.store.claim("history", max(1, cap - len(live)), owner, self.lease_seconds)
        claimed_live = self.store.claim("live", max(0, cap - len(live) - len(history)), owner, self.lease_seconds) if len(live) + len(history) < cap else []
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
        now = time.monotonic()
        with self._condition:
            for message_id, _payload in batch:
                self._active[message_id] = {"batch_id": batch_id, "ack": None, "worker_id": owner,
                                            "published_at": now, "puback": False}
            self.metrics["inflight_max_observed"] = max(self.metrics["inflight_max_observed"], len(batch))
        published = []
        stage = "publish_audit"
        try:
            if self.store.audit_enabled:
                with self.store.lock:
                    for message_id, _payload in batch:
                        self.store._audit_locked("mqtt_publish_started", message_id)
                    self.store.db.commit()
            for message_id, payload in batch:
                stage = "telemetry_envelope_encode"
                envelope = telemetry_envelope(payload, batch_id)
                serialized = json.dumps(envelope, separators=(",", ":"), allow_nan=False)
                published_at = time.monotonic()
                stage = "mqtt_publish"
                try:
                    info = self.client.publish(self.telemetry_topic, serialized, qos=1, retain=False)
                except (OSError, TimeoutError, ConnectionError) as publish_exc:
                    # Paho can raise on connection/queue state as well as return a nonzero rc.
                    # Keep only the exception type; never serialize its text.
                    raise MqttPublishFailure(None, None, type(publish_exc).__name__, True) from publish_exc
                return_code = int(info.rc)
                if return_code != 0:
                    symbol, recoverable = _paho_result_details(return_code)
                    raise MqttPublishFailure(return_code, symbol, "PahoReturnCode", recoverable)
                with self._condition:
                    if message_id in self._active:
                        self._active[message_id]["published_at"] = published_at
                published.append((message_id, info, published_at))
                self.metrics["published"] += 1
            # PUBACK is tracked as transport evidence only. It never authorizes SQLite deletion.
            stage = "puback_wait"
            puback_deadline = time.monotonic() + self.puback_timeout
            puback_audit_events = []
            for message_id, info, started in published:
                remaining = max(0.0, puback_deadline - time.monotonic())
                try:
                    info.wait_for_publish(timeout=remaining)
                except (ValueError, RuntimeError):
                    pass
                if info.is_published():
                    with self._condition:
                        active = self._active.get(message_id)
                        if active and active["batch_id"] == batch_id:
                            active["puback"] = True
                    latency_ms = max(0.0, (time.monotonic()-started)*1000)
                    self.metrics["broker_puback"] += 1
                    self._record_sample("transport_latency_ms", latency_ms)
                    if self.store.audit_enabled:
                        puback_audit_events.append((message_id, latency_ms))
            if puback_audit_events:
                stage = "puback_audit"
                with self.store.lock:
                    for message_id, latency_ms in puback_audit_events:
                        self.store._audit_locked("mqtt_broker_puback", message_id, duration_ms=latency_ms)
                    self.store.db.commit()
            stage = "application_ack_wait"
            ack_deadline = time.monotonic() + self.app_ack_timeout
            with self._condition:
                while time.monotonic() < ack_deadline and any(
                        self._active.get(mid, {}).get("ack") is None for mid, _ in batch):
                    self._condition.wait(timeout=min(.1, max(0.0, ack_deadline-time.monotonic())))
            accepted_acks = []
            timed_out_ids = []
            for message_id, _payload in batch:
                with self._condition:
                    active = self._active.get(message_id)
                    ack = active.get("ack") if active and active["batch_id"] == batch_id else None
                    ack_received = active.get("application_ack_received_monotonic") if active else None
                    published_at = active.get("published_at", now) if active else now
                if ack:
                    evidence = dict(ack)
                    if isinstance(ack_received, (int, float)):
                        evidence["application_ack_received_monotonic_ns"] = int(ack_received * 1_000_000_000)
                        evidence["application_ack_latency_ms"] = max(0.0, (ack_received-published_at)*1000)
                    accepted_acks.append((message_id, evidence))
                else:
                    timed_out_ids.append(message_id)
            stage = "sqlite_ack_commit"
            deleted_ids = self.store.acknowledged_batch(accepted_acks, worker_id=owner)
            # The Store returns only after the SQLite deletion transaction is committed.
            # Set this before ancillary metrics/retry bookkeeping so committed ACKs survive errors.
            acknowledged = len(deleted_ids)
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
                 max_connections:int|None=None,keepalive_connections:int|None=None,run_id:str|None=None):
        self.store,self.api_url,self.token=store,api_url.rstrip("/"),token
        self.batch_size=max(1,min(500,batch_size)); self.max_concurrency=max(2,min(8,max_concurrency))
        self.identity=identity or {}; self.worker_id=f"{os.getpid()}-{uuid.uuid4().hex[:12]}"
        self.run_id=run_id
        if self.run_id is not None and not re.fullmatch(r"[0-9a-f]{12}",self.run_id):
            raise ValueError("benchmark run identifier must be twelve lowercase hexadecimal characters")
        pool_size=max(self.max_concurrency+1,int(max_connections or self.max_concurrency+2))
        keepalive=max(1,min(pool_size,int(keepalive_connections or pool_size)))
        limits=httpx.Limits(max_connections=pool_size,max_keepalive_connections=keepalive)
        self.client=httpx.Client(timeout=httpx.Timeout(connect=connect_timeout,read=read_timeout or timeout,
            write=write_timeout or timeout,pool=pool_timeout),limits=limits)
        self.lease_seconds=max(45.0,connect_timeout+(read_timeout or timeout)+(write_timeout or timeout)+pool_timeout+10)
        self.metrics=GatewayMetrics()
        # Live batches may be sent concurrently, but response completion/ACK must remain in
        # the same FIFO order as their claims so a fast newer response cannot overtake old work.
        self._live_claim_lock=threading.Lock()
        self._live_ack_condition=threading.Condition()
        self._live_ack_tickets=[]

    def _claim_lane_batch(self,lane:str,limit:int,owner:str):
        if lane!="live":
            return self.store.claim(lane,limit,owner,self.lease_seconds),None
        with self._live_claim_lock:
            batch=self.store.claim(lane,limit,owner,self.lease_seconds)
            if not batch:return batch,None
            with self.store.lock:
                row=self.store.db.execute("SELECT created_at FROM outbound WHERE message_id=?",(batch[0][0],)).fetchone()
            ticket=(row[0] if row else "",batch[0][0])
            with self._live_ack_condition:
                self._live_ack_tickets.append(ticket)
                self._live_ack_tickets.sort()
            return batch,ticket

    def _wait_live_ack_turn(self,ticket):
        if ticket is None:return
        with self._live_ack_condition:
            while ticket in self._live_ack_tickets and self._live_ack_tickets[0]!=ticket:
                self._live_ack_condition.wait()

    def _finish_live_ack_turn(self,ticket):
        if ticket is None:return
        with self._live_ack_condition:
            if ticket in self._live_ack_tickets:
                self._live_ack_tickets.remove(ticket)
            self._live_ack_condition.notify_all()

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
        owner=worker_id or f"{self.worker_id}:{lane}:{uuid.uuid4().hex[:8]}"
        batch,ticket=self._claim_lane_batch(lane,self.batch_size,owner)
        if not batch:return 0
        request_start=time.perf_counter()
        try:
            self.metrics.increment("http_request")
            if self.store.audit_enabled:
                with self.store.lock:
                    for message_id, _payload in batch:
                        self.store._audit_locked("http_request_started", message_id)
                    self.store.db.commit()
            headers={"X-Gateway-Token":self.token}
            if self.run_id:
                headers["X-Benchmark-Run-Id"]=self.run_id
            response=self.client.post(self.api_url+"/api/telemetry/ingest/batch",
                json={"messages":[payload for _,payload in batch]},headers=headers)
            elapsed=(time.perf_counter()-request_start)*1000;self.metrics.observe("http_ms",elapsed)
            if self.store.audit_enabled:
                with self.store.lock:
                    for message_id, _payload in batch:
                        self.store._audit_locked("http_response_received", message_id)
                    self.store.db.commit()
            self._wait_live_ack_turn(ticket)
            if response.status_code>=400:
                self.metrics.increment("http_error")
                permanent=response.status_code in (400,401,403,404,413,422)
                category=f"http_{response.status_code}"
                for mid,_ in batch:self.store.failed(mid,category,permanent=permanent,worker_id=owner)
                self.metrics.increment("rejected" if permanent else "retry",len(batch))
                logging.error("gateway_batch_failed lane=%s status=%s batch_size=%s",lane,response.status_code,len(batch))
                return 0
            body=response.json(); outcomes={str(item.get("message_id")):item for item in body.get("results",[])}
            perf=body.get("performance",{})
            if self.store.audit_enabled and isinstance(perf, dict):
                remote_receive = perf.get("server_received_at_utc")
                duration_fields = {
                    "api_authentication_ms": "authentication_ms",
                    "api_pool_acquisition_ms": "pool_acquisition_ms",
                    "api_transaction_execution_ms": "transaction_execution_ms",
                    "api_commit_ms": "commit_ms",
                    "api_advisory_lock_wait_ms": "advisory_lock_wait_ms",
                    "api_snapshot_lock_wait_ms": "snapshot_lock_wait_ms",
                    "api_persistence_ms": "persistence_ms",
                    "api_request_total_ms": "request_total_ms",
                }
                with self.store.lock:
                    for message_id, _payload in batch:
                        if isinstance(remote_receive, str):
                            self.store._audit_locked("server_receive_utc", message_id, remote_utc=remote_receive)
                        for event, field in duration_fields.items():
                            value = perf.get(field)
                            if isinstance(value, (int, float)) and not isinstance(value, bool):
                                self.store._audit_locked(event, message_id, duration_ms=float(value))
                    self.store.db.commit()
            if perf:
                self.metrics.observe("backend_ms",float(perf.get("persistence_ms",0)))
                self.metrics.observe("db_ms",float(perf.get("db_execute_ms",0)))
                self.metrics.observe("db_tx_ms",float(perf.get("db_transaction_ms",0)))
                self.metrics.observe("db_statements",float(perf.get("sql_statements",0)))
            self.metrics.observe("batch_size",len(batch)); acked=0
            for mid,queued_payload in batch:
                item=outcomes.get(mid)
                if item and item.get("accepted") is True:
                    if self.store.acknowledged(mid,worker_id=owner,duplicate=bool(item.get("duplicate"))):
                        acked+=1;self.metrics.increment("duplicate" if item.get("duplicate") else "inserted")
                        stamp=self.store._parse_stamp(queued_payload)
                        if stamp:
                            age_ms=max(0,(datetime.now(timezone.utc)-stamp).total_seconds()*1000)
                            self.metrics.observe("e2e_ms",age_ms);self.metrics.observe("e2e_live_ms" if lane=="live" else "e2e_history_ms",age_ms)
                    else: self.metrics.increment("lease_lost")
                elif item and item.get("status")=="rejected":
                    category=str(item.get("error_category") or item.get("status"))
                    self.store.failed(mid,category,permanent=True,worker_id=owner)
                    self.metrics.increment("rejected")
                else:
                    category=str((item or {}).get("error_category","missing_per_message_ack"))
                    self.store.failed(mid,category,worker_id=owner);self.metrics.increment("retry")
            self.metrics.increment("ack",acked)
            if response.headers.get("X-Backend-Processing-Ms"):
                self.metrics.observe("backend_ms",float(response.headers["X-Backend-Processing-Ms"]))
            logging.info("gateway_batch lane=%s sent=%d acked=%d inserted=%d duplicate=%d retry=%d rejected=%d http_ms=%.2f backend_ms=%.2f db_ms=%.2f db_tx_ms=%.2f db_statements=%s",
                lane,len(batch),acked,sum(x.get("status")=="inserted" for x in outcomes.values()),sum(bool(x.get("duplicate")) for x in outcomes.values()),
                sum(x.get("status")=="retry" for x in outcomes.values()),body.get("rejected_count",0),elapsed,
                perf.get("persistence_ms",0),perf.get("db_execute_ms",0),perf.get("db_transaction_ms",0),perf.get("sql_statements","n/a"))
            return acked
        except httpx.TimeoutException:
            self._wait_live_ack_turn(ticket)
            self.metrics.increment("http_error");self.metrics.increment("timeout");self.metrics.increment("retry",len(batch))
            for mid,_ in batch:self.store.failed(mid,"timeout",worker_id=owner)
            logging.warning("gateway_batch_retry lane=%s category=timeout batch_size=%d",lane,len(batch));return 0
        except httpx.HTTPStatusError as exc:
            self._wait_live_ack_turn(ticket)
            self.metrics.increment("http_error")
            permanent=exc.response.status_code in (400,401,403,404,413,422)
            for mid,_ in batch:self.store.failed(mid,f"http_{exc.response.status_code}",permanent=permanent,worker_id=owner)
            self.metrics.increment("rejected" if permanent else "retry",len(batch));return 0
        except Exception as exc:
            self._wait_live_ack_turn(ticket)
            self.metrics.increment("http_error")
            for mid,_ in batch:self.store.failed(mid,type(exc).__name__,worker_id=owner)
            self.metrics.increment("retry",len(batch));logging.error("gateway_batch_retry lane=%s category=%s",lane,type(exc).__name__);return 0
        finally:
            self._finish_live_ack_turn(ticket)

    def close(self):self.client.close()


def create_delivery(config: dict[str, Any], store: StoreAndForward, token: str | None = None) -> DeliveryTransport:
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
        run_id=config.get("benchmark_run_id"))

async def poll_opcua(config: dict[str, Any], store: StoreAndForward,
                     metrics: GatewayMetrics | None = None,
                     stop_event=None) -> None:
    """Poll OPC UA until quiesced, then close the client with an explicit finite timeout."""
    import asyncio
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
        client = Client(url=endpoint, timeout=float(config.get("timeout_seconds", 5)))
        connected = False
        try:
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
                for machine in config["machines"]:
                    machine_read_started = time.perf_counter()
                    if stopping(): break
                    values, source_ts, quality = {}, None, "GOOD"
                    for tag in machine["tags"]:
                        if stopping(): break
                        try:
                            dv = await client.get_node(tag["node_id"]).read_data_value()
                            values[tag["name"]] = dv.Value.Value
                            if dv.SourceTimestamp:
                                stamp = dv.SourceTimestamp.astimezone(timezone.utc)
                                source_ts = max(source_ts, stamp) if source_ts else stamp
                            if not dv.StatusCode.is_good(): quality = "UNCERTAIN"
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            if metrics: metrics.increment("opcua_read_error")
                            quality = "BAD"
                    if values:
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
                        store.source_read(sample, config.get("e2e_live_manifest_path"))
                        store.audit_measurement("opcua_machine_read_ms", sample["message_id"], machine_read_ms)
                        store.audit_measurement("poll_start_drift_ms", sample["message_id"], poll_start_drift_ms)
                        store.audit_measurement("poll_elapsed_to_sample_ms", sample["message_id"], poll_elapsed_to_sample_ms)
                        store.enqueue(sample)
                        if metrics: metrics.increment("new"); metrics.mark_read()
                if metrics: metrics.observe("poll_ms", (time.perf_counter()-poll_started)*1000)
                if stopping(): break
                await sleep_or_stop(interval)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if stopping(): break
            if metrics: metrics.opcua_connected = False; metrics.increment("opcua_reconnect")
            reconnect_attempt += 1
            base = float(config.get("reconnect_delay_seconds", 1))
            delay = min(float(config.get("reconnect_max_seconds", 60)), base * (2 ** min(reconnect_attempt - 1, 8)))
            jittered = min(float(config.get("reconnect_max_seconds", 60)), delay * (0.8 + (uuid.uuid4().int % 4000) / 10000))
            print(f"OPC UA unavailable ({type(exc).__name__}); retry in {jittered:.1f}s")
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


def run_http_gateway(config_path: str) -> None:
    import asyncio, sys
    logging.basicConfig(level=getattr(logging,str(os.getenv("GATEWAY_LOG_LEVEL","INFO")).upper(),logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",stream=sys.stdout,force=True)
    config=json.loads(Path(config_path).read_text(encoding="utf-8"));transport=config.get("transport","http")
    if transport not in {"http", "mqtt"}:
        raise ValueError("transport must be either 'http' or 'mqtt'")
    progress=ShutdownProgress(config.get("shutdown_status_path"))
    token=os.getenv("GATEWAY_TOKEN")
    if transport == "http" and not token:
        if os.getenv("APP_ENV","local").lower() not in {"local","demo","test"}:
            raise RuntimeError("GATEWAY_TOKEN is required outside local/demo/test mode")
        token="demo-gateway-token"
    store=StoreAndForward(config.get("sqlite_path","gateway-data/gateway.sqlite3"),
        audit_enabled=bool(config.get("e2e_audit_enabled",False)))
    stats=GatewayMetrics()
    delivery=create_delivery(config, store, token)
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
        async def sender(lane:str):
            worker_id=f"{delivery.worker_id}:{lane}:{uuid.uuid4().hex[:8]}"
            interval=float(config.get("live_flush_interval_seconds",.25) if lane=="live" else config.get("flush_interval_seconds",1))
            while True:
                if stop_event.is_set() and collector_stopped.is_set():
                    if store.count()==0 or time.monotonic()>=drain_deadline["at"]:
                        return
                sent=await send_one(lane,worker_id)
                if stop_event.is_set():
                    # Stop after the collector is quiescent only when the real durable queue is
                    # empty or the configured bounded drain window expires. Never fake an ACK.
                    await asyncio.sleep(min(.25,interval) if sent else min(.5,max(.05,interval)))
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
        collector=asyncio.create_task(poll_opcua(config,store,stats,stop_event),name="opcua-collector")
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
