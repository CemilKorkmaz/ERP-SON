"""OPC UA polling plus durable SQLite store-and-forward delivery."""
from __future__ import annotations
import hashlib, hmac, json, os, re, sqlite3, time, uuid, threading, statistics, logging, math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx
from gateway.shutdown_progress import ShutdownProgress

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
                encoded = json.dumps({"message_id": message_id,
                    "machine_id": str(payload.get("machine_id") or ""),
                    "source_timestamp": str(payload.get("timestamp") or ""),
                    "source_read_at": datetime.now(timezone.utc).isoformat()},
                    sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"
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
                        self._audit_locked("claimed", mid)
                        self._audit_locked(f"lane_claimed_{lane}", mid)
                self.db.commit(); return claimed
            except Exception:
                self.db.rollback(); raise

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

    def count(self) -> int:
        with self.lock: return int(self.db.execute("SELECT count(*) FROM outbound").fetchone()[0])
    def contains(self,message_id:str)->bool:
        with self.lock: return self.db.execute("SELECT 1 FROM outbound WHERE message_id=?",(message_id,)).fetchone() is not None
    def close(self):
        with self.lock:
            self.db.execute("UPDATE outbound SET lease_owner=NULL,lease_until=NULL WHERE lease_until<=?",(time.time(),))
            self.db.close()

def _ack_signature(secret: str, body: dict[str, Any]) -> str:
    fields = (body.get("tenant_id"), body.get("factory_id"), body.get("gateway_id"),
              body.get("message_id"), body.get("accepted"), body.get("duplicate"))
    canonical = "\n".join(str(value).lower() if isinstance(value, bool) else str(value or "") for value in fields)
    return hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()

class MqttDelivery:
    """QoS 1 publisher; signed backend ACK after DB commit removes only pending rows."""
    def __init__(self, store: StoreAndForward, config: dict[str, Any]):
        import paho.mqtt.client as mqtt
        self.store, self.config = store, config
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=config.get("gateway_id", "factory-gateway"))
        if config.get("username"): self.client.username_pw_set(config["username"], config.get("password"))
        if config.get("tls_ca_file"): self.client.tls_set(ca_certs=config["tls_ca_file"])
        self.topic_prefix = config["topic_prefix"].rstrip("/")
        topic_parts = self.topic_prefix.split("/")
        if len(topic_parts) != 4 or topic_parts[0] != "v1":
            raise ValueError("topic_prefix must be v1/{tenant}/{factory}/{gateway}")
        self.ack_topic = self.topic_prefix + "/ingestion-ack"
        self.telemetry_topic = self.topic_prefix + "/telemetry"
        self.ack_secret = config.get("ack_secret") or os.getenv("MQTT_ACK_SECRET")
        if not self.ack_secret:
            if os.getenv("APP_ENV", "local").lower() not in {"local", "demo", "test"}:
                raise RuntimeError("MQTT_ACK_SECRET is required for production ACK verification")
            self.ack_secret = "local-demo-only-mqtt-ack-key-change-before-deployment"
        self.client.on_message = self._on_message
        self.client.connect(config.get("mqtt_host", "127.0.0.1"), int(config.get("mqtt_port", 1883)), 30)
        self.client.loop_start()
        self.client.subscribe(self.ack_topic, qos=1)
    def _on_message(self, _client, _userdata, message):
        try:
            if message.topic != self.ack_topic: return
            body = json.loads(message.payload)
            tenant, factory, gateway = self.topic_prefix.split("/")[1:]
            if (body.get("tenant_id"), body.get("factory_id"), body.get("gateway_id")) != (tenant, factory, gateway): return
            message_id = str(body.get("message_id") or "")
            if body.get("accepted") is not True or not message_id or not self.store.contains(message_id): return
            received = str(body.get("signature") or "")
            expected = _ack_signature(self.ack_secret, body)
            if not hmac.compare_digest(received, expected): return
            self.store.acknowledged(message_id)
        except (ValueError, KeyError, TypeError): pass
    def flush_once(self) -> int:
        sent = 0
        for message_id, payload in self.store.pending_fair(100):
            try:
                info = self.client.publish(self.telemetry_topic, json.dumps(payload), qos=1)
                info.wait_for_publish(timeout=5)
                if info.is_published(): sent += 1
                else: self.store.failed(message_id, "MQTT broker did not confirm QoS 1 publish")
            except Exception as exc: self.store.failed(message_id, str(exc))
        return sent
    def close(self): self.client.loop_stop(); self.client.disconnect()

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
    config=json.loads(Path(config_path).read_text(encoding="utf-8"));transport=config.get("transport","mqtt")
    progress=ShutdownProgress(config.get("shutdown_status_path"))
    token=None
    if transport!="mqtt":
        token=os.getenv("GATEWAY_TOKEN")
        if not token:
            if os.getenv("APP_ENV","local").lower() not in {"local","demo","test"}:raise RuntimeError("GATEWAY_TOKEN is required outside local/demo/test mode")
            token="demo-gateway-token"
    store=StoreAndForward(config.get("sqlite_path","gateway-data/gateway.sqlite3"),
        audit_enabled=bool(config.get("e2e_audit_enabled",False)))
    stats=GatewayMetrics()
    if transport=="mqtt":delivery=MqttDelivery(store,config)
    else:
        timeout=float(config.get("http_timeout_seconds",8))
        delivery=HttpDelivery(store,config["backend_url"],token,timeout=timeout,
            batch_size=int(config.get("batch_size",100)),max_concurrency=int(config.get("max_concurrency",2)),
            identity={key:str(config[key]) for key in ("tenant_id","factory_id","gateway_id")},
            connect_timeout=float(config.get("http_connect_timeout_seconds",min(timeout,5))),
            read_timeout=float(config.get("http_read_timeout_seconds",timeout)),
            write_timeout=float(config.get("http_write_timeout_seconds",timeout)),
            pool_timeout=float(config.get("http_pool_timeout_seconds",min(timeout,5))),
            max_connections=int(config.get("http_max_connections",int(config.get("max_concurrency",2))+2)),
            keepalive_connections=int(config.get("http_max_keepalive_connections",int(config.get("max_concurrency",2))+2)),
            run_id=config.get("benchmark_run_id"))
    logging.info("gateway_start transport=%s tenant=%s factory=%s gateway=%s poll_interval_s=%s batch_size=%s concurrency=%s queue=%s",
        transport,config.get("tenant_id","n/a"),config.get("factory_id","n/a"),config.get("gateway_id","n/a"),
        config.get("poll_interval_seconds",2),config.get("batch_size",100),getattr(delivery,"max_concurrency",1),store.metrics())

    async def run():
        import signal
        stop_event=asyncio.Event();collector_stopped=asyncio.Event()
        sender_tasks=[];background_tasks=[];heartbeat_task=None;report_task=None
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
            while not stop_event.is_set():
                await sleep_or_stop(interval)
                if not stop_event.is_set():
                    snapshot=stats.snapshot(store,float(config.get("poll_interval_seconds",2)),bool(stats.opcua_connected))
                    logging.info("gateway_metrics %s",json.dumps(snapshot,sort_keys=True,separators=(",",":")))
        async def mqtt_sender():
            while True:
                if stop_event.is_set() and collector_stopped.is_set():
                    if store.count()==0 or time.monotonic()>=drain_deadline["at"]:return
                sent=await asyncio.to_thread(delivery.flush_once)
                if sent:logging.info("mqtt_publish_confirmed count=%d queue=%s",sent,store.metrics())
                if stop_event.is_set():await asyncio.sleep(.25)
                else:await sleep_or_stop(float(config.get("flush_interval_seconds",1)))
        drain_deadline={"at":float("inf")}
        collector=asyncio.create_task(poll_opcua(config,store,stats,stop_event),name="opcua-collector")
        if transport=="mqtt":sender_tasks.append(asyncio.create_task(mqtt_sender(),name="mqtt-sender"))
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
            progress.update(opcua_disconnect_fallback=bool(stats.opcua_disconnect_fallback))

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
            drain_duration=time.monotonic()-drain_started
            sender_totals=delivery.metrics.totals_snapshot() if transport!="mqtt" else {}
            status={"shutdown_reason":shutdown_reason["value"],"shutdown_duration_seconds":round(shutdown_duration,3),
                "queue_drain_duration_seconds":round(drain_duration,3),"queue_start":queue_start,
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
