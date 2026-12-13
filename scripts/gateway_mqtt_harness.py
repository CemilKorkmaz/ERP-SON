"""Secret-free helpers for the real Gateway → SQLite → MQTT production publisher path."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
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


_SAFE_PAHO_RETRY_SYMBOLS = {
    "ACL_DENIED", "AGAIN", "AUTH", "CONN_LOST", "CONN_REFUSED", "ERRNO", "INVAL",
    "KEEPALIVE", "NOMEM", "NOT_FOUND", "NOT_SUPPORTED", "NO_CONN", "PAYLOAD_SIZE",
    "PROTOCOL", "QUEUE_SIZE", "SUCCESS", "TLS", "UNKNOWN",
}
_SAFE_RETRY_CATEGORIES = {
    "application_ack_timeout", "connectionerror", "connectionreseterror", "mqttpublishfailure",
    "mqttrecoveryfailure", "operationalerror", "oserror", "sqliteerror", "timeout",
    "timeouterror", "other",
} | {f"mqtt_publish_{symbol.lower()}" for symbol in _SAFE_PAHO_RETRY_SYMBOLS}


def _safe_retry_category(value: Any) -> str:
    """Map persisted sender error text to a fixed category; never export the raw string."""
    if not isinstance(value, str):
        return "other"
    category = value.strip().lower()
    if category.startswith("mqtt_publish_"):
        symbol = category.removeprefix("mqtt_publish_").upper()
        category = f"mqtt_publish_{symbol.lower()}" if symbol in _SAFE_PAHO_RETRY_SYMBOLS else "other"
    return category if category in _SAFE_RETRY_CATEGORIES else "other"


def sqlite_mqtt_queue_state(path: Path, *, include_audit_counts: bool = False,
                            timeout_seconds: float = 0.35) -> dict[str, Any] | None:
    """Take a bounded queue/age sample with cumulative SQLite application-ACK flow counts.

    ``source_read_count`` and ``application_ack_count`` retain their original all-audit,
    distinct-ID meaning for compatibility. The ``live_*`` counters are independently joined
    through source-read IDs, so history-seed ACKs can never inflate live-source throughput.
    Every flow count is cut off at a local monotonic timestamp captured inside this read.
    """
    if not path.is_file():
        return None
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True,
                             timeout=max(0.05, min(float(timeout_seconds), 1.0))) as db:
            db.execute("PRAGMA query_only=ON")
            # Keep queue counts, age rows and audit flow counters on one WAL read snapshot;
            # the monotonic cutoff still excludes audit events recorded after sampling starts.
            db.execute("BEGIN")
            now = time.time()
            row = db.execute("""
                SELECT count(*),
                  coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN error_blocked=1 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lease_until>? THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN retry_after>? AND error_blocked=0 THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN error_blocked=0 AND retry_after<=? AND
                    (lease_owner IS NULL OR lease_until<=?) THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 AND retry_after<=? AND
                    (lease_owner IS NULL OR lease_until<=?) THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 AND retry_after<=? AND
                    (lease_owner IS NULL OR lease_until<=?) THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lease_owner IS NOT NULL THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lease_owner IS NOT NULL AND lease_until>? THEN 1 ELSE 0 END),0),
                  coalesce(sum(CASE WHEN lease_owner IS NOT NULL AND
                    (lease_until IS NULL OR lease_until<=?) THEN 1 ELSE 0 END),0),
                  min(created_at),
                  min(CASE WHEN lane='live' AND error_blocked=0 THEN created_at END)
                FROM outbound
            """, (now, now, now, now, now, now, now, now, now, now)).fetchone()
            failed = int(db.execute("SELECT count(*) FROM error_queue").fetchone()[0])
            retry_rows = db.execute("""SELECT last_error, count(*) FROM outbound
                WHERE last_error IS NOT NULL GROUP BY last_error LIMIT 32""").fetchall()
            blocked_rows = db.execute("""SELECT last_error, count(*) FROM error_queue
                GROUP BY last_error LIMIT 32""").fetchall()
            result: dict[str, Any] = {
                "pending": int(row[0]), "live_pending": int(row[1]),
                "history_pending": int(row[2]), "blocked_pending": int(row[3]),
                "in_flight": int(row[4]), "retry_deferred": int(row[5]),
                "failed": failed, "error_queue": failed,
                "eligible_pending": int(row[6]), "eligible_live": int(row[7]),
                "eligible_history": int(row[8]), "lease_owned": int(row[9]),
                "active_leases": int(row[10]), "expired_leases": int(row[11]),
                "oldest_pending_age_seconds": None,
                "oldest_live_pending_age_seconds": None,
                "retry_categories": {}, "blocked_categories": {},
                "source_read_count": None, "application_ack_count": None,
                "live_source_count": None, "live_application_ack_count": None,
                "live_publish_attempt_count": None, "live_broker_puback_count": None,
                "live_inflight_count": None, "audit_cutoff_monotonic_ns": None,
            }
            for created_at, result_key in (
                    (row[12], "oldest_pending_age_seconds"),
                    (row[13], "oldest_live_pending_age_seconds")):
                if created_at is not None:
                    try:
                        created = datetime.fromisoformat(str(created_at))
                        created = (created.replace(tzinfo=timezone.utc) if created.tzinfo is None
                                   else created.astimezone(timezone.utc))
                        result[result_key] = round(max(0.0,
                            datetime.now(timezone.utc).timestamp() - created.timestamp()), 3)
                    except (TypeError, ValueError, OverflowError):
                        pass
            from collections import Counter
            retry_categories: Counter[str] = Counter()
            blocked_categories: Counter[str] = Counter()
            for category, count in retry_rows:
                retry_categories[_safe_retry_category(category)] += int(count)
            for category, count in blocked_rows:
                blocked_categories[_safe_retry_category(category)] += int(count)
            result["retry_categories"] = dict(sorted(retry_categories.items())[:16])
            result["blocked_categories"] = dict(sorted(blocked_categories.items())[:16])
            if include_audit_counts:
                try:
                    cutoff_ns = time.monotonic_ns()
                    counts = db.execute("""SELECT
                        count(DISTINCT CASE WHEN event='source_read' THEN message_id END),
                        count(DISTINCT CASE WHEN event='mqtt_application_ack_received' THEN message_id END)
                        FROM gateway_audit""").fetchone()
                    live = db.execute("""
                        WITH source_ids AS (
                            SELECT message_id, min(monotonic_ns) AS source_ns
                            FROM gateway_audit
                            WHERE event='source_read' AND monotonic_ns IS NOT NULL
                              AND monotonic_ns<=?
                            GROUP BY message_id
                        ), first_ack AS (
                            SELECT message_id, min(monotonic_ns) AS ack_ns
                            FROM gateway_audit
                            WHERE event='mqtt_application_ack_received' AND monotonic_ns IS NOT NULL
                              AND monotonic_ns<=?
                            GROUP BY message_id
                        )
                        SELECT count(*),
                            coalesce(sum(CASE WHEN first_ack.ack_ns IS NOT NULL THEN 1 ELSE 0 END),0),
                            coalesce(sum(CASE WHEN first_ack.ack_ns IS NULL THEN 1 ELSE 0 END),0)
                        FROM source_ids LEFT JOIN first_ack USING(message_id)
                    """, (cutoff_ns, cutoff_ns)).fetchone()
                    attempts = db.execute("""
                        WITH source_ids AS (
                            SELECT DISTINCT message_id FROM gateway_audit
                            WHERE event='source_read' AND monotonic_ns IS NOT NULL
                              AND monotonic_ns<=?
                        )
                        SELECT
                            coalesce(sum(CASE WHEN event='mqtt_publish_started' THEN 1 ELSE 0 END),0),
                            coalesce(sum(CASE WHEN event='mqtt_broker_puback' THEN 1 ELSE 0 END),0)
                        FROM gateway_audit JOIN source_ids USING(message_id)
                        WHERE monotonic_ns IS NOT NULL AND monotonic_ns<=?
                    """, (cutoff_ns, cutoff_ns)).fetchone()
                    result.update({
                        "source_read_count": int(counts[0]),
                        "application_ack_count": int(counts[1]),
                        "live_source_count": int(live[0]),
                        "live_application_ack_count": int(live[1]),
                        "live_inflight_count": int(live[2]),
                        "live_publish_attempt_count": int(attempts[0]),
                        "live_broker_puback_count": int(attempts[1]),
                        "audit_cutoff_monotonic_ns": cutoff_ns,
                    })
                except sqlite3.Error:
                    # Missing audit evidence remains null; it is never fabricated as zero.
                    pass
            return result
    except (sqlite3.Error, OSError, ValueError, TypeError):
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


def sqlite_mqtt_synthetic_stage_trace(path: Path, *, max_messages: int = 128) -> dict[str, Any]:
    """Read a fixed-size, synthetic-UUID-only Gateway ACK-stage trace from its local audit DB."""
    limit = min(128, max(0, int(max_messages)))
    if not path.is_file():
        return {"available": False, "message_limit": limit, "records": []}
    allowed_events = (
        "mqtt_ack_slot_registered", "mqtt_publish_started", "mqtt_publish_called",
        "mqtt_publish_returned", "mqtt_publish_exception", "mqtt_broker_puback",
        "mqtt_application_ack_wait_started", "mqtt_application_ack_received",
        "mqtt_application_ack_timeout", "mqtt_database_commit_confirmed",
        "sqlite_ack_commit_started", "sqlite_ack_commit_complete", "valid_ack_received",
        "acknowledged", "duplicate_ack", "retry",
    )
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=3) as db:
            selected = [str(row[0]) for row in db.execute("""
                SELECT message_id FROM gateway_audit
                WHERE event='mqtt_ack_slot_registered'
                GROUP BY message_id ORDER BY min(event_id) LIMIT ?
            """, (limit,)).fetchall()]
            rows = []
            for start in range(0, len(selected), 100):
                chunk = selected[start:start + 100]
                placeholders = ",".join("?" for _ in chunk)
                rows.extend(db.execute(f"""
                    WITH selected_events AS (
                        SELECT event_id,event,message_id,recorded_at,monotonic_ns,duration_ms,
                               batch_fingerprint,context_json,
                               row_number() OVER (PARTITION BY message_id ORDER BY event_id) AS stage_row
                        FROM gateway_audit
                        WHERE message_id IN ({placeholders})
                          AND event IN ({",".join("?" for _ in allowed_events)})
                    )
                    SELECT event_id,event,message_id,recorded_at,monotonic_ns,duration_ms,
                           batch_fingerprint,context_json
                    FROM selected_events WHERE stage_row<=? ORDER BY event_id
                """, (*chunk, *allowed_events, 32)).fetchall())
    except (sqlite3.Error, OSError, ValueError, TypeError):
        return {"available": False, "message_limit": limit, "records": []}
    grouped: dict[str, list[dict[str, Any]]] = {message_id: [] for message_id in selected}
    for _event_id, event, message_id, recorded_at, monotonic_ns, duration_ms, batch_fingerprint, context_json in rows:
        if message_id not in grouped or event not in allowed_events:
            continue
        try:
            context = json.loads(context_json) if isinstance(context_json, str) else {}
        except (ValueError, TypeError):
            context = {}
        if not isinstance(context, dict):
            context = {}
        grouped[message_id].append({
            "event": str(event),
            "recorded_at_unix_seconds": float(recorded_at) if isinstance(recorded_at, (int, float)) else None,
            "monotonic_ns": int(monotonic_ns) if type(monotonic_ns) is int else None,
            "duration_ms": float(duration_ms) if isinstance(duration_ms, (int, float)) else None,
            "batch_fingerprint": (str(batch_fingerprint) if isinstance(batch_fingerprint, str) else None),
            "context": context,
        })
    return {"available": True, "message_limit": limit,
        "captured_message_count": sum(bool(events) for events in grouped.values()),
        "records": [{"message_id": message_id, "events": events[:32]}
            for message_id, events in grouped.items() if events]}


def sqlite_mqtt_remote_latency_stage_trace(path: Path, *, start_monotonic_ns: int,
        stop_monotonic_ns: int, max_messages: int = 512,
        max_events_per_message: int = 64) -> dict[str, Any]:
    """Return bounded, hash-only Gateway stages for source observations in one shared-clock window."""
    limit = min(512, max(0, int(max_messages)))
    event_limit = min(64, max(1, int(max_events_per_message)))
    allowed_events = (
        "source_observed", "durable_enqueue_commit", "eligible", "claim_commit_complete",
        "mqtt_publish_started", "mqtt_broker_puback", "mqtt_application_ack_received",
        "sqlite_ack_commit_complete",
    )
    if (not path.is_file() or type(start_monotonic_ns) is not int
            or type(stop_monotonic_ns) is not int or start_monotonic_ns < 0
            or stop_monotonic_ns <= start_monotonic_ns):
        return {"available": False, "message_limit": limit,
            "event_limit_per_message": event_limit, "source_observation_event_count": 0,
            "selected_message_count": 0, "source_ids_truncated": False,
            "truncated_event_message_count": 0, "source_message_id_sha256s": [], "records": []}
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=3) as db:
            db.execute("PRAGMA query_only=ON")
            source_rows = db.execute("""
                SELECT message_id, min(event_id) AS first_event_id
                FROM gateway_audit
                WHERE event='source_observed' AND monotonic_ns BETWEEN ? AND ?
                GROUP BY message_id ORDER BY first_event_id LIMIT ?
            """, (start_monotonic_ns, stop_monotonic_ns, limit + 1)).fetchall()
            selected = [str(row[0]) for row in source_rows[:limit]]
            source_ids_truncated = len(source_rows) > limit
            grouped: dict[str, list[dict[str, Any]]] = {message_id: [] for message_id in selected}
            for batch_start in range(0, len(selected), 100):
                chunk = selected[batch_start:batch_start + 100]
                placeholders = ",".join("?" for _ in chunk)
                event_placeholders = ",".join("?" for _ in allowed_events)
                rows = db.execute(f"""
                    WITH selected_events AS (
                        SELECT event_id,event,message_id,recorded_at,monotonic_ns,duration_ms,
                               batch_fingerprint,lane,context_json,
                               row_number() OVER (PARTITION BY message_id ORDER BY event_id) AS stage_row
                        FROM gateway_audit
                        WHERE message_id IN ({placeholders}) AND event IN ({event_placeholders})
                    )
                    SELECT event_id,event,message_id,recorded_at,monotonic_ns,duration_ms,
                           batch_fingerprint,lane,context_json
                    FROM selected_events WHERE stage_row<=? ORDER BY message_id,event_id
                """, (*chunk, *allowed_events, event_limit + 1)).fetchall()
                for (_event_id, event, message_id, recorded_at, monotonic_ns, duration_ms,
                     batch_fingerprint, lane, context_json) in rows:
                    if message_id not in grouped or event not in allowed_events:
                        continue
                    item = {"event": str(event),
                        "recorded_at_unix_seconds": (float(recorded_at)
                            if isinstance(recorded_at, (int, float)) else None),
                        "monotonic_ns": (int(monotonic_ns)
                            if type(monotonic_ns) is int and monotonic_ns >= 0 else None)}
                    if isinstance(duration_ms, (int, float)) and not isinstance(duration_ms, bool):
                        item["duration_ms"] = float(duration_ms)
                    if isinstance(batch_fingerprint, str) and re.fullmatch(r"[0-9a-f]{20}", batch_fingerprint):
                        item["batch_fingerprint"] = batch_fingerprint
                    if lane in {"live", "history"}:
                        item["lane"] = lane
                    try:
                        context = json.loads(context_json) if isinstance(context_json, str) else {}
                    except (ValueError, TypeError):
                        context = {}
                    if isinstance(context, dict):
                        safe_context = {}
                        for key in ("batch_index", "batch_size", "lease_active_at_claim",
                                "lease_configured_ms", "lease_remaining_ms", "sqlite_lock_wait_ms",
                                "claim_transaction_ms"):
                            candidate = context.get(key)
                            if key in {"batch_index", "batch_size"}:
                                if type(candidate) is int and 0 <= candidate <= 1_000_000:
                                    safe_context[key] = candidate
                            elif key == "lease_active_at_claim":
                                if isinstance(candidate, bool):
                                    safe_context[key] = candidate
                            elif isinstance(candidate, (int, float)) and not isinstance(candidate, bool) \
                                    and math.isfinite(float(candidate)) and 0 <= float(candidate) < 3_600_000:
                                safe_context[key] = float(candidate)
                        worker_fingerprint = context.get("worker_fingerprint")
                        if isinstance(worker_fingerprint, str) and re.fullmatch(r"[0-9a-f]{20}", worker_fingerprint):
                            safe_context["worker_fingerprint"] = worker_fingerprint
                        if safe_context:
                            item["context"] = safe_context
                    grouped[str(message_id)].append(item)
    except (sqlite3.Error, OSError, ValueError, TypeError):
        return {"available": False, "message_limit": limit,
            "event_limit_per_message": event_limit, "source_observation_event_count": 0,
            "selected_message_count": 0, "source_ids_truncated": False,
            "truncated_event_message_count": 0, "source_message_id_sha256s": [], "records": []}
    records = []
    truncated_event_message_count = 0
    for message_id, events in grouped.items():
        if len(events) > event_limit:
            truncated_event_message_count += 1
        fingerprint = hashlib.sha256(message_id.encode("utf-8")).hexdigest()
        records.append({"message_id_sha256": fingerprint, "events": events[:event_limit]})
    records.sort(key=lambda item: item["message_id_sha256"])
    return {"available": True, "message_limit": limit,
        "event_limit_per_message": event_limit,
        "source_observation_event_count": len(selected),
        "selected_message_count": len(records),
        "source_ids_truncated": source_ids_truncated,
        "truncated_event_message_count": truncated_event_message_count,
        "source_message_id_sha256s": [item["message_id_sha256"] for item in records],
        "records": records}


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
            [sys.executable, "-X", "faulthandler", str(ROOT / "gateway/core.py"), "--config", str(self.config_path)],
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
