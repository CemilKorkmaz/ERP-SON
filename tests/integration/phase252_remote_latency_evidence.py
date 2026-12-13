"""Strict, hash-only evidence assembly for the disposable Phase 2.5.2 latency run."""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
from typing import Any

from gateway_mqtt_harness import percentiles, sqlite_mqtt_remote_latency_stage_trace


REMOTE_LATENCY_MIN_MS = 1800
REMOTE_LATENCY_MAX_MS = 3000
QUEUE_COUNT_KEYS = (
    "pending", "live_pending", "history_pending", "in_flight", "blocked_pending",
    "failed", "error_queue", "retry_deferred", "eligible_pending", "eligible_live",
    "eligible_history", "lease_owned", "active_leases", "expired_leases",
    "live_source_count", "live_application_ack_count", "live_publish_attempt_count",
    "live_broker_puback_count", "live_inflight_count",
)
QUEUE_AGE_KEYS = ("oldest_pending_age_seconds", "oldest_live_pending_age_seconds")
STAGE_EVENTS = (
    "source_observed", "durable_enqueue_commit", "eligible", "claim_commit_complete",
    "mqtt_publish_started", "mqtt_broker_puback", "mqtt_application_ack_received",
    "sqlite_ack_commit_complete",
)
SCENARIO_NAMES = (
    "normal_120s", "historical_3500_live", "broker_120s_recovery",
    "same_sqlite_gateway_restart", "commit_lost_ack_retry", "puback_before_persistence",
    "duplicate_out_of_order_latest", "tenant_and_transport_security",
)


def _number(value: Any) -> float | None:
    if (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(float(value))):
        return float(value)
    return None


def _nonnegative(value: Any) -> float | None:
    result = _number(value)
    return result if result is not None and result >= 0 else None


def _stats(values: list[Any]) -> dict[str, Any]:
    clean = [value for value in (_nonnegative(item) for item in values) if value is not None]
    if not clean:
        return {"count": 0, "min": None, "p50": None, "p95": None, "max": None}
    percentile = percentiles(clean)
    return {"count": len(clean), "min": round(min(clean), 3),
        "p50": percentile["p50"], "p95": percentile["p95"],
        "max": percentile["max"]}


def _safe_timing(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    result: dict[str, Any] = {}
    for name in ("batch_wall_ms", "db_transaction_ms", "transaction_execution_ms",
                 "commit_ms", "pool_acquisition_ms", "advisory_lock_wait_ms",
                 "snapshot_lock_wait_ms"):
        raw = value.get(name)
        if not isinstance(raw, dict):
            continue
        item = {key: _nonnegative(raw.get(key)) if key != "count" else
            (raw.get(key) if type(raw.get(key)) is int and raw[key] >= 0 else None)
            for key in ("count", "p50", "p95", "max")}
        if any(value is not None for value in item.values()):
            result[name] = item
    return result or None


def _read_manifest_fingerprints(path: Path, machine_ids: tuple[str, ...]) -> tuple[dict[str, tuple[int, float | None]], bool]:
    records: dict[str, tuple[int, float | None]] = {}
    if not path.is_file():
        return records, False
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            if not isinstance(row, dict):
                continue
            message_id = row.get("message_id")
            if not isinstance(message_id, str):
                continue
            try:
                machine_slot = machine_ids.index(row.get("machine_id")) + 1
            except ValueError:
                continue
            fingerprint = hashlib.sha256(message_id.encode("utf-8")).hexdigest()
            source_read = row.get("source_read_at")
            source_epoch = None
            if isinstance(source_read, str):
                try:
                    stamp = datetime.fromisoformat(source_read.replace("Z", "+00:00"))
                    if stamp.utcoffset() is not None:
                        source_epoch = stamp.timestamp()
                except (ValueError, OverflowError):
                    pass
            if fingerprint in records:
                return records, False
            records[fingerprint] = (machine_slot, source_epoch)
    except (OSError, ValueError, TypeError):
        return records, False
    return records, True


def _handshake_summary(controller: dict[str, Any]) -> tuple[list[dict[str, Any]], bool, list[float]]:
    actions = ("readiness_start", "readiness_stop", "start", "stop")
    handshakes = []
    controller_offsets = []
    controller_times = []
    valid = True
    for action in actions:
        ack = controller.get(f"{action}_ack")
        if not isinstance(ack, dict):
            valid = False
            continue
        request_ns = ack.get("request_monotonic_ns")
        controller_ns = ack.get("controller_monotonic_ns")
        request_unix = _number(ack.get("request_unix_seconds"))
        controller_unix = _number(ack.get("controller_unix_seconds"))
        enabled = action.endswith("_start") or action == "start"
        phase = "readiness" if action.startswith("readiness_") else "sustained"
        if (ack.get("action") != action or ack.get("phase") != phase
                or ack.get("enabled") is not enabled
                or type(request_ns) is not int or type(controller_ns) is not int
                or request_ns < 0 or controller_ns < request_ns
                or request_unix is None or controller_unix is None):
            valid = False
            continue
        monotonic_ms = (controller_ns - request_ns) / 1_000_000
        wall_error_ms = (controller_unix - request_unix -
            (controller_ns - request_ns) / 1_000_000_000) * 1000
        db_clock = ack.get("database_clock_sample")
        if not isinstance(db_clock, dict):
            valid = False
            db_clock = {}
        handshakes.append({"phase": action,
            "controller_response_delay_ms": round(monotonic_ms, 3),
            "wall_monotonic_delta_error_ms": round(wall_error_ms, 3),
            "database_clock_round_trip_ms": _nonnegative(db_clock.get("round_trip_ms")),
            "database_clock_offset_lower_bound_ms": _number(db_clock.get("offset_lower_bound_ms")),
            "database_clock_offset_upper_bound_ms": _number(db_clock.get("offset_upper_bound_ms"))})
        controller_offsets.append(controller_unix - controller_ns / 1_000_000_000)
        controller_times.append(controller_ns)
        if monotonic_ms > 5000 or abs(wall_error_ms) > 250:
            valid = False
    expected_times = sorted(controller_times)
    time_order_valid = len(controller_times) == len(actions) and controller_times == expected_times
    if not time_order_valid:
        valid = False
    return handshakes, valid and len(handshakes) == len(actions), controller_offsets


def _event_times(events: list[dict[str, Any]], name: str) -> list[int]:
    return [event["monotonic_ns"] for event in events
        if isinstance(event, dict) and event.get("event") == name
            and type(event.get("monotonic_ns")) is int and event["monotonic_ns"] >= 0]


def _safe_consumer_events(records: Any) -> dict[str, list[dict[str, Any]]]:
    safe_names = {"consumer_database_commit_returned", "consumer_duplicate_confirmed",
        "consumer_ack_publish_called", "consumer_ack_publish_returned",
        "consumer_ack_publish_exception"}
    result: dict[str, list[dict[str, Any]]] = {}
    for record in records if isinstance(records, list) else []:
        if not isinstance(record, dict):
            continue
        fingerprint = record.get("message_id_sha256")
        raw_events = record.get("consumer_events")
        if (not isinstance(fingerprint, str) or len(fingerprint) != 64
                or any(character not in "0123456789abcdef" for character in fingerprint)
                or not isinstance(raw_events, list)):
            continue
        events = []
        for event in raw_events[:12]:
            if not isinstance(event, dict) or event.get("event") not in safe_names:
                continue
            monotonic_ns = event.get("monotonic_ns")
            safe = {"event": event["event"],
                "monotonic_ns": monotonic_ns if type(monotonic_ns) is int
                    and 0 <= monotonic_ns <= 9_223_372_036_854_775_807 else None}
            duration = _nonnegative(event.get("duration_ms"))
            if duration is not None and duration < 3_600_000:
                safe["duration_ms"] = duration
            return_code = event.get("paho_return_code")
            if type(return_code) is int and -255 <= return_code <= 255:
                safe["paho_return_code"] = return_code
            events.append(safe)
        result[fingerprint] = events
    return result


def _stage_metrics(records: list[dict[str, Any]],
        consumer_trace_records: Any = None) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    intervals: dict[str, list[float]] = {
        "source_to_durable_enqueue_ms": [],
        "durable_enqueue_to_eligible_ms": [],
        "durable_enqueue_to_claim_ms": [],
        "eligible_to_claim_ms": [],
        "claim_to_publish_ms": [],
        "durable_enqueue_to_publish_ms": [],
        "publish_to_broker_puback_ms": [],
        "publish_to_application_ack_ms": [],
        "consumer_commit_to_ack_publish_ms": [],
        "consumer_ack_publish_ms": [],
        "consumer_commit_to_application_ack_ms": [],
        "application_ack_to_sqlite_commit_ms": [],
        "source_to_application_ack_ms": [],
        "source_to_sqlite_ack_commit_ms": [],
    }
    publish_attempt_counts: list[int] = []
    stage_id_counts = {name: 0 for name in STAGE_EVENTS}
    consumer_stage_id_counts = {name: 0 for name in (
        "consumer_database_commit_returned", "consumer_ack_publish_called",
        "consumer_ack_publish_returned")}
    complete_records = 0
    ordered_records = 0
    correlated_ordered_records = 0
    safe_records = []
    consumer_by_id = _safe_consumer_events(consumer_trace_records)
    for record in records:
        fingerprint = record.get("message_id_sha256")
        raw_events = record.get("events")
        if not isinstance(fingerprint, str) or not isinstance(raw_events, list):
            continue
        event_times: dict[str, list[int]] = {name: [] for name in STAGE_EVENTS}
        safe_events = []
        batch_fingerprints = set()
        worker_fingerprints = set()
        observed_lanes = set()
        for event in raw_events:
            if not isinstance(event, dict):
                continue
            event_name = event.get("event")
            monotonic_ns = event.get("monotonic_ns")
            if isinstance(event_name, str) and type(monotonic_ns) is int and monotonic_ns >= 0:
                if event_name in event_times:
                    event_times[event_name].append(monotonic_ns)
                event_fp = event.get("batch_fingerprint")
                if isinstance(event_fp, str) and len(event_fp) == 20 and all(c in "0123456789abcdef" for c in event_fp):
                    batch_fingerprints.add(event_fp)
                lane = event.get("lane")
                if lane in {"live", "history"}:
                    observed_lanes.add(lane)
                context = event.get("context")
                worker_fp = context.get("worker_fingerprint") if isinstance(context, dict) else None
                if isinstance(worker_fp, str) and len(worker_fp) == 20 and all(c in "0123456789abcdef" for c in worker_fp):
                    worker_fingerprints.add(worker_fp)
                safe_event = {"event": event_name, "monotonic_ns": monotonic_ns}
                duration = _nonnegative(event.get("duration_ms"))
                if duration is not None and duration < 3_600_000:
                    safe_event["duration_ms"] = duration
                if isinstance(event_fp, str) and len(event_fp) == 20 and all(c in "0123456789abcdef" for c in event_fp):
                    safe_event["batch_fingerprint"] = event_fp
                if lane in {"live", "history"}:
                    safe_event["lane"] = lane
                if isinstance(context, dict):
                    safe_context = {}
                    for key in ("batch_index", "batch_size", "lease_active_at_claim",
                            "lease_configured_ms", "lease_remaining_ms", "sqlite_lock_wait_ms",
                            "claim_transaction_ms"):
                        raw = context.get(key)
                        if key in {"batch_index", "batch_size"}:
                            if type(raw) is int and 0 <= raw <= 1_000_000:
                                safe_context[key] = raw
                        elif key == "lease_active_at_claim":
                            if isinstance(raw, bool):
                                safe_context[key] = raw
                        else:
                            number = _nonnegative(raw)
                            if number is not None and number < 3_600_000:
                                safe_context[key] = number
                    if isinstance(worker_fp, str) and worker_fp in worker_fingerprints:
                        safe_context["worker_fingerprint"] = worker_fp
                    if safe_context:
                        safe_event["context"] = safe_context
                safe_events.append(safe_event)
        for name in STAGE_EVENTS:
            if event_times[name]:
                stage_id_counts[name] += 1
        source_ns = min(event_times["source_observed"], default=None)
        durable_ns = min(event_times["durable_enqueue_commit"], default=None)
        eligible_ns = min(event_times["eligible"], default=None)
        claim_ns = min(event_times["claim_commit_complete"], default=None)
        publish_ns = min(event_times["mqtt_publish_started"], default=None)
        first_puback = min((value for value in event_times["mqtt_broker_puback"]
            if type(publish_ns) is int and value >= publish_ns), default=None)
        first_app_ack = min((value for value in event_times["mqtt_application_ack_received"]
            if type(publish_ns) is int and value >= publish_ns), default=None)
        sqlite_ack_ns = min((value for value in event_times["sqlite_ack_commit_complete"]
            if type(first_app_ack) is int and value >= first_app_ack), default=None)
        required_stages = [source_ns, durable_ns, claim_ns, publish_ns,
            first_puback, first_app_ack, sqlite_ack_ns]
        complete = all(value is not None for value in required_stages)
        ordered = complete and all(left <= right
            for left, right in zip(required_stages, required_stages[1:]))
        consumer_events = consumer_by_id.get(fingerprint, [])
        consumer_event_times = {name: [event["monotonic_ns"] for event in consumer_events
            if event.get("event") == name and type(event.get("monotonic_ns")) is int]
            for name in consumer_stage_id_counts}
        consumer_commit_ns = min((value for value in consumer_event_times["consumer_database_commit_returned"]
            if type(source_ns) is int and value >= source_ns
                and (type(first_app_ack) is not int or value <= first_app_ack)), default=None)
        ack_publish_called_ns = min((value for value in consumer_event_times["consumer_ack_publish_called"]
            if type(consumer_commit_ns) is int and value >= consumer_commit_ns
                and (type(first_app_ack) is not int or value <= first_app_ack)), default=None)
        ack_publish_returned_ns = min((value for value in consumer_event_times["consumer_ack_publish_returned"]
            if type(ack_publish_called_ns) is int and value >= ack_publish_called_ns
                and (type(first_app_ack) is not int or value <= first_app_ack)), default=None)
        for name in consumer_stage_id_counts:
            if consumer_event_times[name]:
                consumer_stage_id_counts[name] += 1
        consumer_ordered = (type(consumer_commit_ns) is int
            and type(ack_publish_called_ns) is int and type(ack_publish_returned_ns) is int
            and type(first_app_ack) is int and type(sqlite_ack_ns) is int
            and consumer_commit_ns <= ack_publish_called_ns <= ack_publish_returned_ns
                <= first_app_ack <= sqlite_ack_ns)
        if complete:
            complete_records += 1
            if ordered:
                ordered_records += 1
            if ordered and consumer_ordered:
                correlated_ordered_records += 1
        def add_interval(name: str, start: int | None, end: int | None) -> None:
            if type(start) is int and type(end) is int and end >= start:
                intervals[name].append((end - start) / 1_000_000)
        add_interval("source_to_durable_enqueue_ms", source_ns, durable_ns)
        add_interval("durable_enqueue_to_eligible_ms", durable_ns, eligible_ns)
        add_interval("durable_enqueue_to_claim_ms", durable_ns, claim_ns)
        add_interval("eligible_to_claim_ms", eligible_ns, claim_ns)
        add_interval("claim_to_publish_ms", claim_ns, publish_ns)
        add_interval("durable_enqueue_to_publish_ms", durable_ns, publish_ns)
        add_interval("source_to_application_ack_ms", source_ns, first_app_ack)
        add_interval("source_to_sqlite_ack_commit_ms", source_ns, sqlite_ack_ns)
        add_interval("application_ack_to_sqlite_commit_ms", first_app_ack, sqlite_ack_ns)
        add_interval("publish_to_broker_puback_ms", publish_ns, first_puback)
        add_interval("publish_to_application_ack_ms", publish_ns, first_app_ack)
        add_interval("consumer_commit_to_ack_publish_ms", consumer_commit_ns, ack_publish_called_ns)
        add_interval("consumer_ack_publish_ms", ack_publish_called_ns, ack_publish_returned_ns)
        add_interval("consumer_commit_to_application_ack_ms", consumer_commit_ns, first_app_ack)
        publish_attempt_counts.append(len(event_times["mqtt_publish_started"]))
        batch_fp = next(iter(batch_fingerprints)) if len(batch_fingerprints) == 1 else None
        worker_fp = next(iter(worker_fingerprints)) if len(worker_fingerprints) == 1 else None
        lane = next(iter(observed_lanes)) if len(observed_lanes) == 1 else None
        safe_records.append({"message_id_sha256": fingerprint,
            "complete_required_stages": complete, "ordered_required_stages": ordered,
            "consumer_stages_correlated": consumer_ordered,
            "batch_fingerprint": batch_fp, "worker_fingerprint": worker_fp, "lane": lane,
            "events": safe_events,
            "consumer_events": consumer_events[:12]})
    metrics = {name: _stats(values) for name, values in intervals.items()}
    return {"stage_id_counts": stage_id_counts,
        "consumer_stage_id_counts": consumer_stage_id_counts,
        "complete_required_stage_count": complete_records,
        "ordered_required_stage_count": ordered_records,
        "fully_correlated_ordered_stage_count": correlated_ordered_records,
        "publish_attempts_per_id": _stats(publish_attempt_counts),
        "intervals_ms": metrics}, safe_records


def _batch_scheduling_summary(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Correlate every batch attempt without treating a per-call lease owner as a worker ID."""
    grouped: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    attempts_by_id: dict[str, list[tuple[int, tuple[str, str, str, int]]]] = {}
    for record in records:
        fingerprint = record.get("message_id_sha256")
        events = record.get("events") if isinstance(record.get("events"), list) else []
        durable_ns = min(_event_times(events, "durable_enqueue_commit"), default=None)
        attempts_by_batch: dict[str, list[tuple[int, tuple[str, str, str, int]]]] = {}
        for event in events:
            if not isinstance(event, dict) or event.get("event") != "claim_commit_complete":
                continue
            batch_fp = event.get("batch_fingerprint")
            context = event.get("context") if isinstance(event.get("context"), dict) else {}
            worker_fp = context.get("worker_fingerprint")
            lane = event.get("lane") or record.get("lane")
            claim_ns = event.get("monotonic_ns")
            if (not isinstance(fingerprint, str) or not isinstance(batch_fp, str)
                    or not isinstance(worker_fp, str) or lane not in {"live", "history"}
                    or type(claim_ns) is not int):
                continue
            key = (batch_fp, worker_fp, lane, claim_ns)
            attempts_by_batch.setdefault(batch_fp, []).append((claim_ns, key))
            group = grouped.setdefault(key, {"worker_fingerprint": worker_fp,
                "batch_fingerprint": batch_fp, "lane": lane, "messages": {},
                "batch_size": context.get("batch_size")
                    if type(context.get("batch_size")) is int else None})
            message = group["messages"].setdefault(fingerprint, {
                "durable_ns": durable_ns, "claim_ns": claim_ns,
                "publish_ns": None, "application_ack_ns": None})
            if type(message.get("claim_ns")) is not int or claim_ns < message["claim_ns"]:
                message["claim_ns"] = claim_ns
            attempts_by_id.setdefault(fingerprint, []).append((claim_ns, key))

        for event in events:
            if not isinstance(event, dict):
                continue
            batch_fp = event.get("batch_fingerprint")
            stamp = event.get("monotonic_ns")
            if not isinstance(batch_fp, str) or type(stamp) is not int:
                continue
            candidates = [item for item in attempts_by_batch.get(batch_fp, [])
                if item[0] <= stamp]
            if not candidates:
                continue
            key = max(candidates, key=lambda item: item[0])[1]
            group = grouped[key]
            message = group["messages"].get(fingerprint)
            if message is None:
                continue
            if event.get("event") == "mqtt_publish_started":
                if type(message.get("publish_ns")) is not int or stamp < message["publish_ns"]:
                    message["publish_ns"] = stamp
            elif event.get("event") == "mqtt_application_ack_received":
                if (type(message.get("application_ack_ns")) is not int
                        or stamp < message["application_ack_ns"]):
                    message["application_ack_ns"] = stamp

    first_attempt_by_id = {}
    for fingerprint, attempts in attempts_by_id.items():
        if attempts:
            first_attempt_by_id[fingerprint] = min(attempts, key=lambda item: item[0])[1]

    batches = []
    for key, group in grouped.items():
        messages = group["messages"]
        claims = [item["claim_ns"] for item in messages.values()
            if type(item.get("claim_ns")) is int]
        if not claims:
            continue
        acknowledged = [item["application_ack_ns"] for item in messages.values()
            if type(item.get("application_ack_ns")) is int]
        first_attempt_messages = [item for fingerprint, item in messages.items()
            if first_attempt_by_id.get(fingerprint) == key]
        batches.append({"worker_fingerprint": group["worker_fingerprint"],
            "batch_fingerprint": group["batch_fingerprint"], "lane": group["lane"],
            "observed_message_count": len(messages), "batch_size": group["batch_size"],
            "first_attempt_message_count": len(first_attempt_messages),
            "acknowledged_message_count": len(acknowledged),
            "missing_correlated_ack_message_count": max(0, len(messages) - len(acknowledged)),
            "first_durable_ns": min((item["durable_ns"] for item in first_attempt_messages
                if type(item.get("durable_ns")) is int), default=None),
            "first_claim_ns": min(claims),
            "first_publish_ns": min((item["publish_ns"] for item in messages.values()
                if type(item.get("publish_ns")) is int), default=None),
            "slowest_application_ack_ns": max(acknowledged, default=None),
            "first_attempt_durable_ns": [item["durable_ns"] for item in first_attempt_messages
                if type(item.get("durable_ns")) is int]})
    live_batches = sorted((batch for batch in batches if batch["lane"] == "live"),
        key=lambda item: item["first_claim_ns"])
    comparisons = []
    overlap_ms = []
    post_ack_claim_ms = []
    delayed_message_count = 0
    same_owner_adjacent_pair_count = 0
    for earlier, later in zip(live_batches, live_batches[1:]):
        if earlier["worker_fingerprint"] == later["worker_fingerprint"]:
            same_owner_adjacent_pair_count += 1
        slowest_ack = earlier["slowest_application_ack_ns"]
        claim_ns = later["first_claim_ns"]
        if type(slowest_ack) is not int or type(claim_ns) is not int:
            continue
        fresh_durable = later["first_attempt_durable_ns"]
        durable_before_ack = [stamp for stamp in fresh_durable
            if type(stamp) is int and stamp < slowest_ack]
        if durable_before_ack and claim_ns >= slowest_ack:
            delayed_message_count += len(durable_before_ack)
            overlap_values = [(slowest_ack - stamp) / 1_000_000 for stamp in durable_before_ack]
            overlap_ms.extend(overlap_values)
            post_ack = max(0.0, (claim_ns - slowest_ack) / 1_000_000)
            post_ack_claim_ms.append(post_ack)
            comparisons.append({"earlier_batch_fingerprint": earlier["batch_fingerprint"],
                "earlier_worker_fingerprint": earlier["worker_fingerprint"],
                "earlier_observed_message_count": earlier["observed_message_count"],
                "earlier_batch_size": earlier["batch_size"],
                "earlier_correlated_ack_count": earlier["acknowledged_message_count"],
                "earlier_missing_correlated_ack_count": earlier["missing_correlated_ack_message_count"],
                "later_batch_fingerprint": later["batch_fingerprint"],
                "later_worker_fingerprint": later["worker_fingerprint"],
                "later_first_attempt_message_count": later["first_attempt_message_count"],
                "later_fresh_messages_durable_before_prior_slowest_ack": len(durable_before_ack),
                "later_batch_claim_at_or_after_prior_slowest_ack": True,
                "fresh_message_overlap_before_prior_slowest_ack_ms": _stats(overlap_values),
                "claim_after_prior_slowest_ack_ms": round(post_ack, 3)})
    return {"available": bool(live_batches),
        "eligibility_basis": "durable_enqueue_commit; new live rows are immediately claimable",
        "worker_fingerprint_semantics": "per_attempt_lease_owner; not a stable sender-process identity",
        "pairing_basis": "adjacent live batch claims on the same Gateway monotonic clock",
        "observed_live_batch_count": len(live_batches),
        "same_lease_owner_adjacent_live_batch_pair_count": same_owner_adjacent_pair_count,
        "later_eligible_live_batch_delayed_until_prior_slowest_ack_count": len(comparisons),
        "later_eligible_live_message_count": delayed_message_count,
        "eligible_before_prior_slowest_ack_overlap_ms": _stats(overlap_ms),
        "claim_after_prior_slowest_ack_ms": _stats(post_ack_claim_ms),
        "batches": [{key: value for key, value in batch.items()
            if key != "first_attempt_durable_ns"} for batch in live_batches[:32]],
        "sampled_pairs": comparisons[:32],
        "interpretation": ("serialized_sender_wait_candidate_observed" if comparisons
            else "insufficient_batch_overlap_to_attribute_sender_wait")}

def build_remote_latency_evidence(*, controller: dict[str, Any] | None,
        final_sequence_count: int | None, transaction_rows: list[dict[str, Any]] | None,
        active_duration_seconds: float | None, workdir: Path, cli_report: dict[str, Any],
        machine_ids: tuple[str, ...]) -> dict[str, Any]:
    """Build bounded, allowlisted evidence; raw message IDs and connection strings never leave SQLite."""
    controller = controller if isinstance(controller, dict) else {}
    rows = transaction_rows if isinstance(transaction_rows, list) else []
    sidecar_path = workdir / "remote-latency-window-private.json"
    try:
        sidecar = json.loads(sidecar_path.read_text(encoding="utf-8")) if sidecar_path.is_file() else {}
    except (OSError, ValueError, TypeError):
        sidecar = {}
    readiness_sidecar = sidecar.get("readiness") if isinstance(sidecar, dict) else {}
    readiness_sidecar = readiness_sidecar if isinstance(readiness_sidecar, dict) else {}
    raw_trace_reset = sidecar.get("sustained_stage_trace_reset") if isinstance(sidecar, dict) else None
    raw_trace_reset = raw_trace_reset if isinstance(raw_trace_reset, dict) else {}

    def bounded_count(value: Any, maximum: int) -> int | None:
        return value if type(value) is int and 0 <= value <= maximum else None

    trace_reset_message_count = bounded_count(raw_trace_reset.get("cleared_message_count"), 128)
    trace_reset_event_count = bounded_count(raw_trace_reset.get("cleared_event_count"), 128 * 12)
    trace_reset_summary = {
        "attempted": raw_trace_reset.get("attempted") is True,
        "enabled": raw_trace_reset.get("enabled") is True,
        "message_limit": raw_trace_reset.get("message_limit")
            if type(raw_trace_reset.get("message_limit")) is int
                and raw_trace_reset["message_limit"] == 128 else None,
        "event_limit_per_message": raw_trace_reset.get("event_limit_per_message")
            if type(raw_trace_reset.get("event_limit_per_message")) is int
                and raw_trace_reset["event_limit_per_message"] == 12 else None,
        "cleared_message_count": trace_reset_message_count,
        "cleared_event_count": trace_reset_event_count,
    }
    trace_reset_summary["verified"] = (
        trace_reset_summary["attempted"] is True
        and trace_reset_summary["enabled"] is True
        and trace_reset_summary["message_limit"] == 128
        and trace_reset_summary["event_limit_per_message"] == 12
        and trace_reset_message_count is not None
        and trace_reset_event_count is not None)

    start_ack = controller.get("start_ack")
    stop_ack = controller.get("stop_ack")
    readiness_start_ack = controller.get("readiness_start_ack")
    readiness_stop_ack = controller.get("readiness_stop_ack")
    start_ns = start_ack.get("controller_monotonic_ns") if isinstance(start_ack, dict) else None
    stop_ns = stop_ack.get("controller_monotonic_ns") if isinstance(stop_ack, dict) else None
    readiness_start_ns = (readiness_start_ack.get("controller_monotonic_ns")
        if isinstance(readiness_start_ack, dict) else None)
    readiness_stop_ns = (readiness_stop_ack.get("controller_monotonic_ns")
        if isinstance(readiness_stop_ack, dict) else None)
    sustained_sequence_start = start_ack.get("sequence_count_before") if isinstance(start_ack, dict) else None
    readiness_sequence_start = (readiness_start_ack.get("sequence_count_before")
        if isinstance(readiness_start_ack, dict) else None)
    readiness_sequence_stop = (readiness_stop_ack.get("sequence_count_after")
        if isinstance(readiness_stop_ack, dict) else None)
    sustained_sequence_stop = (stop_ack.get("sequence_count_after")
        if isinstance(stop_ack, dict) else None)
    sustained_attempts = (final_sequence_count - sustained_sequence_start
        if type(final_sequence_count) is int and type(sustained_sequence_start) is int
            and final_sequence_count >= sustained_sequence_start else None)
    if type(sustained_sequence_stop) is int and type(sustained_sequence_start) is int:
        sustained_attempts = sustained_sequence_stop - sustained_sequence_start
    readiness_attempts = (readiness_sequence_stop - readiness_sequence_start
        if type(readiness_sequence_stop) is int and type(readiness_sequence_start) is int
            and readiness_sequence_stop >= readiness_sequence_start else None)

    sustained_trace = sqlite_mqtt_remote_latency_stage_trace(workdir / "gateway-mqtt.sqlite3",
        start_monotonic_ns=start_ns if type(start_ns) is int else -1,
        stop_monotonic_ns=stop_ns if type(stop_ns) is int else -1)
    readiness_capture_start_ns = readiness_sidecar.get("capture_start_monotonic_ns")
    readiness_capture_stop_ns = readiness_sidecar.get("capture_stop_monotonic_ns")
    readiness_trace = sqlite_mqtt_remote_latency_stage_trace(workdir / "gateway-mqtt.sqlite3",
        start_monotonic_ns=(readiness_capture_start_ns
            if type(readiness_capture_start_ns) is int else -1),
        stop_monotonic_ns=(readiness_capture_stop_ns
            if type(readiness_capture_stop_ns) is int else -1))

    def _queue_summary(raw_samples: Any, sample_failures: Any) -> dict[str, Any]:
        samples = ([item for item in raw_samples[:600] if isinstance(item, dict)]
            if isinstance(raw_samples, list) else [])
        sample_times = [item.get("sampled_monotonic_ns") for item in samples
            if type(item.get("sampled_monotonic_ns")) is int and item["sampled_monotonic_ns"] >= 0]
        sample_times = sorted(set(sample_times))
        coverage = ((sample_times[-1] - sample_times[0]) / 1e9
            if len(sample_times) >= 2 else None)
        summary = {"sample_count": len(samples),
            "sample_failures": sample_failures if type(sample_failures) is int
                and sample_failures >= 0 else None,
            "coverage_seconds": round(coverage, 3) if coverage is not None else None,
            "counts": {}, "ages_seconds": {}, "measurements": [],
            "source_delta": None, "application_ack_delta": None,
            "source_throughput_per_second": None,
            "application_ack_throughput_per_second": None}
        for key in QUEUE_COUNT_KEYS:
            summary["counts"][key] = _stats([item.get(key) for item in samples])
        for key in QUEUE_AGE_KEYS:
            summary["ages_seconds"][key] = _stats([item.get(key) for item in samples])
        if len(samples) >= 2 and coverage is not None and coverage > 0:
            ordered_samples = sorted((item for item in samples
                if type(item.get("sampled_monotonic_ns")) is int),
                key=lambda item: item["sampled_monotonic_ns"])
            if len(ordered_samples) >= 2:
                first, last = ordered_samples[0], ordered_samples[-1]
                source_first, source_last = first.get("live_source_count"), last.get("live_source_count")
                ack_first, ack_last = first.get("live_application_ack_count"), last.get("live_application_ack_count")
                elapsed = (last["sampled_monotonic_ns"] - first["sampled_monotonic_ns"]) / 1e9
                if (type(source_first) is int and type(source_last) is int
                        and source_last >= source_first and elapsed > 0):
                    summary["source_delta"] = source_last - source_first
                    summary["source_throughput_per_second"] = round((source_last - source_first) / elapsed, 3)
                if (type(ack_first) is int and type(ack_last) is int
                        and ack_last >= ack_first and elapsed > 0):
                    summary["application_ack_delta"] = ack_last - ack_first
                    summary["application_ack_throughput_per_second"] = round((ack_last - ack_first) / elapsed, 3)
        for item in samples:
            summary["measurements"].append({
                "sampled_monotonic_ns": (item.get("sampled_monotonic_ns")
                    if type(item.get("sampled_monotonic_ns")) is int
                        and item["sampled_monotonic_ns"] >= 0 else None),
                "counts": {key: (item.get(key) if type(item.get(key)) is int
                    and 0 <= item[key] <= 1_000_000_000 else None) for key in QUEUE_COUNT_KEYS},
                "ages_seconds": {key: _nonnegative(item.get(key)) for key in QUEUE_AGE_KEYS},
            })
        return summary

    def _health_summary(raw_samples: Any) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        safe_samples = []
        for raw in raw_samples[:48] if isinstance(raw_samples, list) else []:
            if not isinstance(raw, dict):
                continue
            timing = raw.get("persistence_timing")
            safe_samples.append({
                "available": raw.get("available") is True,
                "observed_monotonic_ns": (raw.get("observed_monotonic_ns")
                    if type(raw.get("observed_monotonic_ns")) is int
                        and raw["observed_monotonic_ns"] >= 0 else None),
                "sampled_unix_seconds": _nonnegative(raw.get("sampled_unix_seconds")),
                "sample_age_seconds": _nonnegative(raw.get("sample_age_seconds")),
                "api_process_alive": raw.get("api_process_alive")
                    if isinstance(raw.get("api_process_alive"), bool) else None,
                "gateway_process_alive": raw.get("gateway_process_alive")
                    if isinstance(raw.get("gateway_process_alive"), bool) else None,
                "enabled": raw.get("enabled") if isinstance(raw.get("enabled"), bool) else None,
                "connected": raw.get("connected") if isinstance(raw.get("connected"), bool) else None,
                "network_loop_alive": raw.get("network_loop_alive")
                    if isinstance(raw.get("network_loop_alive"), bool) else None,
                "worker_count": raw.get("worker_count") if type(raw.get("worker_count")) is int
                    and 0 <= raw["worker_count"] <= 1_000_000_000 else None,
                "workers_alive": raw.get("workers_alive") if type(raw.get("workers_alive")) is int
                    and 0 <= raw["workers_alive"] <= 1_000_000_000 else None,
                "active_workers": raw.get("active_workers") if type(raw.get("active_workers")) is int
                    and 0 <= raw["active_workers"] <= 1_000_000_000 else None,
                "pool_size": raw.get("pool_size") if type(raw.get("pool_size")) is int
                    and 0 <= raw["pool_size"] <= 1_000_000_000 else None,
                "max_overflow": raw.get("max_overflow") if type(raw.get("max_overflow")) is int
                    and 0 <= raw["max_overflow"] <= 1_000_000_000 else None,
                "pool_checked_out": raw.get("pool_checked_out") if type(raw.get("pool_checked_out")) is int
                    and 0 <= raw["pool_checked_out"] <= 1_000_000_000 else None,
                "peak_checked_out_connections": raw.get("peak_checked_out_connections")
                    if type(raw.get("peak_checked_out_connections")) is int
                        and 0 <= raw["peak_checked_out_connections"] <= 1_000_000_000 else None,
                "peak_overflow": raw.get("peak_overflow") if type(raw.get("peak_overflow")) is int
                    and 0 <= raw["peak_overflow"] <= 1_000_000_000 else None,
                "persist_batch_count": raw.get("persist_batch_count")
                    if type(raw.get("persist_batch_count")) is int
                        and 0 <= raw["persist_batch_count"] <= 1_000_000_000 else None,
                "persist_message_count": raw.get("persist_message_count")
                    if type(raw.get("persist_message_count")) is int
                        and 0 <= raw["persist_message_count"] <= 1_000_000_000 else None,
                "persist_failure_count": raw.get("persist_failure_count")
                    if type(raw.get("persist_failure_count")) is int
                        and 0 <= raw["persist_failure_count"] <= 1_000_000_000 else None,
                "persistence_timing_window_batches": (raw.get("persistence_timing_window_batches")
                    if type(raw.get("persistence_timing_window_batches")) is int
                        and raw["persistence_timing_window_batches"] >= 0 else None),
                "persistence_timing": _safe_timing(timing),
            })
        observed = [item["observed_monotonic_ns"] for item in safe_samples
            if type(item.get("observed_monotonic_ns")) is int]
        coverage = (max(observed) - min(observed)) / 1e9 if len(observed) >= 2 else None
        active_workers = [item.get("active_workers") for item in safe_samples
            if type(item.get("active_workers")) is int]
        utilization = [min(100.0, item["active_workers"] * 100.0 / item["worker_count"])
            for item in safe_samples if type(item.get("active_workers")) is int
                and type(item.get("worker_count")) is int and item["worker_count"] > 0]
        checked_out = [item.get("pool_checked_out") for item in safe_samples
            if type(item.get("pool_checked_out")) is int]
        peak_checked_out = [item.get("peak_checked_out_connections") for item in safe_samples
            if type(item.get("peak_checked_out_connections")) is int]
        timing_sample_count = sum(1 for item in safe_samples
            if item.get("available") is True and isinstance(item.get("persistence_timing"), dict)
                and item["persistence_timing"])
        timing_samples = {}
        for name in ("batch_wall_ms", "db_transaction_ms", "transaction_execution_ms",
                     "commit_ms", "pool_acquisition_ms", "advisory_lock_wait_ms",
                     "snapshot_lock_wait_ms"):
            sample_maxes = [item["persistence_timing"][name].get("max")
                for item in safe_samples if isinstance(item.get("persistence_timing"), dict)
                    and isinstance(item["persistence_timing"].get(name), dict)
                    and _nonnegative(item["persistence_timing"][name].get("max")) is not None]
            timing_samples[name] = _stats(sample_maxes)
        summary = {
            "sample_count": len(safe_samples),
            "available_sample_count": sum(1 for item in safe_samples if item.get("available") is True),
            "fresh_sample_count": sum(1 for item in safe_samples if item.get("available") is True
                and isinstance(item.get("sample_age_seconds"), (int, float))
                and item["sample_age_seconds"] <= 2.0),
            "api_process_alive_sample_count": sum(1 for item in safe_samples
                if item.get("api_process_alive") is True),
            "gateway_process_alive_sample_count": sum(1 for item in safe_samples
                if item.get("gateway_process_alive") is True),
            "transaction_timing_sample_count": timing_sample_count,
            "coverage_seconds": round(coverage, 3) if coverage is not None else None,
            "worker_utilization": {
                "active_workers": _stats(active_workers),
                "configured_worker_count": max((item.get("worker_count") or 0 for item in safe_samples), default=0) or None,
                "utilization_percent": _stats(utilization),
            },
            "connection_occupancy": {
                "pool_checked_out": _stats(checked_out),
                "peak_checked_out_connections": max(peak_checked_out) if peak_checked_out else None,
                "pool_size": max((item.get("pool_size") or 0 for item in safe_samples), default=0) or None,
                "max_overflow": max((item.get("max_overflow") or 0 for item in safe_samples), default=0),
            },
            "sampled_transaction_timing_max_ms": timing_samples,
        }
        return summary, safe_samples

    def _database_activity_summary(phase: str) -> dict[str, Any]:
        raw = controller.get("database_activity_samples")
        candidates = [item for item in raw[:600] if isinstance(item, dict)
            and item.get("phase") == phase] if isinstance(raw, list) else []
        keys = ("runtime_connection_count", "active_query_count", "open_transaction_count",
            "pg_sleep_waiter_count", "lock_waiter_count", "granted_lock_count", "waiting_lock_count")
        clean_samples = []
        for item in candidates:
            clean = {"phase": phase,
                "sampled_monotonic_ns": item.get("sampled_monotonic_ns")
                    if type(item.get("sampled_monotonic_ns")) is int
                        and item["sampled_monotonic_ns"] >= 0 else None}
            for key in keys:
                value = item.get(key)
                clean[key] = value if type(value) is int and 0 <= value <= 1_000_000_000 else None
            age = _nonnegative(item.get("max_transaction_age_seconds"))
            clean["max_transaction_age_seconds"] = age if age is not None and age < 3_600_000 else None
            clean_samples.append(clean)
        times = sorted(item["sampled_monotonic_ns"] for item in clean_samples
            if type(item.get("sampled_monotonic_ns")) is int)
        return {"sample_count": len(clean_samples),
            "sample_failures": controller.get("database_activity_sample_failures")
                if type(controller.get("database_activity_sample_failures")) is int
                    and controller["database_activity_sample_failures"] >= 0 else None,
            "coverage_seconds": round((times[-1] - times[0]) / 1e9, 3) if len(times) >= 2 else None,
            "metrics": {key: _stats([item.get(key) for item in clean_samples]) for key in keys},
            "max_transaction_age_seconds": _stats([item.get("max_transaction_age_seconds")
                for item in clean_samples]),
            "samples": clean_samples}

    def _phase_delay_summary(phase: str, invocation_count: int | None) -> dict[str, Any]:
        phase_rows = [row for row in rows if isinstance(row, dict) and row.get("phase") == phase]
        requested = [row.get("requested_delay_ms") for row in phase_rows]
        observed = [row.get("observed_sleep_ms") for row in phase_rows]
        requested_valid = bool(phase_rows) and all(type(value) is int
            and REMOTE_LATENCY_MIN_MS <= value <= REMOTE_LATENCY_MAX_MS for value in requested)
        return {"requested_ms": _stats(requested),
            "observed_sleep_ms": _stats(observed),
            "trigger_invocation_count": invocation_count,
            "committed_delayed_transaction_count": len(phase_rows),
            "requested_values_within_1800_3000_ms": requested_valid}

    manifest, manifest_read_ok = _read_manifest_fingerprints(
        workdir / "mqtt-live-source-manifest.jsonl", machine_ids)
    consumer_trace_for_readiness = readiness_sidecar.get("stage_trace")
    consumer_trace_for_readiness = (consumer_trace_for_readiness.get("records", [])
        if isinstance(consumer_trace_for_readiness, dict) else [])
    consumer_trace_for_sustained = sidecar.get("sustained_stage_trace")
    consumer_trace_for_sustained = (consumer_trace_for_sustained.get("records", [])
        if isinstance(consumer_trace_for_sustained, dict) else [])

    def _summarize_stage_trace(trace: dict[str, Any], consumer_records: Any):
        stage_metrics, safe_records = _stage_metrics(trace.get("records", []), consumer_records)
        fingerprints = set(trace.get("source_message_id_sha256s", []))
        selected_manifest = fingerprints & set(manifest)
        by_machine = {str(index + 1): 0 for index in range(len(machine_ids))}
        complete_by_machine = {str(index + 1): 0 for index in range(len(machine_ids))}
        ordered_by_machine = {str(index + 1): 0 for index in range(len(machine_ids))}
        correlated_by_machine = {str(index + 1): 0 for index in range(len(machine_ids))}
        for fingerprint in selected_manifest:
            slot, _source_epoch = manifest[fingerprint]
            by_machine[str(slot)] += 1
        for record in safe_records:
            assignment = manifest.get(record.get("message_id_sha256"))
            if assignment is None:
                continue
            slot = str(assignment[0])
            if record.get("complete_required_stages") is True:
                complete_by_machine[slot] += 1
            if record.get("ordered_required_stages") is True:
                ordered_by_machine[slot] += 1
            if record.get("consumer_stages_correlated") is True:
                correlated_by_machine[slot] += 1
        wall_deltas = []
        records_by_fp = {item.get("message_id_sha256"): item for item in trace.get("records", [])
            if isinstance(item, dict)}
        for fingerprint in selected_manifest:
            _slot, source_epoch = manifest[fingerprint]
            if source_epoch is None:
                continue
            record = records_by_fp.get(fingerprint)
            source_event = (next((event for event in record.get("events", [])
                if isinstance(event, dict) and event.get("event") == "source_observed"), None)
                if isinstance(record, dict) else None)
            source_unix = (_number(source_event.get("recorded_at_unix_seconds"))
                if isinstance(source_event, dict) else None)
            if source_unix is not None:
                wall_deltas.append(abs(source_unix - source_epoch) * 1000)
        return {"available": trace.get("available") is True,
            "selected_source_ids": trace.get("selected_message_count"),
            "source_ids_truncated": trace.get("source_ids_truncated") is True,
            "truncated_event_message_count": trace.get("truncated_event_message_count"),
            "source_observation_event_count": trace.get("source_observation_event_count"),
            "source_manifest_read_succeeded": manifest_read_ok,
            "source_manifest_id_match_count": len(selected_manifest),
            "source_manifest_missing_id_count": max(0, len(fingerprints) - len(selected_manifest)),
            "source_manifest_wall_delta_ms": _stats(wall_deltas),
            "source_observations_by_machine_slot": by_machine,
            "complete_required_stages_by_machine_slot": complete_by_machine,
            "ordered_required_stages_by_machine_slot": ordered_by_machine,
            "fully_correlated_ordered_stages_by_machine_slot": correlated_by_machine,
            "all_three_machines_fully_correlated": len(machine_ids) == 3
                and all(correlated_by_machine[str(i)] > 0 for i in range(1, 4)),
            "all_three_machines_observed": len(machine_ids) == 3
                and all(by_machine[str(i)] > 0 for i in range(1, 4)),
            "all_three_machines_completed": len(machine_ids) == 3
                and all(complete_by_machine[str(i)] > 0 for i in range(1, 4)),
            "all_three_machines_ordered": len(machine_ids) == 3
                and all(ordered_by_machine[str(i)] > 0 for i in range(1, 4)),
            **stage_metrics,
            "records": safe_records}

    sustained_stages = _summarize_stage_trace(sustained_trace, consumer_trace_for_sustained)
    readiness_stages = _summarize_stage_trace(readiness_trace, consumer_trace_for_readiness)
    sustained_stages["batch_scheduling"] = _batch_scheduling_summary(sustained_stages["records"])
    readiness_stages["batch_scheduling"] = _batch_scheduling_summary(readiness_stages["records"])

    raw_readiness_samples = readiness_sidecar.get("queue_samples")
    readiness_queue = _queue_summary(raw_readiness_samples,
        readiness_sidecar.get("queue_sample_failures"))
    raw_sustained_queue = sidecar.get("queue_samples") if isinstance(sidecar, dict) else None
    sustained_queue = _queue_summary(raw_sustained_queue,
        sidecar.get("queue_sample_failures") if isinstance(sidecar, dict) else None)
    readiness_api_summary, readiness_api_samples = _health_summary(
        readiness_sidecar.get("api_health_samples"))
    sustained_api_summary, sustained_api_samples = _health_summary(
        sidecar.get("api_health_samples") if isinstance(sidecar, dict) else None)
    readiness_db_activity = _database_activity_summary("readiness")
    sustained_db_activity = _database_activity_summary("sustained")
    readiness_delay = _phase_delay_summary("readiness", readiness_attempts)
    sustained_delay = _phase_delay_summary("sustained", sustained_attempts)
    raw_delay_profiles = controller.get("phase_delay_ranges_ms")
    safe_delay_profiles = {}
    for phase in ("readiness", "sustained"):
        raw_profile = raw_delay_profiles.get(phase) if isinstance(raw_delay_profiles, dict) else None
        if not isinstance(raw_profile, dict):
            continue
        minimum = raw_profile.get("minimum")
        maximum = raw_profile.get("maximum")
        if (type(minimum) is int and type(maximum) is int
                and REMOTE_LATENCY_MIN_MS <= minimum <= maximum <= REMOTE_LATENCY_MAX_MS):
            safe_delay_profiles[phase] = {"minimum": minimum, "maximum": maximum}

    handshakes, handshake_valid, controller_offsets = _handshake_summary(controller)
    db_clock_samples = []
    for item in controller.get("clock_samples", []) if isinstance(controller.get("clock_samples"), list) else []:
        if not isinstance(item, dict) or item.get("phase") not in {
                "readiness_start", "readiness_stop", "start", "stop"}:
            continue
        db_clock_samples.append({"phase": item["phase"],
            "round_trip_ms": _nonnegative(item.get("round_trip_ms")),
            "offset_lower_bound_ms": _number(item.get("offset_lower_bound_ms")),
            "offset_upper_bound_ms": _number(item.get("offset_upper_bound_ms"))})
    db_clock_bounds = [max(abs(item["offset_lower_bound_ms"]), abs(item["offset_upper_bound_ms"]))
        for item in db_clock_samples
        if item["offset_lower_bound_ms"] is not None and item["offset_upper_bound_ms"] is not None]
    expected_db_phases = ["readiness_start", "readiness_stop", "start", "stop"]
    database_clock_comparable = (len(db_clock_samples) == len(expected_db_phases)
        and len(db_clock_bounds) == len(expected_db_phases)
        and [item["phase"] for item in db_clock_samples] == expected_db_phases
        and all(item["round_trip_ms"] is not None
            and item["offset_lower_bound_ms"] is not None
            and item["offset_upper_bound_ms"] is not None
            and item["offset_lower_bound_ms"] <= item["offset_upper_bound_ms"]
            and item["offset_upper_bound_ms"] - item["offset_lower_bound_ms"]
                <= item["round_trip_ms"] + 2.0 for item in db_clock_samples)
        and max(db_clock_bounds) <= 250)
    gateway_offsets = []
    for trace in (readiness_trace, sustained_trace):
        for record in trace.get("records", []) if isinstance(trace.get("records"), list) else []:
            for event in (record.get("events", []) if isinstance(record, dict)
                    and isinstance(record.get("events"), list) else []):
                monotonic_ns = event.get("monotonic_ns") if isinstance(event, dict) else None
                recorded_at = _number(event.get("recorded_at_unix_seconds")) if isinstance(event, dict) else None
                if type(monotonic_ns) is int and monotonic_ns >= 0 and recorded_at is not None:
                    gateway_offsets.append(recorded_at - monotonic_ns / 1_000_000_000)
    gateway_controller_offset_error_ms = None
    if gateway_offsets and controller_offsets:
        gateway_mid = sorted(gateway_offsets)[len(gateway_offsets) // 2]
        controller_mid = sorted(controller_offsets)[len(controller_offsets) // 2]
        gateway_controller_offset_error_ms = abs(gateway_mid - controller_mid) * 1000
    gateway_clock_comparable = (gateway_controller_offset_error_ms is not None
        and gateway_controller_offset_error_ms <= 250)
    clock_comparable = handshake_valid and database_clock_comparable and gateway_clock_comparable

    def _safe_timing_boundary(value: Any) -> dict[str, Any] | None:
        if not isinstance(value, dict):
            return None
        return {"persistence_timing": _safe_timing(value.get("persistence_timing")),
            "persistence_timing_window_batches": (value.get("persistence_timing_window_batches")
                if type(value.get("persistence_timing_window_batches")) is int
                    and value["persistence_timing_window_batches"] >= 0 else None),
            "pool_size": value.get("pool_size") if type(value.get("pool_size")) is int
                and value["pool_size"] >= 0 else None,
            "max_overflow": value.get("max_overflow") if type(value.get("max_overflow")) is int
                and value["max_overflow"] >= 0 else None,
            "pool_checked_out": value.get("pool_checked_out") if type(value.get("pool_checked_out")) is int
                and value["pool_checked_out"] >= 0 else None,
            "peak_checked_out_connections": value.get("peak_checked_out_connections")
                if type(value.get("peak_checked_out_connections")) is int
                    and value["peak_checked_out_connections"] >= 0 else None}

    final_queue = cli_report.get("final_queue_measurements")
    if not isinstance(final_queue, dict):
        final_queue = None
    safe_final_queue = ({key: final_queue.get(key) if type(final_queue.get(key)) is int
        and final_queue[key] >= 0 else None for key in (
            "pending", "live_pending", "history_pending", "in_flight", "blocked_pending",
            "failed", "error_queue", "retry_deferred")} if final_queue is not None else None)
    queue_zero = bool(final_queue) and all(type(final_queue.get(key)) is int
        and final_queue[key] == 0 for key in (
            "pending", "live_pending", "history_pending", "in_flight", "blocked_pending",
            "failed", "error_queue", "retry_deferred"))
    raw_scenarios = cli_report.get("scenario_results")
    safe_scenarios = {}
    for name in SCENARIO_NAMES:
        item = raw_scenarios.get(name) if isinstance(raw_scenarios, dict) else None
        safe_scenarios[name] = {
            "status": item.get("status") if isinstance(item, dict)
                and item.get("status") in {"passed", "failed", "blocked", "running", "missing"} else "missing",
            "duration_seconds": _nonnegative(item.get("duration_seconds"))
                if isinstance(item, dict) else None,
        }
    raw_budget = cli_report.get("connection_budget")
    safe_budget = None
    if isinstance(raw_budget, dict):
        budget_keys = ("role_limit", "api_pool_size", "max_overflow", "reserved_connections",
            "planned_total_with_reserve", "peak_runtime_sessions", "runtime_session_sample_count",
            "runtime_session_monitor_error_count", "peak_checked_out_connections", "api_process_count",
            "gateway_direct_database_clients")
        safe_budget = {key: raw_budget.get(key) if type(raw_budget.get(key)) is int
            and raw_budget[key] >= 0 else None for key in budget_keys}
        safe_budget["shared_api_mqtt_engine"] = raw_budget.get("shared_api_mqtt_engine") is True

    readiness_result = readiness_sidecar.get("result")
    readiness_result = readiness_result if isinstance(readiness_result, dict) else {}
    raw_readiness_recovery = readiness_sidecar.get("recovery_capture")
    raw_readiness_recovery = (raw_readiness_recovery
        if isinstance(raw_readiness_recovery, dict) else {})
    recovery_result = raw_readiness_recovery.get("result")
    recovery_result = recovery_result if isinstance(recovery_result, dict) else {}
    recovery_start_ns = raw_readiness_recovery.get("capture_start_monotonic_ns")
    recovery_stop_ns = raw_readiness_recovery.get("capture_stop_monotonic_ns")
    recovery_capture_seconds = ((recovery_stop_ns - recovery_start_ns) / 1e9
        if type(recovery_start_ns) is int and type(recovery_stop_ns) is int
            and recovery_stop_ns >= recovery_start_ns else None)
    recovery_classification = recovery_result.get("classification")
    readiness_recovery_public = {
        "attempted": raw_readiness_recovery.get("attempted")
            if isinstance(raw_readiness_recovery.get("attempted"), bool) else None,
        "wait_succeeded": raw_readiness_recovery.get("wait_succeeded")
            if isinstance(raw_readiness_recovery.get("wait_succeeded"), bool) else None,
        "wait_seconds": _nonnegative(raw_readiness_recovery.get("wait_seconds")),
        "capture_seconds": round(recovery_capture_seconds, 3)
            if recovery_capture_seconds is not None else None,
        "capture_passed": recovery_result.get("readiness_passed")
            if isinstance(recovery_result.get("readiness_passed"), bool) else None,
        "capture_timed_out": recovery_result.get("timed_out")
            if isinstance(recovery_result.get("timed_out"), bool) else None,
        "capture_classification": recovery_classification
            if recovery_classification in {"bounded_live_progress", "diagnostics_unavailable_or_stale",
                "sender_stalled", "application_ack_stalled", "live_backlog_out_of_bounds",
                "queue_has_failed_or_deferred_records", "insufficient_evidence"}
            else "insufficient_evidence" if recovery_result else None,
        "capture_waited_seconds": _nonnegative(recovery_result.get("waited_seconds")),
        "capture_sample_count": (recovery_result.get("sample_count")
            if type(recovery_result.get("sample_count")) is int
                and 0 <= recovery_result["sample_count"] <= 48 else None),
        "capture_peak_oldest_live_pending_age_seconds": _nonnegative(
            recovery_result.get("peak_oldest_live_pending_age_seconds")),
    }
    readiness_capture_seconds = ((readiness_capture_stop_ns - readiness_capture_start_ns) / 1e9
        if type(readiness_capture_start_ns) is int and type(readiness_capture_stop_ns) is int
            and readiness_capture_stop_ns >= readiness_capture_start_ns else None)
    phase_durations = controller.get("phase_durations_seconds")
    readiness_duration = (phase_durations.get("readiness")
        if isinstance(phase_durations, dict) else None)
    sustained_duration = _nonnegative(active_duration_seconds)
    steady_duration = _nonnegative(cli_report.get("steady_workload_duration_seconds"))
    machine_count = (cli_report.get("machine_count")
        if type(cli_report.get("machine_count")) is int and cli_report["machine_count"] >= 0 else None)
    poll_interval = _nonnegative(cli_report.get("configured_sample_interval_seconds"))
    readiness_public = {
        "activation_window_seconds": _nonnegative(readiness_duration),
        "readiness_capture_seconds": round(readiness_capture_seconds, 3)
            if readiness_capture_seconds is not None else None,
        "readiness_passed": readiness_result.get("readiness_passed")
            if isinstance(readiness_result.get("readiness_passed"), bool) else None,
        "timed_out": readiness_result.get("timed_out")
            if isinstance(readiness_result.get("timed_out"), bool) else None,
        "classification": readiness_result.get("classification")
            if readiness_result.get("classification") in {"bounded_live_progress",
                "diagnostics_unavailable_or_stale", "sender_stalled", "application_ack_stalled",
                "live_backlog_out_of_bounds", "queue_has_failed_or_deferred_records",
                "insufficient_evidence"} else "insufficient_evidence",
        "timeout_seconds": _nonnegative(readiness_result.get("timeout_seconds")),
        "waited_seconds": _nonnegative(readiness_result.get("waited_seconds")),
        "sample_count": readiness_result.get("sample_count")
            if type(readiness_result.get("sample_count")) is int
                and 0 <= readiness_result["sample_count"] <= 48 else None,
        "source_delta": readiness_result.get("source_delta")
            if type(readiness_result.get("source_delta")) is int and readiness_result["source_delta"] >= 0 else None,
        "application_ack_delta": readiness_result.get("application_ack_delta")
            if type(readiness_result.get("application_ack_delta")) is int
                and readiness_result["application_ack_delta"] >= 0 else None,
        "net_backlog_growth": readiness_result.get("net_backlog_growth")
            if type(readiness_result.get("net_backlog_growth")) is int else None,
        "source_rate_per_second": _nonnegative(readiness_result.get("source_rate_per_second")),
        "application_ack_rate_per_second": _nonnegative(readiness_result.get("application_ack_rate_per_second")),
        "initial_live_inflight": readiness_result.get("initial_live_inflight")
            if type(readiness_result.get("initial_live_inflight")) is int
                and readiness_result["initial_live_inflight"] >= 0 else None,
        "final_live_inflight": readiness_result.get("final_live_inflight")
            if type(readiness_result.get("final_live_inflight")) is int
                and readiness_result["final_live_inflight"] >= 0 else None,
        "peak_pending": readiness_result.get("peak_pending")
            if type(readiness_result.get("peak_pending")) is int and readiness_result["peak_pending"] >= 0 else None,
        "peak_live_pending": readiness_result.get("peak_live_pending")
            if type(readiness_result.get("peak_live_pending")) is int
                and readiness_result["peak_live_pending"] >= 0 else None,
        "peak_oldest_live_pending_age_seconds": _nonnegative(
            readiness_result.get("peak_oldest_live_pending_age_seconds")),
        "max_oldest_live_pending_age_seconds": _nonnegative(
            readiness_result.get("max_oldest_live_pending_age_seconds")),
        "reason_codes": [item for item in readiness_result.get("reason_codes", [])[:32]
            if isinstance(item, str) and item.replace("_", "").isalnum()]
            if isinstance(readiness_result.get("reason_codes"), list) else [],
        "recovery_wait_seconds": _nonnegative(readiness_sidecar.get("recovery_wait_seconds")),
        "database_delay": readiness_delay,
        "api_transaction_timing_before": _safe_timing_boundary(
            readiness_sidecar.get("api_transaction_timing_before")),
        "api_transaction_timing_after": _safe_timing_boundary(
            readiness_sidecar.get("api_transaction_timing_after")),
        "api_health_sampling": readiness_api_summary,
        "api_health_samples": readiness_api_samples,
        "queue_during_latency_window": readiness_queue,
        "database_activity": readiness_db_activity,
        "per_id_gateway_stage_trace": {key: value for key, value in readiness_stages.items()
            if key != "records"},
    }
    raw_sustained_delay = sustained_delay
    sustained_health_summary = sustained_api_summary
    sustained_api_timing_before = _safe_timing_boundary(
        sidecar.get("api_transaction_timing_before") if isinstance(sidecar, dict) else None)
    sustained_api_timing_after = _safe_timing_boundary(
        sidecar.get("api_transaction_timing_after") if isinstance(sidecar, dict) else None)
    readiness_capture_monotonic_ns = ((readiness_capture_stop_ns - readiness_capture_start_ns)
        if type(readiness_capture_start_ns) is int and type(readiness_capture_stop_ns) is int else None)
    readiness_capture_sample_coverage = readiness_queue.get("coverage_seconds")

    return {
        "schema_version": 2,
        "profile": "disposable_postgresql_remote_transaction_latency",
        "enabled": readiness_start_ack is not None and start_ack is not None,
        "latency_mechanism": "disposable_PostgreSQL_trigger_pg_sleep_inside_telemetry_transaction",
        "not_supabase_network_rtt": True,
        "production_gateway_and_api": cli_report.get("workload_started") is True,
        "postgres_trigger_scope": "disposable_test_schema_only",
        "requested_transaction_delay_range_ms": {"minimum": REMOTE_LATENCY_MIN_MS,
            "maximum": REMOTE_LATENCY_MAX_MS},
        "configured_delay_profiles_ms": safe_delay_profiles,
        "synthetic_ack_trace_reset": trace_reset_summary,
        "poll_interval_seconds": poll_interval,
        "machine_count": machine_count,
        "initial_readiness": readiness_public,
        "initial_readiness_recovery_capture": readiness_recovery_public,
        "readiness_latency_window_seconds": _nonnegative(readiness_duration),
        "active_latency_window_seconds": sustained_duration,
        "healthy_workload_window_seconds": steady_duration,
        "at_least_120_seconds_active": sustained_duration is not None and sustained_duration >= 120,
        "readiness_gate_passed_under_latency": readiness_public.get("readiness_passed") is True,
        "database_delay": sustained_delay,
        "api_transaction_timing_before": sustained_api_timing_before,
        "api_transaction_timing_after": sustained_api_timing_after,
        "api_transaction_timing_window_batches_after": (
            (sidecar.get("api_transaction_timing_after") or {}).get("persistence_timing_window_batches")
            if isinstance(sidecar, dict) and type((sidecar.get("api_transaction_timing_after") or {})
                .get("persistence_timing_window_batches")) is int else None),
        "api_health_sampling": sustained_health_summary,
        "api_health_samples": sustained_api_samples,
        "queue_during_latency_window": sustained_queue,
        "queue_during_readiness_latency_window": readiness_queue,
        "database_activity_during_readiness_latency_window": readiness_db_activity,
        "database_activity_during_latency_window": sustained_db_activity,
        "final_queue": safe_final_queue,
        "final_queue_zero": queue_zero,
        "per_id_gateway_stage_trace": sustained_stages,
        "per_id_readiness_stage_trace": readiness_stages,
        "batch_scheduling": sustained_stages.get("batch_scheduling"),
        "clock_comparability": {
            "runner_controller_handshakes": handshakes,
            "runner_controller_monotonic_and_wall_comparable": handshake_valid,
            "gateway_controller_wall_monotonic_offset_sample_count": len(gateway_offsets),
            "gateway_controller_wall_monotonic_offset_error_ms": (
                round(gateway_controller_offset_error_ms, 3)
                if gateway_controller_offset_error_ms is not None else None),
            "gateway_controller_clock_comparable": gateway_clock_comparable,
            "database_clock_samples": db_clock_samples,
            "database_wall_clock_comparable_within_250ms": database_clock_comparable,
            "cross_process_clock_comparable": clock_comparable,
            "gateway_stage_latency_basis": "same-Gateway-process monotonic_ns",
        },
        "acceptance_outcome": {
            "status": cli_report.get("status") if cli_report.get("status") in {"passed", "failed", "blocked", "running"} else "other",
            "passed": cli_report.get("passed") if isinstance(cli_report.get("passed"), bool) else None,
            "scenario_results": safe_scenarios,
            "connection_budget": safe_budget,
        },
    }

def write_remote_latency_evidence(path: Path, evidence: dict[str, Any]) -> None:
    encoded = json.dumps(evidence, sort_keys=True, indent=2, allow_nan=False)
    if len(encoded.encode("utf-8")) > 8 * 1024 * 1024:
        raise RuntimeError("phase252_remote_latency_report_exceeds_size_limit")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.parent.chmod(0o700)
    path.write_text(encoded + "\n", encoding="utf-8")
    path.chmod(0o600)
