"""Build bounded, fingerprint-only per-message evidence for the Phase 2.3.2 slow-success gate."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import re

SCHEMA_VERSION = 1
MAX_SLOW_ACK_RECORDS = 1024
MAX_COMPARISON_RECORDS = 20
MAX_RESOURCE_SAMPLES = 1024
MAX_ARTIFACT_BYTES = 16 * 1024 * 1024


def _fingerprint(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:20]


def _safe_duration(start_ns, end_ns) -> float | None:
    if type(start_ns) is not int or type(end_ns) is not int or end_ns < start_ns:
        return None
    return round((end_ns - start_ns) / 1_000_000, 3)


def _stage(value_ms, measurement: str, clock: str, **details) -> dict:
    if (not isinstance(value_ms, (int, float)) or isinstance(value_ms, bool)
            or not math.isfinite(float(value_ms)) or value_ms < 0):
        value_ms = None
        if measurement == "measured":
            measurement = "unavailable"
    result = {"value_ms": round(float(value_ms), 3) if value_ms is not None else None,
              "measurement": measurement, "clock": clock}
    result.update(details)
    return result


def _duration_summary(values: list[float]) -> dict:
    ordered = sorted(values)
    if not ordered:
        return {"count": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None}
    def nearest_rank(percentile: float) -> float:
        return ordered[max(0, math.ceil(percentile * len(ordered)) - 1)]
    return {"count": len(ordered), "p50_ms": round(nearest_rank(0.50), 3),
            "p95_ms": round(nearest_rank(0.95), 3), "p99_ms": round(nearest_rank(0.99), 3),
            "max_ms": round(ordered[-1], 3)}


def _context(row: dict) -> dict:
    value = row.get("context")
    return value if isinstance(value, dict) else {}


def _event_for_request(events: list[dict], name: str, request_fingerprint: str | None) -> dict | None:
    candidates = [row for row in events if row.get("event") == name
                  and (request_fingerprint is None
                       or _context(row).get("request_fingerprint") == request_fingerprint)]
    return max(candidates, key=lambda row: row.get("monotonic_ns", -1)) if candidates else None


def _nearest_resource_sample(samples: list[dict], monotonic_ns: int | None) -> dict | None:
    if type(monotonic_ns) is not int or not samples:
        return None
    candidates = [item for item in samples if type(item.get("monotonic_ns")) is int]
    if not candidates:
        return None
    selected = min(candidates, key=lambda item: abs(item["monotonic_ns"] - monotonic_ns))
    safe = {key: selected.get(key) for key in (
        "load_average_1m", "load_average_5m", "load_average_15m", "cpu_count",
        "test_runner_cpu_user_seconds", "test_runner_cpu_system_seconds",
        "test_runner_context_switches", "gateway_cpu_seconds", "gateway_rss_mb",
        "gateway_threads", "gateway_context_switches", "cgroup_cpu_nr_throttled",
        "cgroup_cpu_throttled_usec")}
    safe["sample_distance_ms"] = round(abs(selected["monotonic_ns"] - monotonic_ns) / 1_000_000, 3)
    return safe


def build_slow_success_diagnostics(*, sqlite_snapshot: dict, api_request_records: list[dict] | None = None,
                                   response_delay_records: list[dict] | None = None,
                                   runner_resource_samples: list[dict] | None = None,
                                   threshold_ms: float = 10_000.0) -> dict:
    """Return all >threshold ACK traces plus a small below-threshold comparison tail.

    Raw UUIDs, payloads, machine/gateway identities, URLs, and credentials are never copied to
    the result. All inter-stage Gateway timings use monotonic nanoseconds. API receive/response
    monotonic stamps are comparable because the focused harness starts the API and Gateway on
    the same disposable runner; cross-process/source UTC estimates are labeled as inferred.
    """
    if threshold_ms != 10_000.0:
        raise ValueError("the established slow-success diagnostic threshold is fixed at 10 seconds")
    api_by_request = {item.get("request_fingerprint"): item for item in (api_request_records or [])
                      if isinstance(item, dict) and re.fullmatch(
                          r"[0-9a-f]{20}", str(item.get("request_fingerprint", "")))}
    delays_by_request = {item.get("request_fingerprint"): item for item in (response_delay_records or [])
                         if isinstance(item, dict) and re.fullmatch(
                             r"[0-9a-f]{20}", str(item.get("request_fingerprint", "")))}
    grouped: dict[str, dict[str, list[dict]]] = {}
    for row in sqlite_snapshot.get("timing_audit", []):
        if not isinstance(row, dict) or not isinstance(row.get("message_id"), str):
            continue
        grouped.setdefault(row["message_id"], {}).setdefault(str(row.get("event", "")), []).append(row)

    resource_samples = [item for item in (runner_resource_samples or []) if isinstance(item, dict)
                        and type(item.get("monotonic_ns")) is int][:MAX_RESOURCE_SAMPLES]
    response_by_live_sequence: dict[int, set[int]] = {}
    for event_groups in grouped.values():
        for request_event in event_groups.get("http_request_started", []):
            request_context = _context(request_event)
            sequence = request_context.get("live_claim_sequence")
            request_fp = request_context.get("request_fingerprint")
            if type(sequence) is not int or not isinstance(request_fp, str):
                continue
            response_event = _event_for_request(event_groups.get("http_response_received", []),
                "http_response_received", request_fp)
            response_ns = response_event.get("monotonic_ns") if response_event else None
            if type(response_ns) is int:
                response_by_live_sequence.setdefault(sequence, set()).add(response_ns)
    records = []
    for message_id, event_groups in grouped.items():
        source_observed = min(event_groups.get("source_observed", event_groups.get("source_read", [])),
                              key=lambda row: row.get("monotonic_ns", 2**63), default=None)
        ack = min(event_groups.get("sqlite_ack_commit_complete", []),
                  key=lambda row: row.get("monotonic_ns", 2**63), default=None)
        if source_observed is None or ack is None:
            continue
        ack_context = _context(ack)
        request_fingerprint = ack_context.get("request_fingerprint")
        if not isinstance(request_fingerprint, str) or not re.fullmatch(r"[0-9a-f]{20}", request_fingerprint):
            request_fingerprint = None
        batch_fingerprint = ack.get("batch_fingerprint")
        if not isinstance(batch_fingerprint, str) or not re.fullmatch(r"[0-9a-f]{20}", batch_fingerprint):
            batch_fingerprint = None
        lane = ack.get("lane") if ack.get("lane") in {"live", "history"} else None

        claim = min(event_groups.get("claim_commit_complete", event_groups.get("claimed", [])),
                    key=lambda row: row.get("monotonic_ns", 2**63), default=None)
        durable_enqueue = min(event_groups.get("durable_enqueue_commit", []),
                              key=lambda row: row.get("monotonic_ns", 2**63), default=None)
        request_start = _event_for_request(event_groups.get("http_request_started", []),
                                           "http_request_started", request_fingerprint)
        response_receive = _event_for_request(event_groups.get("http_response_received", []),
                                              "http_response_received", request_fingerprint)
        ordered_turn = _event_for_request(event_groups.get("ordered_ack_turn_granted", []),
                                          "ordered_ack_turn_granted", request_fingerprint)
        sqlite_ack_start = _event_for_request(event_groups.get("sqlite_ack_commit_started", []),
                                              "sqlite_ack_commit_started", request_fingerprint)
        api_record = api_by_request.get(request_fingerprint, {})
        delay_record = delays_by_request.get(request_fingerprint, {})
        request_context = _context(request_start) if request_start else {}
        claim_context = _context(claim) if claim else {}
        turn_context = _context(ordered_turn) if ordered_turn else {}
        api_receive_ns = api_record.get("api_received_monotonic_ns")
        app_complete_ns = api_record.get("app_complete_monotonic_ns")
        response_sent_ns = api_record.get("response_sent_monotonic_ns")
        request_started_ns = request_start.get("monotonic_ns") if request_start else None
        response_received_ns = response_receive.get("monotonic_ns") if response_receive else None
        ack_ns = ack.get("monotonic_ns")

        source_sample_row = min(event_groups.get("source_sample_utc", []),
                                key=lambda row: row.get("monotonic_ns", 2**63), default=None)
        source_utc = source_sample_row.get("remote_utc") if source_sample_row else None
        source_timestamp_total_ms = None
        if isinstance(source_utc, str):
            try:
                from datetime import datetime
                source_stamp = datetime.fromisoformat(source_utc.replace("Z", "+00:00"))
                if source_stamp.tzinfo is not None and isinstance(ack.get("recorded_at"), (int, float)):
                    candidate = (float(ack["recorded_at"]) - source_stamp.timestamp()) * 1000
                    if math.isfinite(candidate) and candidate >= 0:
                        source_timestamp_total_ms = candidate
            except (TypeError, ValueError, OverflowError):
                pass
        observed_total_ms = _safe_duration(source_observed.get("monotonic_ns"), ack_ns)
        gate_total = source_timestamp_total_ms if source_timestamp_total_ms is not None else observed_total_ms
        over_gate = gate_total is not None and gate_total > threshold_ms
        # Keep successful live traces only; historical records have no source-read witness.
        if lane not in {"live", "history"}:
            lane = claim.get("lane") if claim and claim.get("lane") in {"live", "history"} else None
        if lane is None:
            continue

        api_events = {}
        for name in ("api_authentication_ms", "api_pool_acquisition_ms", "api_advisory_lock_wait_ms",
                     "api_advisory_lock_query_ms", "api_advisory_lock_round_trip_ms",
                     "api_snapshot_lock_wait_ms", "api_transaction_execution_ms", "api_db_transaction_ms",
                     "api_db_execute_ms", "api_commit_ms", "api_persistence_ms", "api_request_total_ms"):
            row = _event_for_request(event_groups.get(name, []), name, request_fingerprint)
            api_events[name] = row.get("duration_ms") if row else None
        pool_observation = request_context.get("pool_wait_observation")
        pool_queued_span = request_context.get("pool_wait_observed_queued_span_ms")
        pool_upper = request_context.get("pool_wait_upper_bound_ms")
        pool_stage = _stage(None, "unavailable", "same-host monotonic sampled httpcore queue")
        if pool_observation in {"queued_then_assigned", "queued_assignment_not_sampled"}:
            pool_stage = _stage(None, "sampled_interval", "same-host monotonic sampled httpcore queue",
                observation=pool_observation, observed_queued_sample_span_ms=pool_queued_span,
                upper_bound_ms=pool_upper,
                sampling_resolution_ms=request_context.get("pool_wait_sample_interval_ms"))
        elif pool_observation == "assigned_without_queued_sample":
            pool_stage = _stage(None, "not_observed", "same-host monotonic sampled httpcore queue",
                observation=pool_observation,
                detail="assignment was sampled but no queued interval was observed",
                sampling_resolution_ms=request_context.get("pool_wait_sample_interval_ms"))
        elif pool_observation == "not_observed":
            pool_stage = _stage(None, "unavailable", "same-host monotonic sampled httpcore queue",
                observation=pool_observation, detail="no queue state was captured for this request")

        delay_start_ns = delay_record.get("delay_started_monotonic_ns")
        delay_end_ns = delay_record.get("delay_completed_monotonic_ns")
        measured_delay_ms = _safe_duration(delay_start_ns, delay_end_ns)
        api_context = api_record
        claim_lease_ms = claim_context.get("lease_remaining_ms")
        ack_lease_ms = ack_context.get("lease_remaining_at_ack_ms")
        stages = {
            "source_observation_to_durable_enqueue_ms": _stage(
                _safe_duration(source_observed.get("monotonic_ns"), durable_enqueue.get("monotonic_ns")
                               if durable_enqueue else None), "measured", "gateway monotonic"),
            "durable_enqueue_to_first_claim_ms": _stage(
                _safe_duration(durable_enqueue.get("monotonic_ns") if durable_enqueue else None,
                               claim.get("monotonic_ns") if claim else None), "measured", "gateway monotonic"),
            "first_claim_to_http_request_start_ms": _stage(
                _safe_duration(claim.get("monotonic_ns") if claim else None, request_started_ns),
                "measured", "gateway monotonic"),
            "gateway_http_request_build_ms": _stage(request_context.get("request_build_ms"),
                "measured", "gateway monotonic"),
            "http_pool_wait_ms": pool_stage,
            "gateway_request_start_to_api_receive_ms": _stage(
                _safe_duration(request_started_ns, api_receive_ns), "measured", "same-host monotonic",
                scope="Gateway request send to test API ASGI receive; includes local request/network dispatch"),
            "api_authentication_ms": _stage(api_events["api_authentication_ms"], "measured", "API perf_counter",
                scope="per HTTP batch"),
            "api_database_pool_acquisition_ms": _stage(api_events["api_pool_acquisition_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_advisory_lock_wait_ms": _stage(api_events["api_advisory_lock_wait_ms"], "measured",
                "API/database clocks", scope="per HTTP batch"),
            "api_advisory_lock_query_ms": _stage(api_events["api_advisory_lock_query_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_advisory_lock_round_trip_ms": _stage(api_events["api_advisory_lock_round_trip_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_snapshot_lock_wait_ms": _stage(api_events["api_snapshot_lock_wait_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_transaction_execution_ms": _stage(api_events["api_transaction_execution_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_database_transaction_total_ms": _stage(api_events["api_db_transaction_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_database_execute_ms": _stage(api_events["api_db_execute_ms"], "measured",
                "API SQLAlchemy perf_counter", scope="per HTTP batch"),
            "api_database_commit_ms": _stage(api_events["api_commit_ms"], "measured", "API perf_counter",
                scope="per HTTP batch; actual SQLAlchemy commit timing"),
            "api_persistence_total_ms": _stage(api_events["api_persistence_ms"], "measured",
                "API perf_counter", scope="per HTTP batch"),
            "api_complete_to_gateway_response_receive_ms": _stage(
                _safe_duration(app_complete_ns, response_received_ns), "measured", "same-host monotonic",
                detail="includes configured response delay and return-path scheduling"),
            "injected_response_delay_ms": _stage(measured_delay_ms, "measured", "API wrapper monotonic",
                requested_seconds=api_context.get("delay_seconds_requested")),
            "api_response_sent_to_gateway_response_receive_ms": _stage(
                _safe_duration(response_sent_ns, response_received_ns), "measured", "same-host monotonic"),
            "http_response_receive_to_ordered_ack_turn_ms": _stage(
                _safe_duration(response_received_ns, ordered_turn.get("monotonic_ns") if ordered_turn else None),
                "measured", "gateway monotonic"),
            "ordered_ack_commit_wait_ms": _stage(
                ordered_turn.get("duration_ms") if ordered_turn else None, "measured", "gateway monotonic",
                ticket_position=turn_context.get("ack_ticket_position")),
            "ordered_ack_turn_to_sqlite_ack_start_ms": _stage(
                _safe_duration(ordered_turn.get("monotonic_ns") if ordered_turn else None,
                               sqlite_ack_start.get("monotonic_ns") if sqlite_ack_start else None),
                "measured", "gateway monotonic"),
            "sqlite_ack_lock_wait_ms": _stage(ack_context.get("sqlite_lock_wait_ms"), "measured",
                "gateway monotonic"),
            "sqlite_ack_commit_ms": _stage(ack.get("duration_ms"), "measured", "gateway monotonic",
                detail="from SQLite ACK/delete transaction start through its durable commit"),
            "source_observation_to_ack_total_ms": _stage(observed_total_ms, "measured", "gateway monotonic"),
            "source_timestamp_to_ack_total_ms": _stage(source_timestamp_total_ms,
                "inferred" if source_timestamp_total_ms is not None else "unavailable",
                "cross-clock UTC; uncertainty unmeasured",
                detail="matches the existing test gate's source timestamp basis"),
        }
        request_state = _context(request_start) if request_start else {}
        response_state = _context(response_receive) if response_receive else {}
        live_sequence = request_state.get("live_claim_sequence")
        blocked_higher_sequence_count = (sum(1 for sequence, response_times in response_by_live_sequence.items()
            if sequence > live_sequence and any(response_ns <= ack_ns for response_ns in response_times))
            if type(live_sequence) is int and type(ack_ns) is int else None)
        lane_claim = claim.get("lane") if claim and claim.get("lane") in {"live", "history"} else lane
        record = {
            "message_fingerprint": _fingerprint(message_id),
            "lane": lane_claim,
            "existing_ten_second_gate_exceeded": bool(over_gate),
            "existing_gate_total_ms": round(gate_total, 3) if gate_total is not None else None,
            "batch_relationship": {
                "claim_batch_fingerprint": claim.get("batch_fingerprint") if claim else None,
                "claim_batch_index": claim_context.get("batch_index"),
                "claim_batch_size": claim_context.get("batch_size"),
                "ack_batch_fingerprint": batch_fingerprint,
                "request_fingerprint": request_fingerprint,
                "live_claim_sequence": request_context.get("live_claim_sequence"),
            },
            "ordered_ack_wait_context": {
                "ack_ticket_sequence": ack_context.get("live_claim_sequence"),
                "ticket_position_at_response": turn_context.get("ack_ticket_position_at_response"),
                "ticket_position_when_turn_granted": turn_context.get("ack_ticket_position"),
                "ticket_depth_at_response": turn_context.get("live_ack_ticket_depth_at_response"),
                "ticket_depth_when_turn_granted": turn_context.get("live_ack_ticket_depth"),
                "active_ordered_waiters_at_response": turn_context.get("active_ordered_ack_waiters_at_response"),
                "active_ordered_waiters_when_turn_granted": turn_context.get("active_ordered_ack_waiters"),
                "active_live_senders_when_response_received": response_state.get("active_live_senders"),
                "active_http_requests_when_response_received": response_state.get("active_http_requests"),
                "blocked_higher_sequence_requests_observed": blocked_higher_sequence_count,
            },
            "lane_lease_state": {
                "lane_at_first_claim": lane_claim,
                "active_at_claim": claim_context.get("lease_active_at_claim"),
                "configured_lease_ms": claim_context.get("lease_configured_ms"),
                "remaining_lease_at_claim_ms": claim_lease_ms,
                "worker_fingerprint_at_claim": claim_context.get("worker_fingerprint"),
                "active_at_ack": ack_context.get("lease_active_at_ack"),
                "remaining_lease_at_ack_ms": ack_lease_ms,
            },
            "scheduler_state": {
                "active_live_senders_at_request": request_state.get("active_live_senders"),
                "active_history_senders_at_request": request_state.get("active_history_senders"),
                "active_http_requests_at_request": request_state.get("active_http_requests"),
                "http_pool_active_requests_at_request": request_state.get("pool_active_requests"),
                "http_pool_queued_requests_at_request": request_state.get("pool_queued_requests"),
                "http_pool_connection_count_at_request": request_state.get("pool_connection_count"),
                "http_pool_max_connections": request_state.get("pool_max_connections"),
                "active_live_senders_at_response": response_state.get("active_live_senders"),
                "active_history_senders_at_response": response_state.get("active_history_senders"),
                "active_ordered_ack_waiters_at_response": turn_context.get("active_ordered_ack_waiters_at_response"),
                "active_ordered_ack_waiters_at_turn": turn_context.get("active_ordered_ack_waiters"),
                "live_ack_ticket_depth_at_response": turn_context.get("live_ack_ticket_depth_at_response"),
                "live_ack_ticket_depth_at_turn": turn_context.get("live_ack_ticket_depth"),
                "ack_ticket_position_at_response": turn_context.get("ack_ticket_position_at_response"),
                "ack_ticket_position_at_turn": turn_context.get("ack_ticket_position"),
                "event_loop_last_lag_ms_at_request": request_state.get("loop_lag_last_ms"),
                "event_loop_max_lag_ms_at_request": request_state.get("loop_lag_max_ms"),
                "event_loop_probe_samples_at_request": request_state.get("loop_lag_samples"),
            },
            "timings": stages,
            "runner_resource_near_ack": _nearest_resource_sample(resource_samples, ack_ns),
        }
        records.append(record)

    slow = [item for item in records if item["existing_ten_second_gate_exceeded"]]
    controls = [item for item in records if not item["existing_ten_second_gate_exceeded"]
                and item.get("existing_gate_total_ms") is not None]
    controls.sort(key=lambda item: item["existing_gate_total_ms"], reverse=True)
    slow.sort(key=lambda item: item.get("existing_gate_total_ms") or 0.0, reverse=True)
    omitted = max(0, len(slow) - MAX_SLOW_ACK_RECORDS)
    included_slow = slow[:MAX_SLOW_ACK_RECORDS]
    live_records = [item for item in records if item.get("lane") == "live"]
    ordered_wait_records = [item for item in live_records
        if item["timings"]["ordered_ack_commit_wait_ms"].get("value_ms") is not None]
    ordered_wait_records.sort(key=lambda item:
        item["timings"]["ordered_ack_commit_wait_ms"]["value_ms"], reverse=True)
    pool_wait_records = [item for item in live_records
        if item["timings"]["http_pool_wait_ms"].get("measurement") == "sampled_interval"]
    pool_wait_records.sort(key=lambda item: (
        item["timings"]["http_pool_wait_ms"].get("upper_bound_ms") or 0.0,
        item["timings"]["http_pool_wait_ms"].get("observed_queued_sample_span_ms") or 0.0),
        reverse=True)
    pool_observation_counts = {}
    for item in live_records:
        stage = item["timings"]["http_pool_wait_ms"]
        observation = stage.get("observation", stage.get("measurement", "unavailable"))
        pool_observation_counts[observation] = pool_observation_counts.get(observation, 0) + 1
    summary_stage_names = (
        "source_observation_to_durable_enqueue_ms", "durable_enqueue_to_first_claim_ms",
        "first_claim_to_http_request_start_ms", "gateway_http_request_build_ms",
        "gateway_request_start_to_api_receive_ms", "api_authentication_ms",
        "api_database_pool_acquisition_ms", "api_advisory_lock_wait_ms",
        "api_transaction_execution_ms", "api_database_transaction_total_ms",
        "api_database_execute_ms", "api_database_commit_ms", "api_persistence_total_ms",
        "injected_response_delay_ms", "http_response_receive_to_ordered_ack_turn_ms",
        "ordered_ack_commit_wait_ms", "ordered_ack_turn_to_sqlite_ack_start_ms",
        "sqlite_ack_lock_wait_ms", "sqlite_ack_commit_ms", "source_observation_to_ack_total_ms",
        "source_timestamp_to_ack_total_ms")
    stage_summaries = {name: _duration_summary([float(value) for item in live_records
        if isinstance((value := item["timings"].get(name, {}).get("value_ms")), (int, float))
        and not isinstance(value, bool)]) for name in summary_stage_names}
    pool_span_values = [float(item["timings"]["http_pool_wait_ms"]["observed_queued_sample_span_ms"])
        for item in pool_wait_records
        if isinstance(item["timings"]["http_pool_wait_ms"].get("observed_queued_sample_span_ms"), (int, float))]
    pool_upper_values = [float(item["timings"]["http_pool_wait_ms"]["upper_bound_ms"])
        for item in pool_wait_records
        if isinstance(item["timings"]["http_pool_wait_ms"].get("upper_bound_ms"), (int, float))]

    resource_series = []
    if resource_samples:
        origin_ns = resource_samples[0]["monotonic_ns"]
        for item in resource_samples:
            resource_series.append({"elapsed_from_first_sample_ms": round(
                (item["monotonic_ns"] - origin_ns) / 1_000_000, 3), **{
                    key: item.get(key) for key in (
                        "cpu_count", "load_average_1m", "load_average_5m", "load_average_15m",
                        "test_runner_cpu_user_seconds", "test_runner_cpu_system_seconds",
                        "test_runner_context_switches", "gateway_cpu_seconds", "gateway_rss_mb",
                        "gateway_threads", "gateway_context_switches", "cgroup_cpu_nr_throttled",
                        "cgroup_cpu_throttled_usec")}})
    resource_summary = {"sample_count": len(resource_samples),
        "load_average_1m_max": max((item["load_average_1m"] for item in resource_samples
                                    if isinstance(item.get("load_average_1m"), (int, float))), default=None),
        "gateway_rss_mb_max": max((item["gateway_rss_mb"] for item in resource_samples
                                   if isinstance(item.get("gateway_rss_mb"), (int, float))), default=None),
        "gateway_threads_max": max((item["gateway_threads"] for item in resource_samples
                                    if isinstance(item.get("gateway_threads"), int)), default=None),
        "gateway_cpu_seconds_delta": (round(resource_samples[-1]["gateway_cpu_seconds"]
            - resource_samples[0]["gateway_cpu_seconds"], 3)
            if len(resource_samples) > 1 and all(isinstance(item.get("gateway_cpu_seconds"), (int, float))
                for item in (resource_samples[0], resource_samples[-1])) else None),
        "cgroup_cpu_throttled_usec_delta": (resource_samples[-1]["cgroup_cpu_throttled_usec"]
            - resource_samples[0]["cgroup_cpu_throttled_usec"]
            if len(resource_samples) > 1 and all(isinstance(item.get("cgroup_cpu_throttled_usec"), int)
                for item in (resource_samples[0], resource_samples[-1])) else None)}
    return {
        "schema_version": SCHEMA_VERSION,
        "profile": "phase232_slow_success_stage_diagnostics",
        "scope": "secret-free real FastAPI + production HTTP Gateway + OPC UA simulator + durable SQLite + disposable PostgreSQL",
        "threshold_ms": 10_000,
        "clock_notes": {
            "gateway_stages": "monotonic durations from the Gateway's local monotonic clock",
            "api_wrapper_stages": "monotonic durations from the API wrapper on the same disposable runner",
            "cross_process_alignment": "Gateway, API wrapper and runner samples share the same host monotonic clock in this reproduction",
            "source_timestamp_total": "inferred from source UTC and Gateway wall UTC; clock uncertainty is unavailable and remains null",
            "batch_api_performance": "measured per HTTP batch and mapped to each synthetic message; not independent per message",
            "unavailable": "missing timings are null and never imputed as zero",
        },
        "acknowledged_live_message_count_with_source_witness": len(records),
        "slow_ack_count_over_existing_gate": len(slow),
        "slow_ack_records": included_slow,
        "omitted_slow_ack_records_due_to_bound": omitted,
        "highest_latency_under_gate_comparisons": controls[:MAX_COMPARISON_RECORDS],
        "highest_ordered_ack_wait_comparisons": ordered_wait_records[:MAX_COMPARISON_RECORDS],
        "highest_http_pool_wait_comparisons": pool_wait_records[:MAX_COMPARISON_RECORDS],
        "http_pool_wait_observation_counts": pool_observation_counts,
        "http_pool_wait_observed_queued_sample_span_summary": _duration_summary(pool_span_values),
        "http_pool_wait_upper_bound_summary": _duration_summary(pool_upper_values),
        "live_ack_stage_summaries": stage_summaries,
        "runner_resource_summary": resource_summary,
        "runner_resource_samples": resource_series,
        "all_slow_ack_records_captured": omitted == 0,
    }


def write_slow_success_diagnostics(path: str | Path, payload: dict) -> Path:
    """Atomically persist the bounded sanitized JSON artifact with owner-only permissions."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > MAX_ARTIFACT_BYTES:
        raise ValueError("slow-success diagnostic artifact exceeds its fixed size bound")
    temporary = target.with_suffix(target.suffix + ".tmp")
    with temporary.open("wb") as stream:
        os.chmod(temporary, 0o600)
        stream.write(encoded)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(target)
    target.chmod(0o600)
    return target
