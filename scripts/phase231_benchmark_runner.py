"""Bounded per-batch HTTP retry, result aggregation and exact-ID reconciliation helpers."""
from __future__ import annotations

import concurrent.futures
import queue
import random
import re
import threading
import time
from concurrent.futures import as_completed
from typing import Any

import httpx

RETRYABLE_STATUS_CODES = {408, 425, 429}
MAX_BATCH_ATTEMPTS = 3  # one original request plus at most two bounded retries
SAFE_SERVER_ERROR_CATEGORIES = {"deadlock", "serialization_failure", "lock_timeout",
    "integrity_violation", "connection_failure", "postgres_connection_limit", "database_authentication_failure",
    "database_operational_error", "statement_timeout", "unexpected_application_error",
    "pool_timeout", "database_timeout", "database_retry", "idempotency_conflict",
    "identity_mismatch", "source_not_allowed", "invalid_payload", "validation_rejected"}
SAFE_FAILURE_STAGES = {"gateway_authorization", "auth_pool_checkout", "auth_connection_open", "auth_pre_ping",
    "auth_query", "auth_transaction_rollback", "auth_connection_return", "pool_connect", "pool_checkout",
    "pool_checkin", "pool_invalidate", "scope_validation", "machine_lookup",
    "receipt_lookup", "advisory_lock", "snapshot_lock", "telemetry_insert", "receipt_insert",
    "snapshot_upsert", "transaction_commit", "post_commit_fanout", "batch_persistence"}


def safe_server_failure(source: dict) -> dict | None:
    if not isinstance(source, dict):
        return None
    category = source.get("error_category")
    if not isinstance(category, str) or category not in SAFE_SERVER_ERROR_CATEGORIES:
        return None
    stage = source.get("failure_stage")
    sqlstate = source.get("sqlstate")
    driver_classes = {"OperationalError", "InterfaceError", "DatabaseError", "IntegrityError", "ProgrammingError",
        "PoolTimeout", "TimeoutError", "ConnectionError", "ConnectionResetError", "ConnectionAbortedError",
        "ConnectionRefusedError", "BrokenPipeError", "OSError", "SSLError", "EOFError",
        "SerializationFailure", "DeadlockDetected", "LockNotAvailable", "TooManyConnections", "Other"}
    subtypes = {"connection_refused", "connection_timeout", "connection_reset", "connection_aborted",
        "server_closed_connection", "dns_resolution_failure", "tls_certificate_failure", "tls_handshake_failure",
        "tls_transport_failure", "pool_checkout_timeout", "postgres_connection_limit",
        "postgres_authentication_rejected", "postgres_connection_sqlstate", "stale_connection_detected", "stale_connection_recovered",
        "connection_error_unclassified", "database_operational_error", "database_interface_error", "other_database_error"}
    driver_class = source.get("driver_exception_class")
    exception_class = source.get("exception_class")
    subtype = source.get("failure_subtype")
    state = sqlstate.upper() if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Za-z]{5}", sqlstate) else None
    return {"error_category": category,
        "failure_stage": stage if isinstance(stage, str) and stage in SAFE_FAILURE_STAGES else None,
        "sqlstate": state,
        "exception_class": exception_class if isinstance(exception_class, str) and exception_class in driver_classes else None,
        "driver_exception_class": driver_class if isinstance(driver_class, str) and driver_class in driver_classes else None,
        "failure_subtype": subtype if isinstance(subtype, str) and subtype in subtypes else None,
        "connection_invalidated": source.get("connection_invalidated") is True,
        "retryable": source.get("retryable") if isinstance(source.get("retryable"), bool) else None}


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))], 2)


def metric_summary(values: list[float]) -> dict[str, float | int]:
    return {"count": len(values), "p50": percentile(values, .50), "p95": percentile(values, .95),
            "p99": percentile(values, .99), "max": round(max(values), 2) if values else 0.0}


def _empty_batch_result(batch_index: int, rows: list[dict], failure_category: str) -> dict:
    ids = {str(row["message_id"]) for row in rows}
    # Conservatively count one possible request: a worker may fail after send began.
    return {"batch_index": batch_index, "attempts": 1, "attempted_ids": set(ids),
        "acknowledged_ids": set(), "inserted_ids": set(), "duplicate_ack_ids": set(),
        "rejected_ids": set(), "unresolved_ids": ids, "http_error_ids": ids,
        "worker_unknown_ids": ids, "missing_ack_ids": set(), "retryable_error_ids": set(),
        "missing_ack_occurrences": 0, "retry_count": 0,
        "failed_attempt_count": 1, "transport_errors": {failure_category: 1},
        "http_status_errors": {}, "server_failure_categories": {}, "server_failure_diagnostics": [],
        "retryable_server_errors": 0, "retry_delay_ms": 0.0,
        "response_ms": [], "completion_ms": None, "server_metrics": {},
        "failure_categories": {failure_category: len(ids)}}


def send_batch_with_retry(client: httpx.Client, url: str, rows: list[dict], headers: dict,
                          batch_index: int = 0, max_attempts: int = MAX_BATCH_ATTEMPTS,
                          backoff_base_seconds: float = .15, jitter_seconds: float = .10,
                          sleep_fn=time.sleep, random_fn=random.uniform) -> dict:
    """Send a stable batch with bounded retries and retain every attempt/ACK outcome.

    Only unresolved IDs are retried, with their original payload and message ID. A lost response
    retries the full unacknowledged subset, allowing database receipts to return duplicate ACKs.
    """
    if max_attempts < 1 or max_attempts > 5:
        raise ValueError("max_attempts must be between 1 and 5")
    expected = {str(row["message_id"]): row for row in rows}
    pending = dict(expected)
    result = {"batch_index": batch_index, "attempts": 0, "attempted_ids": set(),
        "acknowledged_ids": set(), "inserted_ids": set(), "duplicate_ack_ids": set(),
        "rejected_ids": set(), "unresolved_ids": set(), "http_error_ids": set(),
        "worker_unknown_ids": set(), "missing_ack_ids": set(), "retryable_error_ids": set(),
        "missing_ack_occurrences": 0, "retry_count": 0,
        "failed_attempt_count": 0, "transport_errors": {}, "http_status_errors": {},
        "server_failure_categories": {}, "server_failure_diagnostics": [],
        "retryable_server_errors": 0, "retry_delay_ms": 0.0, "response_ms": [],
        "completion_ms": None, "server_metrics": {}, "failure_categories": {},
        "acknowledged_at_by_id": {}}
    started = time.perf_counter()

    def count(mapping: dict, key: str, amount: int = 1) -> None:
        mapping[key] = mapping.get(key, 0) + amount

    def retry_delay(attempt: int) -> float:
        return min(2.0, backoff_base_seconds * (2 ** (attempt - 1))) + random_fn(0, jitter_seconds)

    for attempt in range(1, max_attempts + 1):
        if not pending:
            break
        result["attempts"] = attempt
        result["attempted_ids"].update(pending)
        attempt_rows = [pending[mid] for mid in expected if mid in pending]
        request_started = time.perf_counter()
        try:
            response = client.post(url, json={"messages": attempt_rows}, headers=headers)
        except httpx.RequestError as exc:
            result["response_ms"].append((time.perf_counter() - request_started) * 1000)
            category = type(exc).__name__
            # Exception class only: do not serialize URLs, exception messages or credentials.
            count(result["transport_errors"], category)
            result["failed_attempt_count"] += 1
            failed_ids = set(pending)
            if attempt < max_attempts:
                delay = retry_delay(attempt)
                result["retry_count"] += 1
                sleep_fn(delay)
                result["retry_delay_ms"] += delay * 1000
                continue
            result["http_error_ids"].update(failed_ids)
            # A transport failure cannot prove whether the server committed before the
            # response was lost. Keep absent IDs unverified until persistence is checked.
            result["worker_unknown_ids"].update(failed_ids)
            result["failure_categories"][category] = len(failed_ids)
            result["unresolved_ids"].update(failed_ids)
            break

        response_received_at = time.monotonic()
        result["response_ms"].append((time.perf_counter() - request_started) * 1000)
        status_code = int(response.status_code)
        if status_code != 200:
            count(result["http_status_errors"], str(status_code))
            try:
                error_body = response.json()
            except ValueError:
                error_body = None
            response_retryable = None
            if isinstance(error_body, dict):
                detail = error_body.get("detail")
                source = detail if isinstance(detail, dict) else error_body
                response_retryable = source.get("retryable") if isinstance(source.get("retryable"), bool) else None
                safe_failure = safe_server_failure(source)
                if safe_failure is not None:
                    count(result["server_failure_categories"], safe_failure["error_category"])
                    result["server_failure_diagnostics"].append(safe_failure)
            result["failed_attempt_count"] += 1
            retryable = (status_code in RETRYABLE_STATUS_CODES or 500 <= status_code <= 599)
            if response_retryable is False:
                retryable = False
            current_ids = set(pending)
            if retryable and attempt < max_attempts:
                result["retryable_error_ids"].update(current_ids)
                result["retryable_server_errors"] += 1
                delay = retry_delay(attempt)
                result["retry_count"] += 1
                sleep_fn(delay)
                result["retry_delay_ms"] += delay * 1000
                continue
            result["http_error_ids"].update(current_ids)
            if retryable:
                # A 5xx/timeout-style status may follow a committed transaction.
                result["worker_unknown_ids"].update(current_ids)
            result["failure_categories"][f"http_{status_code}"] = len(current_ids)
            if retryable:
                result["retryable_error_ids"].update(current_ids)
                result["retryable_server_errors"] += 1
            else:
                result["rejected_ids"].update(current_ids)
            result["unresolved_ids"].update(current_ids)
            break

        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict) or not isinstance(body.get("results"), list):
            result["failed_attempt_count"] += 1
            result["missing_ack_occurrences"] += len(pending)
            missing_ids = set(pending)
            result["missing_ack_ids"].update(missing_ids)
            if attempt < max_attempts:
                delay = retry_delay(attempt)
                result["retry_count"] += 1
                sleep_fn(delay)
                result["retry_delay_ms"] += delay * 1000
                continue
            result["failure_categories"]["missing_ack"] = len(missing_ids)
            result["worker_unknown_ids"].update(missing_ids)
            result["http_error_ids"].update(missing_ids)
            result["unresolved_ids"].update(missing_ids)
            break

        performance = body.get("performance")
        if isinstance(performance, dict):
            for key in ("sql_statements", "authentication_sql_statements", "ingestion_sql_statements",
                        "request_total_ms", "persistence_ms", "db_execute_ms", "db_transaction_ms",
                        "pool_acquisition_ms", "authentication_ms", "transaction_execution_ms",
                        "commit_ms", "advisory_lock_wait_ms", "advisory_lock_query_ms",
                        "advisory_lock_round_trip_ms", "snapshot_lock_wait_ms"):
                value = performance.get(key)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    result["server_metrics"].setdefault(key, []).append(float(value))

        by_id = {str(item.get("message_id")): item for item in body["results"]
                 if isinstance(item, dict) and item.get("message_id") is not None}
        retry_ids: set[str] = set()
        missing_ids: set[str] = set()
        for mid in tuple(pending):
            outcome = by_id.get(mid)
            if outcome is None:
                missing_ids.add(mid)
                continue
            if outcome.get("accepted") is True:
                result["acknowledged_ids"].add(mid)
                result["acknowledged_at_by_id"][mid] = response_received_at
                if outcome.get("duplicate") is True:
                    result["duplicate_ack_ids"].add(mid)
                else:
                    result["inserted_ids"].add(mid)
                pending.pop(mid, None)
            elif outcome.get("status") == "retry":
                safe_failure = safe_server_failure(outcome)
                if safe_failure is not None:
                    count(result["server_failure_categories"], safe_failure["error_category"])
                    result["server_failure_diagnostics"].append(safe_failure)
                retry_ids.add(mid)
                result["retryable_error_ids"].add(mid)
                result["retryable_server_errors"] += 1
            else:
                result["rejected_ids"].add(mid)
                category = outcome.get("error_category")
                safe_failure = safe_server_failure(outcome)
                if safe_failure is not None:
                    count(result["server_failure_categories"], safe_failure["error_category"])
                    result["server_failure_diagnostics"].append(safe_failure)
                category = category if isinstance(category, str) and category in SAFE_SERVER_ERROR_CATEGORIES else "application_rejected"
                count(result["failure_categories"], category)
                pending.pop(mid, None)
        if missing_ids:
            result["missing_ack_occurrences"] += len(missing_ids)
            result["missing_ack_ids"].update(missing_ids)
            retry_ids.update(missing_ids)
        if retry_ids:
            result["failed_attempt_count"] += len(retry_ids)
            if attempt < max_attempts:
                delay = retry_delay(attempt)
                result["retry_count"] += 1
                sleep_fn(delay)
                result["retry_delay_ms"] += delay * 1000
            else:
                result["failure_categories"]["retryable_server_error"] = len(retry_ids)
                result["unresolved_ids"].update(retry_ids)

    result["unresolved_ids"].update(pending)
    result["completion_ms"] = (time.perf_counter() - started) * 1000
    return result


def run_concurrent_batches(client: httpx.Client, url: str, chunks: list[list[dict]], headers: dict,
                           max_workers: int = 6, send_fn=send_batch_with_retry) -> list[dict]:
    """Collect futures independently; a failed worker cannot discard successful siblings."""
    if max_workers < 1 or max_workers > 6:
        raise ValueError("max_workers must be between 1 and the fixed acceptance maximum of 6")
    outcomes: list[dict | None] = [None] * len(chunks)
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(send_fn, client, url, chunk, headers, index): (index, chunk)
                   for index, chunk in enumerate(chunks)}
        for future in as_completed(futures):
            index, chunk = futures[future]
            try:
                outcomes[index] = future.result()
            except Exception as exc:
                outcomes[index] = _empty_batch_result(index, chunk, type(exc).__name__)
    return [outcome if outcome is not None else _empty_batch_result(i, chunk, "worker_result_missing")
            for i, (outcome, chunk) in enumerate(zip(outcomes, chunks))]


def _unsent_batch_result(batch_index: int, rows: list[dict], failure_category: str) -> dict:
    ids = {str(row["message_id"]) for row in rows}
    return {"batch_index": batch_index, "attempts": 0, "attempted_ids": set(),
        "acknowledged_ids": set(), "inserted_ids": set(), "duplicate_ack_ids": set(),
        "rejected_ids": set(), "unresolved_ids": ids, "http_error_ids": set(),
        "worker_unknown_ids": set(), "missing_ack_ids": set(), "retryable_error_ids": set(),
        "unsent_ids": ids, "missing_ack_occurrences": 0, "retry_count": 0,
        "failed_attempt_count": 0, "transport_errors": {}, "http_status_errors": {},
        "server_failure_categories": {}, "server_failure_diagnostics": [],
        "retryable_server_errors": 0, "retry_delay_ms": 0.0, "response_ms": [],
        "completion_ms": None, "server_metrics": {}, "failure_categories": {failure_category: len(ids)},
        "acknowledged_at_by_id": {}}


def run_bounded_normal_producer(batch_factory, send_batch, *, duration_seconds: float = 600.0,
        interval_seconds: float = 2.0, max_workers: int = 6, queue_capacity: int = 300,
        drain_timeout_seconds: float = 180.0, on_generated=None, clock=time.monotonic,
        sleep_fn=time.sleep) -> dict:
    """Generate on a fixed monotonic schedule while a bounded worker pool delivers batches.

    Queue capacity must cover the finite scheduled workload, so a slow sink cannot block the
    source clock or silently discard a sample. Backpressure is reported through queue depth,
    saturation and wait metrics; an overdue drain marks queued work explicitly unsent.
    """
    if duration_seconds <= 0 or interval_seconds <= 0:
        raise ValueError("duration and interval must be positive")
    ratio = duration_seconds / interval_seconds
    ticks = round(ratio)
    if abs(ratio - ticks) > 1e-9:
        raise ValueError("normal duration must contain an integer number of sampling ticks")
    if max_workers < 1 or max_workers > 6:
        raise ValueError("normal delivery workers must be between 1 and 6")
    if queue_capacity < ticks:
        raise ValueError("bounded queue capacity must cover every scheduled tick")
    if drain_timeout_seconds <= 0:
        raise ValueError("drain timeout must be positive")

    work_queue: queue.Queue = queue.Queue(maxsize=queue_capacity)
    producer_done = threading.Event()
    abort_dispatch = threading.Event()
    state_lock = threading.Lock()
    pending_tasks = 0
    active_workers = 0
    results: list[dict | None] = [None] * ticks
    generated_batches: list[list[dict]] = []
    generated_monotonic_by_id: dict[str, float] = {}
    schedule_delays_ms: list[float] = []
    queue_wait_ms: list[float] = []
    queue_depth_samples: list[float] = []
    queue_peak = 0
    saturation_ticks = 0
    full_events = 0
    producer_start = clock()
    generation_deadline = producer_start + duration_seconds

    def worker() -> None:
        nonlocal pending_tasks, active_workers
        while True:
            try:
                item = work_queue.get(timeout=0.05)
            except queue.Empty:
                if producer_done.is_set():
                    return
                continue
            tick, rows, generated_at = item
            with state_lock:
                active_workers += 1
            try:
                if abort_dispatch.is_set():
                    outcome = _unsent_batch_result(tick, rows, "bounded_drain_expired")
                else:
                    delivery_started = clock()
                    try:
                        outcome = send_batch(tick, rows)
                        if not isinstance(outcome, dict):
                            raise TypeError("batch sender returned an invalid result")
                    except Exception as exc:
                        outcome = _empty_batch_result(tick, rows, type(exc).__name__)
                    outcome["queue_wait_ms"] = max(0.0, (delivery_started - generated_at) * 1000)
                    queue_wait_ms.append(outcome["queue_wait_ms"])
                outcome["delivery_completed_at"] = clock()
                results[tick] = outcome
            finally:
                with state_lock:
                    active_workers -= 1
                    pending_tasks -= 1
                work_queue.task_done()

    executor = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    workers = [executor.submit(worker) for _ in range(max_workers)]
    producer_error = None
    generation_window_end = producer_start
    try:
        for tick in range(ticks):
            scheduled_at = producer_start + tick * interval_seconds
            wait = scheduled_at - clock()
            if wait > 0:
                sleep_fn(wait)
            generated_at = clock()
            schedule_delays_ms.append(max(0.0, (generated_at - scheduled_at) * 1000))
            rows = batch_factory(tick, scheduled_at, generated_at)
            if not isinstance(rows, list) or not rows:
                raise ValueError("batch_factory must return a non-empty list")
            generated_batches.append(rows)
            for row in rows:
                generated_monotonic_by_id[str(row["message_id"])] = generated_at
            if on_generated is not None:
                on_generated(tick, rows, scheduled_at, generated_at)
            with state_lock:
                pending_tasks += 1
            try:
                work_queue.put_nowait((tick, rows, generated_at))
            except queue.Full:
                with state_lock:
                    pending_tasks -= 1
                full_events += 1
                results[tick] = _unsent_batch_result(tick, rows, "delivery_queue_full")
            depth = work_queue.qsize()
            queue_depth_samples.append(float(depth))
            queue_peak = max(queue_peak, depth)
            if depth >= max(1, int(queue_capacity * 0.8)):
                saturation_ticks += 1
        # The last source tick occurs at 598 s; keep the declared source window exactly 600 s.
        remaining = generation_deadline - clock()
        if remaining > 0:
            sleep_fn(remaining)
        generation_window_end = clock()
    except Exception as exc:
        producer_error = type(exc).__name__
        generation_window_end = clock()
    finally:
        producer_done.set()

    queue_at_window_end = work_queue.qsize()
    in_flight_at_window_end = active_workers
    drain_started = clock()
    deadline = drain_started + drain_timeout_seconds
    timed_out = False
    while True:
        with state_lock:
            unfinished = pending_tasks
        if unfinished <= 0:
            break
        if clock() >= deadline:
            timed_out = True
            abort_dispatch.set()
            break
        sleep_fn(min(0.05, max(0.0, deadline - clock())))

    # Active HTTP calls are individually bounded by the client's timeout and max retry count.
    # Join them before a run can be reconciled; queued items are recorded as explicitly unsent.
    executor.shutdown(wait=True, cancel_futures=False)
    for tick, rows in enumerate(generated_batches):
        if results[tick] is None:
            results[tick] = _unsent_batch_result(tick, rows, "delivery_result_missing")
    drain_ended = clock()
    delivery_completed = [outcome.get("delivery_completed_at") for outcome in results
                          if outcome and isinstance(outcome.get("delivery_completed_at"), (int, float))]
    delivery_complete_monotonic = max(delivery_completed, default=generation_window_end)
    unsent_ids = set().union(*(outcome.get("unsent_ids", set()) for outcome in results if outcome))
    return {"results": [outcome for outcome in results if outcome is not None],
        "generated_batches": generated_batches,
        "generated_monotonic_by_id": generated_monotonic_by_id,
        "planned_ticks": ticks, "generated_ticks": len(generated_batches),
        "generation_window_seconds": max(0.0, generation_window_end - producer_start),
        "generation_elapsed_seconds": max(0.0, generation_window_end - producer_start),
        "delivery_window_seconds": max(0.0, delivery_complete_monotonic - producer_start),
        "delivery_complete_monotonic": delivery_complete_monotonic,
        "generation_schedule_delay_ms": metric_summary(schedule_delays_ms),
        "generation_schedule_delays": schedule_delays_ms,
        "generation_overrun_ticks": sum(delay >= interval_seconds * 1000 for delay in schedule_delays_ms),
        "queue_wait_ms": metric_summary(queue_wait_ms),
        "queue_depth_samples": queue_depth_samples, "queue_peak_batches": queue_peak,
        "queue_capacity_batches": queue_capacity, "queue_depth_at_window_end": queue_at_window_end,
        "queue_ending_batches": work_queue.qsize(), "in_flight_at_window_end": in_flight_at_window_end,
        "producer_backpressure_ticks": saturation_ticks, "queue_full_events": full_events,
        "unsent_ids": unsent_ids, "drain_duration_seconds": max(0.0, drain_ended - generation_window_end),
        "drain_deadline_exceeded": timed_out, "producer_error": producer_error}


def aggregate_batch_results(results: list[dict]) -> dict:
    set_keys = ("attempted_ids", "acknowledged_ids", "inserted_ids", "duplicate_ack_ids", "rejected_ids",
                "unresolved_ids", "http_error_ids", "worker_unknown_ids", "missing_ack_ids", "retryable_error_ids",
                "unsent_ids")
    aggregate = {key: set() for key in set_keys}
    aggregate.update({"attempt_count": 0, "retry_count": 0, "failed_attempt_count": 0,
        "missing_ack_occurrences": 0, "retryable_server_errors": 0, "retry_delay_ms": 0.0,
        "http_status_errors": {}, "server_failure_categories": {}, "server_failure_diagnostics": [],
        "transport_errors": {}, "failure_categories": {}, "response_ms": [], "completion_ms": [],
        "server_metrics": {}, "acknowledged_at_by_id": {}})
    for result in results:
        for key in set_keys:
            aggregate[key].update(result.get(key, set()))
        aggregate["attempt_count"] += int(result.get("attempts", 0))
        for key in ("retry_count", "failed_attempt_count", "missing_ack_occurrences", "retryable_server_errors"):
            aggregate[key] += int(result.get(key, 0))
        aggregate["retry_delay_ms"] += float(result.get("retry_delay_ms", 0.0))
        for key in ("http_status_errors", "server_failure_categories", "transport_errors", "failure_categories"):
            for name, value in result.get(key, {}).items():
                aggregate[key][name] = aggregate[key].get(name, 0) + int(value)
        aggregate["server_failure_diagnostics"].extend(result.get("server_failure_diagnostics", []))
        aggregate["response_ms"].extend(result.get("response_ms", []))
        aggregate["acknowledged_at_by_id"].update(result.get("acknowledged_at_by_id", {}))
        if result.get("completion_ms") is not None:
            aggregate["completion_ms"].append(float(result["completion_ms"]))
        for name, values in result.get("server_metrics", {}).items():
            aggregate["server_metrics"].setdefault(name, []).extend(values)
    aggregate["unresolved_http_error_count"] = len(aggregate["http_error_ids"])
    aggregate["unresolved_batch_count"] = sum(bool(r.get("unresolved_ids") or r.get("rejected_ids")) for r in results)
    return aggregate


def reconcile_generated_ids(guard, generated_ids: set[str], attempted_ids: set[str],
                            acknowledged_ids: set[str], worker_unknown_ids: set[str] | None = None) -> dict:
    """Read only this run's IDs before cleanup; never infer loss when reconciliation fails."""
    worker_unknown_ids = worker_unknown_ids or set()
    output = {"available": False, "telemetry_ids": set(), "receipt_ids": set(),
        "confirmed_missing_ids": set(), "persisted_but_ack_missing_ids": set(),
        "acknowledged_but_not_persisted_ids": set(), "partial_persistence_ids": set(),
        "unverified_ids": set(generated_ids), "duplicate_telemetry_record_count": None,
        "duplicate_receipt_record_count": None, "error_category": None}
    if not generated_ids:
        output.update(available=True, unverified_ids=set(), duplicate_telemetry_record_count=0,
                      duplicate_receipt_record_count=0)
        return output
    try:
        from sqlalchemy import func, select
        with guard.Session() as db:
            telemetry_ids = {str(mid) for mid in db.scalars(select(guard.Telemetry.message_id).where(
                guard.Telemetry.message_id.in_(generated_ids))).all()}
            receipt_ids = {str(mid) for mid in db.scalars(select(guard.Receipt.message_id).where(
                guard.Receipt.message_id.in_(generated_ids))).all()}
            telemetry_dupes = db.execute(select(guard.Telemetry.message_id, func.count()).where(
                guard.Telemetry.message_id.in_(generated_ids)).group_by(guard.Telemetry.message_id).having(
                func.count() > 1)).all()
            receipt_dupes = db.execute(select(guard.Receipt.message_id, func.count()).where(
                guard.Receipt.message_id.in_(generated_ids)).group_by(guard.Receipt.message_id).having(
                func.count() > 1)).all()
        persisted_both = telemetry_ids & receipt_ids
        partial = telemetry_ids ^ receipt_ids
        confirmed_missing = attempted_ids - telemetry_ids - receipt_ids - worker_unknown_ids
        ack_without_db = acknowledged_ids - persisted_both
        output.update(available=True, telemetry_ids=telemetry_ids, receipt_ids=receipt_ids,
            confirmed_missing_ids=confirmed_missing, persisted_but_ack_missing_ids=persisted_both - acknowledged_ids,
            acknowledged_but_not_persisted_ids=ack_without_db, partial_persistence_ids=partial,
            unverified_ids=partial | (worker_unknown_ids - persisted_both) | ack_without_db,
            duplicate_telemetry_record_count=sum(max(0, int(count) - 1) for _, count in telemetry_dupes),
            duplicate_receipt_record_count=sum(max(0, int(count) - 1) for _, count in receipt_dupes))
    except Exception as exc:
        output["error_category"] = type(exc).__name__
    return output


def performance_summaries(aggregate: dict) -> dict:
    mapping = {"sql_statements": "sql_statements_per_batch",
        "authentication_sql_statements": "authentication_sql_statements",
        "ingestion_sql_statements": "ingestion_sql_statements", "persistence_ms": "server_persistence_ms",
        "db_execute_ms": "database_execute_ms", "db_transaction_ms": "database_transaction_ms",
        "pool_acquisition_ms": "database_pool_acquisition_ms", "authentication_ms": "authentication_ms",
        "transaction_execution_ms": "transaction_execution_ms", "commit_ms": "commit_ms",
        "advisory_lock_wait_ms": "advisory_lock_wait_ms", "advisory_lock_query_ms": "advisory_lock_query_ms",
        "advisory_lock_round_trip_ms": "advisory_lock_round_trip_ms", "snapshot_lock_wait_ms": "snapshot_lock_wait_ms"}
    return {output_key: metric_summary(aggregate.get("server_metrics", {}).get(input_key, []))
            for input_key, output_key in mapping.items()}
