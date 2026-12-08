"""Bounded per-batch HTTP retry, result aggregation and exact-ID reconciliation helpers."""
from __future__ import annotations

import concurrent.futures
import random
import time
from concurrent.futures import as_completed
from typing import Any

import httpx

RETRYABLE_STATUS_CODES = {408, 425, 429}
MAX_BATCH_ATTEMPTS = 3  # one original request plus at most two bounded retries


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
    return {"batch_index": batch_index, "attempts": 0, "attempted_ids": set(),
        "acknowledged_ids": set(), "inserted_ids": set(), "duplicate_ack_ids": set(),
        "rejected_ids": set(), "unresolved_ids": ids, "http_error_ids": ids,
        "worker_unknown_ids": ids, "missing_ack_ids": set(), "retryable_error_ids": set(),
        "missing_ack_occurrences": 0, "retry_count": 0,
        "failed_attempt_count": 1, "transport_errors": {failure_category: 1},
        "http_status_errors": {}, "retryable_server_errors": 0, "retry_delay_ms": 0.0,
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
        "retryable_server_errors": 0, "retry_delay_ms": 0.0, "response_ms": [],
        "completion_ms": None, "server_metrics": {}, "failure_categories": {}}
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

        result["response_ms"].append((time.perf_counter() - request_started) * 1000)
        status_code = int(response.status_code)
        if status_code != 200:
            count(result["http_status_errors"], str(status_code))
            result["failed_attempt_count"] += 1
            retryable = status_code in RETRYABLE_STATUS_CODES or 500 <= status_code <= 599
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
            for key in ("sql_statements", "persistence_ms", "db_execute_ms", "db_transaction_ms",
                        "pool_acquisition_ms", "authentication_ms", "transaction_execution_ms",
                        "commit_ms", "advisory_lock_wait_ms", "snapshot_lock_wait_ms"):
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
                if outcome.get("duplicate") is True:
                    result["duplicate_ack_ids"].add(mid)
                else:
                    result["inserted_ids"].add(mid)
                pending.pop(mid, None)
            elif outcome.get("status") == "retry":
                retry_ids.add(mid)
                result["retryable_error_ids"].add(mid)
                result["retryable_server_errors"] += 1
            else:
                result["rejected_ids"].add(mid)
                category = str(outcome.get("error_category") or "application_rejected")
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


def aggregate_batch_results(results: list[dict]) -> dict:
    set_keys = ("attempted_ids", "acknowledged_ids", "inserted_ids", "duplicate_ack_ids", "rejected_ids",
                "unresolved_ids", "http_error_ids", "worker_unknown_ids", "missing_ack_ids", "retryable_error_ids")
    aggregate = {key: set() for key in set_keys}
    aggregate.update({"attempt_count": 0, "retry_count": 0, "failed_attempt_count": 0,
        "missing_ack_occurrences": 0, "retryable_server_errors": 0, "retry_delay_ms": 0.0,
        "http_status_errors": {}, "transport_errors": {}, "failure_categories": {},
        "response_ms": [], "completion_ms": [], "server_metrics": {}})
    for result in results:
        for key in set_keys:
            aggregate[key].update(result.get(key, set()))
        aggregate["attempt_count"] += int(result.get("attempts", 0))
        for key in ("retry_count", "failed_attempt_count", "missing_ack_occurrences", "retryable_server_errors"):
            aggregate[key] += int(result.get(key, 0))
        aggregate["retry_delay_ms"] += float(result.get("retry_delay_ms", 0.0))
        for key in ("http_status_errors", "transport_errors", "failure_categories"):
            for name, value in result.get(key, {}).items():
                aggregate[key][name] = aggregate[key].get(name, 0) + int(value)
        aggregate["response_ms"].extend(result.get("response_ms", []))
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
    mapping = {"sql_statements": "sql_statements_per_batch", "persistence_ms": "server_persistence_ms",
        "db_execute_ms": "database_execute_ms", "db_transaction_ms": "database_transaction_ms",
        "pool_acquisition_ms": "database_pool_acquisition_ms", "authentication_ms": "authentication_ms",
        "transaction_execution_ms": "transaction_execution_ms", "commit_ms": "commit_ms",
        "advisory_lock_wait_ms": "advisory_lock_wait_ms", "snapshot_lock_wait_ms": "snapshot_lock_wait_ms"}
    return {output_key: metric_summary(aggregate.get("server_metrics", {}).get(input_key, []))
            for input_key, output_key in mapping.items()}
