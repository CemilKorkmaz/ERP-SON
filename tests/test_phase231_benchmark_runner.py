from __future__ import annotations

import sys
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
import importlib.util

_runner_spec = importlib.util.spec_from_file_location("phase231_benchmark_runner_test", ROOT / "scripts/phase231_benchmark_runner.py")
_runner = importlib.util.module_from_spec(_runner_spec)
_runner_spec.loader.exec_module(_runner)
run_concurrent_batches = _runner.run_concurrent_batches
send_batch_with_retry = _runner.send_batch_with_retry
run_bounded_normal_producer = _runner.run_bounded_normal_producer


def _rows(*ids):
    return [{"message_id": value, "payload": {"temperature": i}} for i, value in enumerate(ids)]


def _accepted(items, duplicates=()):
    duplicates = set(duplicates)
    return httpx.Response(200, json={"results": [
        {"message_id": item["message_id"], "accepted": True,
         "duplicate": item["message_id"] in duplicates,
         "status": "duplicate" if item["message_id"] in duplicates else "inserted"}
        for item in items
    ], "performance": {"sql_statements": 9, "authentication_ms": 1.5}})


def test_read_error_after_commit_retries_identical_ids_and_reports_duplicate_ack():
    rows = _rows("a", "b")
    persisted = set()
    requests = []

    def handler(request):
        body = request.read()
        requests.append(body)
        import json
        sent = json.loads(body)["messages"]
        if len(requests) == 1:
            persisted.update(row["message_id"] for row in sent)  # commit happened, response lost
            raise httpx.ReadError("synthetic response reset", request=request)
        assert {row["message_id"] for row in sent} == persisted
        return _accepted(sent, duplicates=persisted)

    sleeps = []
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        outcome = send_batch_with_retry(client, "https://local.invalid/ingest", rows, {},
            max_attempts=3, sleep_fn=sleeps.append, random_fn=lambda _a, _b: 0.0)

    assert len(requests) == 2
    assert requests[0] == requests[1]  # exact payload and stable message IDs across retry
    assert outcome["attempted_ids"] == {"a", "b"}
    assert outcome["acknowledged_ids"] == {"a", "b"}
    assert outcome["duplicate_ack_ids"] == {"a", "b"}
    assert outcome["inserted_ids"] == set()
    assert outcome["transport_errors"] == {"ReadError": 1}
    assert outcome["retry_count"] == 1 and outcome["unresolved_ids"] == set()
    assert sleeps == [.15]


def test_exhausted_transport_error_is_unverified_not_proven_missing():
    rows = _rows("a", "b")
    with httpx.Client(transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(httpx.ReadError("lost response", request=request)))) as client:
        outcome = send_batch_with_retry(client, "https://local.invalid/ingest", rows, {},
            max_attempts=1, sleep_fn=lambda _seconds: None)
    assert outcome["attempted_ids"] == {"a", "b"}
    assert outcome["http_error_ids"] == {"a", "b"}
    assert outcome["worker_unknown_ids"] == {"a", "b"}
    assert outcome["unresolved_ids"] == {"a", "b"}


def test_partial_missing_ack_retries_only_unacknowledged_original_payload():
    rows = _rows("a", "b")
    requests = []

    def handler(request):
        import json
        sent = json.loads(request.read())["messages"]
        requests.append(sent)
        if len(requests) == 1:
            return httpx.Response(200, json={"results": [
                {"message_id": "a", "accepted": True, "duplicate": False, "status": "inserted"}]})
        return _accepted(sent)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        outcome = send_batch_with_retry(client, "https://local.invalid/ingest", rows, {},
            sleep_fn=lambda _seconds: None, random_fn=lambda _a, _b: 0.0)

    assert [item["message_id"] for item in requests[0]] == ["a", "b"]
    assert requests[1] == [rows[1]]
    assert outcome["acknowledged_ids"] == {"a", "b"}
    assert outcome["missing_ack_ids"] == {"b"}
    assert outcome["missing_ack_occurrences"] == 1
    assert outcome["unresolved_ids"] == set()


def test_retryable_http_status_is_bounded_and_terminal_status_is_not_retried():
    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(503)
        return _accepted([{ "message_id": "a" }])

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        recovered = send_batch_with_retry(client, "https://local.invalid/ingest", _rows("a"), {},
            sleep_fn=lambda _seconds: None, random_fn=lambda _a, _b: 0.0)
    assert len(calls) == 2
    assert recovered["acknowledged_ids"] == {"a"}
    assert recovered["http_status_errors"] == {"503": 1}
    assert recovered["retryable_server_errors"] == 1
    assert recovered["unresolved_ids"] == set()

    calls.clear()
    with httpx.Client(transport=httpx.MockTransport(lambda request: (calls.append(1), httpx.Response(422))[1])) as client:
        terminal = send_batch_with_retry(client, "https://local.invalid/ingest", _rows("a"), {},
            sleep_fn=lambda _seconds: None, random_fn=lambda _a, _b: 0.0)
    assert len(calls) == 1
    assert terminal["rejected_ids"] == terminal["http_error_ids"] == {"a"}


def test_independent_producer_keeps_monotonic_cadence_while_http_delivery_is_slower():
    import time
    generated_at = []
    def factory(tick, scheduled, actual):
        return [{"message_id": f"{tick}-{machine}"} for machine in range(3)]
    def sender(index, rows):
        time.sleep(.08)  # deliberately slower than the .03-second source interval
        ids = {row["message_id"] for row in rows}
        return {"batch_index": index, "attempts": 1, "attempted_ids": ids,
            "acknowledged_ids": ids, "inserted_ids": ids, "duplicate_ack_ids": set(),
            "rejected_ids": set(), "unresolved_ids": set(), "http_error_ids": set(),
            "worker_unknown_ids": set(), "unsent_ids": set(), "missing_ack_ids": set(),
            "retryable_error_ids": set(), "retry_count": 0, "failed_attempt_count": 0,
            "missing_ack_occurrences": 0, "retryable_server_errors": 0, "retry_delay_ms": 0,
            "response_ms": [], "completion_ms": 80, "server_metrics": {},
            "failure_categories": {}, "transport_errors": {}, "http_status_errors": {},
            "acknowledged_at_by_id": {mid: time.monotonic() for mid in ids}}
    result = run_bounded_normal_producer(factory, sender, duration_seconds=.12,
        interval_seconds=.03, max_workers=1, queue_capacity=4, drain_timeout_seconds=1)
    assert result["generated_ticks"] == result["planned_ticks"] == 4
    assert .11 <= result["generation_window_seconds"] < .25
    assert result["delivery_window_seconds"] > result["generation_window_seconds"]
    assert result["queue_peak_batches"] <= result["queue_capacity_batches"] == 4
    assert result["queue_ending_batches"] == 0
    assert not result["unsent_ids"]
    assert len(result["results"]) == 4


def test_bounded_producer_marks_unattempted_work_when_final_drain_expires():
    import time
    def factory(tick, _scheduled, _actual):
        return [{"message_id": f"{tick}-{machine}"} for machine in range(3)]
    def slow_sender(index, rows):
        time.sleep(.12)
        ids = {row["message_id"] for row in rows}
        return {"batch_index": index, "attempts": 1, "attempted_ids": ids,
            "acknowledged_ids": ids, "inserted_ids": ids, "duplicate_ack_ids": set(),
            "rejected_ids": set(), "unresolved_ids": set(), "http_error_ids": set(),
            "worker_unknown_ids": set(), "retry_count": 0, "failed_attempt_count": 0,
            "response_ms": [], "completion_ms": 120, "server_metrics": {},
            "failure_categories": {}, "transport_errors": {}, "http_status_errors": {}}
    result = run_bounded_normal_producer(factory, slow_sender, duration_seconds=.04,
        interval_seconds=.02, max_workers=1, queue_capacity=2, drain_timeout_seconds=.005)
    assert result["drain_deadline_exceeded"] is True
    assert result["generated_ticks"] == 2
    assert len(result["unsent_ids"]) == 3
    assert result["results"][1]["failure_categories"] == {"bounded_drain_expired": 3}
    assert result["queue_ending_batches"] == 0


def test_bounded_producer_reports_partial_generation_without_indexing_missing_batches():
    def factory(tick, _scheduled, _actual):
        if tick == 2:
            raise RuntimeError("fixture generator failed")
        return [{"message_id": f"generated-{tick}"}]
    def sender(index, rows):
        ids = {row["message_id"] for row in rows}
        return {"batch_index": index, "attempts": 1, "attempted_ids": ids,
            "acknowledged_ids": ids, "inserted_ids": ids, "duplicate_ack_ids": set(),
            "rejected_ids": set(), "unresolved_ids": set(), "http_error_ids": set(),
            "worker_unknown_ids": set(), "unsent_ids": set(), "missing_ack_ids": set(),
            "retryable_error_ids": set(), "retry_count": 0, "failed_attempt_count": 0,
            "missing_ack_occurrences": 0, "retryable_server_errors": 0, "retry_delay_ms": 0,
            "response_ms": [], "completion_ms": 1, "server_metrics": {},
            "failure_categories": {}, "transport_errors": {}, "http_status_errors": {},
            "acknowledged_at_by_id": {}}
    result = run_bounded_normal_producer(factory, sender, duration_seconds=.08,
        interval_seconds=.02, max_workers=1, queue_capacity=4, drain_timeout_seconds=1)
    assert result["planned_ticks"] == 4 and result["generated_ticks"] == 2
    assert result["producer_error"] == "RuntimeError"
    assert len(result["results"]) == 2
    assert result["results"][0]["acknowledged_ids"] == {"generated-0"}


def test_bounded_producer_rejects_a_queue_smaller_than_the_finite_schedule():
    import pytest
    with pytest.raises(ValueError, match="cover every scheduled tick"):
        run_bounded_normal_producer(lambda *_: _rows("a"), lambda *_: {},
            duration_seconds=.04, interval_seconds=.02, queue_capacity=1)


def test_server_http_500_category_is_safe_and_preserved_in_batch_outcome():
    response = httpx.Response(500, json={"detail": {"message": "generic",
        "error_category": "deadlock", "failure_stage": "advisory_lock", "sqlstate": "40P01"}})
    with httpx.Client(transport=httpx.MockTransport(lambda _request: response)) as client:
        outcome = send_batch_with_retry(client, "https://local.invalid/ingest", _rows("a"), {},
            max_attempts=1, sleep_fn=lambda _seconds: None)
    assert outcome["http_status_errors"] == {"500": 1}
    assert outcome["server_failure_categories"] == {"deadlock": 1}
    assert outcome["http_error_ids"] == {"a"}
    assert outcome["worker_unknown_ids"] == {"a"}


def test_postgres_connection_limit_503_is_preserved_and_not_retried():
    requests = []
    def respond(request):
        requests.append(request)
        return httpx.Response(503, json={"detail": {"message": "database unavailable",
            "error_category": "postgres_connection_limit", "failure_stage": "auth_connection_open",
            "failure_subtype": "postgres_connection_limit", "sqlstate": "53300", "retryable": False}})
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        outcome = send_batch_with_retry(client, "https://local.invalid/ingest", _rows("a"), {},
            max_attempts=3, sleep_fn=lambda _seconds: None)
    assert len(requests) == 1
    assert outcome["attempts"] == 1 and outcome["retry_count"] == 0
    assert outcome["server_failure_categories"] == {"postgres_connection_limit": 1}
    assert outcome["server_failure_diagnostics"][0]["sqlstate"] == "53300"
    assert outcome["server_failure_diagnostics"][0]["retryable"] is False


def test_worker_exception_does_not_erase_other_completed_batch_results():
    chunks = [_rows("a"), _rows("b"), _rows("c")]

    def sender(_client, _url, rows, _headers, index):
        if index == 1:
            raise httpx.ReadError("injected worker failure")
        ids = {row["message_id"] for row in rows}
        return {"batch_index": index, "attempts": 1, "attempted_ids": ids,
            "acknowledged_ids": ids, "inserted_ids": ids, "duplicate_ack_ids": set(),
            "rejected_ids": set(), "unresolved_ids": set(), "http_error_ids": set(),
            "worker_unknown_ids": set(), "missing_ack_ids": set(), "retryable_error_ids": set(),
            "retry_count": 0, "failed_attempt_count": 0, "missing_ack_occurrences": 0,
            "retryable_server_errors": 0, "retry_delay_ms": 0, "response_ms": [],
            "completion_ms": 1.0, "server_metrics": {}, "failure_categories": {},
            "transport_errors": {}, "http_status_errors": {}}

    results = run_concurrent_batches(None, "unused", chunks, {}, max_workers=3, send_fn=sender)
    assert [result["batch_index"] for result in results] == [0, 1, 2]
    assert results[0]["acknowledged_ids"] == {"a"}
    assert results[2]["acknowledged_ids"] == {"c"}
    assert results[1]["worker_unknown_ids"] == {"b"}
    assert results[1]["unresolved_ids"] == {"b"}
