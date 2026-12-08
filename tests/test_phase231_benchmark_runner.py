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
