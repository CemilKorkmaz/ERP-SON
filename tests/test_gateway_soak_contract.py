from __future__ import annotations
import asyncio
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from gateway_soak_harness import PROFILES, _cpu_percent_samples, _proc_sample, _summary, evaluate_acceptance
from gateway_recovery_harness import GatewayFaultProxy


def _accepted_run():
    return {"generation_target_seconds": 180, "generation_measured_seconds": 180,
        "interruptions": [{"blocked_requests": 1, "blocked_batches": 1, "blocked_messages": 1,
            "requested_duration_seconds": 30, "measured_duration_seconds": 30, "queue_depth_at_start": 0,
            "queue_depth_before_recovery": 1, "queue_growth_during_fault": 1}],
        "recovery_proofs": [{"recovery_observed": True,
            "healthy_window_target_seconds": 30, "healthy_window_observed_seconds": 30}],
        "source_reads_continue_during_fault": True,
        "gateway_shutdown": {"graceful": True}, "gateway_process_terminated_by_harness": False,
        "final_queue": {**{key: 0 for key in
            ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")},
            "sqlite_integrity": "ok"},
        "proxy": {"upstream_transport_error_count": 0, "upstream_http_error_count": 0}}


def _acceptance(run=None, **overrides):
    args = {"generated_ids": {"a", "b"}, "source_ids": {"a", "b"},
        "manifest_ids": {"a", "b"}, "attempted_ids": {"a", "b"},
        "acknowledged_ids": {"a", "b"}, "persisted_ids": {"a", "b"},
        "receipt_ids": {"a", "b"}, "unknown_ids": set(), "missing_ids": set(),
        "duplicate_rows": 0, "snapshot_ordering_verified": True,
        "settlement_confirmed": True, "resource_measurements_available": True}
    args.update(overrides)
    return evaluate_acceptance(run or _accepted_run(), **args)


def test_profiles_are_distinct_and_faults_include_healthy_recovery_windows():
    assert PROFILES["short"]["generation_seconds"] == 180
    assert "not a one-hour soak" in PROFILES["short"]["description"]
    assert PROFILES["short"]["faults"] == ((45, 30),)
    assert PROFILES["long"]["generation_seconds"] == 3600
    assert tuple(item[1] for item in PROFILES["long"]["faults"]) == (30, 120, 300)
    starts = [item[0] for item in PROFILES["long"]["faults"]]
    assert starts == sorted(starts)
    assert all(a + span + 30 <= b for (a, span), (b, _) in
               zip(PROFILES["long"]["faults"], PROFILES["long"]["faults"][1:]))


def test_shared_acceptance_passes_only_complete_id_reconciliation_and_measurements():
    assert _acceptance() == []
    failures = _acceptance(resource_measurements_available=False)
    assert "required_resource_measurement_unavailable" in failures
    assert "database_telemetry_receipt_reconciliation_failed" in _acceptance(receipt_ids={"a"})
    assert "durable_queue_id_settlement_mismatch" not in _acceptance()  # runner adds queue-ID category
    bad_run = _accepted_run()
    bad_run["final_queue"]["failed"] = None
    assert "strict_final_queue_categories_not_empty_or_unavailable" in _acceptance(bad_run)
    bool_queue = _accepted_run()
    bool_queue["final_queue"]["pending"] = False
    assert "strict_final_queue_categories_not_empty_or_unavailable" in _acceptance(bool_queue)
    bool_measurement = _accepted_run()
    bool_measurement["generation_measured_seconds"] = True
    assert "generation_window_short" in _acceptance(bool_measurement)
    malformed_fault = _accepted_run()
    malformed_fault["interruptions"][0]["blocked_requests"] = True
    assert "fault_measurement_not_observed" in _acceptance(malformed_fault)
    assert "server_settlement_unconfirmed" in _acceptance(settlement_confirmed=False)
    assert "polling_or_live_recovery_not_proven" in _acceptance(
        run={**_accepted_run(), "source_reads_continue_during_fault": False})
    assert "unexpected_transport_failure_observed" in _acceptance(
        run={**_accepted_run(), "proxy": {"upstream_transport_error_count": True,
            "upstream_http_error_count": 0}})


def test_unavailable_process_measurements_stay_null_and_non_diagnostic():
    value = _proc_sample(None)
    assert value["available"] is False
    assert value["rss_bytes"] is value["vms_bytes"] is value["thread_count"] is value["fd_count"] is None
    empty = _summary([])
    assert empty["count"] == 0 and empty["p95"] is None and empty["max"] is None


def test_process_cpu_utilization_is_derived_from_cumulative_proc_samples():
    rows = [
        {"elapsed": 0, "gateway": {"available": True, "cpu_time_seconds": 1.0}},
        {"elapsed": 5, "gateway": {"available": True, "cpu_time_seconds": 1.5}},
        {"elapsed": 10, "gateway": {"available": True, "cpu_time_seconds": 2.0}},
    ]
    assert _cpu_percent_samples(rows, "gateway") == [(5.0, 10.0), (10.0, 10.0)]
    sample = _proc_sample(__import__("os").getpid())
    assert sample["available"] is True and sample["cpu_time_seconds"] >= 0


def test_fault_proxy_classifies_batch_and_message_populations_separately():
    async def exercise():
        proxy = GatewayFaultProxy("http://127.0.0.1:8000")
        proxy.blocked = True
        events = []
        body = b'{"messages":[{"message_id":"synthetic-1"},{"message_id":"synthetic-2"}]}'
        def receiver(payload):
            received = False
            async def receive():
                nonlocal received
                if not received:
                    received = True
                    return {"type": "http.request", "body": payload, "more_body": False}
                return {"type": "http.disconnect"}
            return receive
        async def send(event): events.append(event)
        scope = {"type": "http", "path": "/api/telemetry/ingest/batch", "method": "POST",
            "headers": [], "query_string": b""}
        await proxy(scope, receiver(body), send)
        heartbeat_scope = {**scope, "path": "/api/gateway/heartbeat"}
        await proxy(heartbeat_scope, receiver(b"{}"), send)
        assert proxy.request_count == 2
        assert proxy.blocked_request_count == proxy.total_blocked_request_count == 2
        assert proxy.blocked_batch_count == proxy.total_blocked_batch_count == 1
        assert proxy.blocked_heartbeat_count == proxy.total_blocked_heartbeat_count == 1
        assert proxy.blocked_other_count == 0
        assert proxy.blocked_message_count == proxy.total_blocked_message_count == 2
        assert proxy.request_count_by_population["batch"] == 1
        assert proxy.request_count_by_population["heartbeat"] == 1
        assert proxy.request_count_by_population["fault_response"] == 2
        assert next(event["status"] for event in events if event["type"] == "http.response.start") == 503
        assert proxy.response_observations[0]["message_count"] == 2
    asyncio.run(exercise())


def test_retry_populations_are_not_conflated_by_contract():
    source = Path("scripts/gateway_soak_harness.py").read_text()
    assert "retry_message_attempt_events" in source
    assert "http_batch_request_count" in source
    assert "http_request_count_including_heartbeat" in source
    assert "fault_http_response_count" in source
    assert "fault_batch_attempt_count" in source
    assert "fault_message_attempt_count" in source
