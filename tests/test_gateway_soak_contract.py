from __future__ import annotations
import asyncio
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from gateway_soak_harness import (PROFILES, _cpu_percent_samples, _offline_origin_backlog_metrics,
    _proc_sample, _summary, _summary_with_elapsed, evaluate_acceptance,
    validate_required_resource_measurements)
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


def _accepted_resource_validation():
    return {"available": True, "failed_measurements": [], "measurements": {},
        "performance_criteria": {"post_drain_growth_zero": {"passed": True, "value": 0.0, "reason": None}}}


def _acceptance(run=None, **overrides):
    args = {"generated_ids": {"a", "b"}, "source_ids": {"a", "b"},
        "manifest_ids": {"a", "b"}, "attempted_ids": {"a", "b"},
        "acknowledged_ids": {"a", "b"}, "persisted_ids": {"a", "b"},
        "receipt_ids": {"a", "b"}, "unknown_ids": set(), "missing_ids": set(),
        "duplicate_rows": 0, "snapshot_ordering_verified": True,
        "settlement_confirmed": True, "resource_validation": _accepted_resource_validation()}
    args.update(overrides)
    return evaluate_acceptance(run or _accepted_run(), **args)


def _sanitized_cloud_resource_report():
    def summary(count=692, p95=1.0, maximum=2.0, end=1.0):
        return {"count": count, "p50": 0.5, "p95": p95, "max": maximum,
                "end": end, "trend_per_hour": 0.0}
    def process(rss_baseline, rss_warmup, rss_end, cpu_p95, cpu_max, threads_max, fds_max):
        return {"availability": True, "sample_count": 692,
            "rss_bytes": {"baseline": {"count": 1, "end": rss_baseline},
                "warmup": {"count": 8, "end": rss_warmup},
                "full_run": summary(p95=rss_end, maximum=rss_end, end=rss_end)},
            "vms_bytes": {"full_run": summary()},
            "thread_count": {"full_run": summary(p95=threads_max, maximum=threads_max, end=threads_max)},
            "fd_count": {"full_run": summary(p95=fds_max, maximum=fds_max, end=fds_max)},
            "cpu_percent": {"full_run": summary(count=691, p95=cpu_p95, maximum=cpu_max, end=cpu_p95)}}
    return {"resource_report": {"gateway": process(46_743_552, 77_139_968, 80_338_944, 1.768, 4.792, 5, 13),
        "api": process(109_674_496, 112_541_696, 115_621_888, 1.396, 2.600, 9, 23),
        "sampling": {"availability": True, "sample_count": 692},
        "queue": {"availability": {"backlog_growth_during_generation": True,
            "drain_growth_after_generation_end": True, "post_drain_growth": True},
            "backlog_growth_during_generation": 6.0,
            "drain_growth_after_generation_end": -3.0, "post_drain_growth": 0.0}},
        "final_queue": {"pending": 0, "history_pending": 0, "live_pending": 0,
            "in_flight": 0, "blocked_pending": 0, "failed": 0,
            "sqlite_integrity": "ok", "sqlite_bytes": 13_389_824,
            "wal_bytes": 4_152_992}}


def _resource_run(report=None):
    run = _sanitized_cloud_resource_report()
    if report is not None:
        run["resource_report"] = report
    run.update({"opcua_metrics": {"available": True, "source_read_count": 5367,
            "machine_read_latency_ms": {"count": 5367, "p95": 2.0}},
        "scheduling_metrics": {"available": True,
            "poll_start_drift_ms": {"count": 5367, "p95": 40.0},
            "poll_elapsed_to_sample_ms": {"count": 5367, "p95": 50.0}},
        "sampling_metrics": {"available": True, "machine_count": 3, "clock_anomaly_count": 0,
            "interval_seconds": {"p95": 2.293}, "delay_ms": {"p95": 292.951},
            "source_read_count_by_machine": {"machine_1": 1789, "machine_2": 1789, "machine_3": 1789}},
        "http_metrics": {"response_latency_ms": {"count": 2167, "p95": 25.0}},
        "gateway_timing_aggregates": {"clock_or_stamp_anomaly_count": 0,
            "gateway_source_read_to_ack_ms": {"count": 5367, "p95": 200.0},
            "source_sample_to_ack_ms": {"count": 5367, "p95": 250.0}},
        "live_latency_populations_ms": {"populations_are_disjoint": True,
            "healthy_source_read_to_ack": {"count": 3000, "p95": 5063.282},
            "interruption_origin_source_read_to_ack": {"count": 672, "p95": 509125.050}}})
    return run


def test_real_cloud_zero_growth_report_is_available_and_performance_passes():
    run = _resource_run()
    resource = run["resource_report"]
    # This is the defective cloud caller predicate, retained here to prove the regression.
    old_required = [resource["gateway"]["availability"], resource["api"]["availability"],
        resource["queue"]["backlog_growth_during_generation"],
        resource["queue"]["drain_growth_after_generation_end"],
        resource["queue"]["post_drain_growth"], run["final_queue"]["sqlite_integrity"] == "ok"]
    assert all(old_required) is False
    validated = validate_required_resource_measurements(run)
    assert validated["available"] is True, validated
    assert validated["failed_measurements"] == []
    assert validated["measurements"]["queue.backlog_growth_during_generation"]["value"] == 6.0
    assert validated["measurements"]["queue.drain_growth_after_generation_end"]["value"] == -3.0
    assert validated["measurements"]["queue.post_drain_growth"]["value"] == 0.0
    assert validated["performance_criteria"]["post_drain_growth_zero"]["passed"] is True


@pytest.mark.parametrize(("bad_value", "reason"), [
    (None, "null"), (True, "boolean_not_numeric"), ("0.0", "not_numeric"),
    (float("nan"), "non_finite"), (float("inf"), "non_finite"),
])
def test_required_signed_growth_rejects_invalid_values(bad_value, reason):
    run = _resource_run()
    run["resource_report"]["queue"]["post_drain_growth"] = bad_value
    result = validate_required_resource_measurements(run)
    assert result["available"] is False
    assert result["measurements"]["queue.post_drain_growth"]["valid"] is False
    assert result["measurements"]["queue.post_drain_growth"]["reason"] == reason
    assert result["measurements"]["queue.post_drain_growth"]["value"] is None


def test_missing_signed_growth_is_not_substituted_with_zero():
    run = _resource_run()
    del run["resource_report"]["queue"]["post_drain_growth"]
    result = validate_required_resource_measurements(run)
    assert result["available"] is False
    assert result["measurements"]["queue.post_drain_growth"] == {
        "valid": False, "value": None, "reason": "missing"}


def test_positive_post_drain_growth_is_measured_but_fails_zero_growth_criterion():
    run = _resource_run()
    run["resource_report"]["queue"]["post_drain_growth"] = 1.0
    result = validate_required_resource_measurements(run)
    assert result["available"] is True
    assert result["measurements"]["queue.post_drain_growth"]["value"] == 1.0
    assert result["performance_criteria"]["post_drain_growth_zero"] == {
        "passed": False, "value": 1.0, "reason": "nonzero_growth"}
    assert "post_drain_queue_growth_nonzero" in _acceptance(resource_validation=result)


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
    failures = _acceptance(resource_validation={"available": False,
        "performance_criteria": {"post_drain_growth_zero": {"passed": False}}})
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


def test_markdown_soak_report_explains_resource_failure_and_preserves_nulls(tmp_path, monkeypatch):
    import sys
    sys.path.insert(0, str(ROOT / "scripts"))
    from cloud_gateway_soak_e2e import _blocked, _write
    target = tmp_path / "soak.json"
    monkeypatch.setenv("ERPSON_CLOUD_GATEWAY_SOAK_REPORT", str(target))
    report = _blocked("required_resource_measurement_unavailable")
    report.update(status="failed", workload_started=True,
        resource_measurement_validation={"available": False,
            "failed_measurements": ["queue.post_drain_growth"], "measurements": {
                "queue.post_drain_growth": {"valid": False, "value": None, "reason": "null"}},
            "performance_criteria": {"post_drain_growth_zero": {
                "passed": False, "value": None, "reason": "measurement_unavailable_or_invalid"}}})
    _write(report)
    markdown = target.with_suffix(".md").read_text()
    assert "Resource measurement availability: `False`" in markdown
    assert "queue.post_drain_growth" in markdown
    assert '"value": null' in markdown
    assert target.is_file()


def test_unavailable_process_measurements_stay_null_and_non_diagnostic():
    value = _proc_sample(None)
    assert value["available"] is False
    assert value["rss_bytes"] is value["vms_bytes"] is value["thread_count"] is value["fd_count"] is None
    empty = _summary([])
    assert empty["count"] == 0 and empty["p95"] is None and empty["max"] is None


def test_offline_origin_backlog_completion_is_separate_from_fresh_ack_recovery():
    fault = {"started_epoch": 100.0, "ended_epoch": 130.0}
    metrics = _offline_origin_backlog_metrics(fault,
        {"offline-a": 110.0, "offline-b": 120.0, "healthy": 131.0},
        {"offline-a": 131.0, "offline-b": 133.25, "healthy": 131.5})
    assert metrics == {"offline_origin_source_count": 2,
        "offline_origin_acknowledged_count": 2,
        "offline_origin_backlog_completion_seconds": 3.25}
    incomplete = _offline_origin_backlog_metrics(fault,
        {"offline-a": 110.0, "offline-b": 120.0}, {"offline-a": 131.0})
    assert incomplete["offline_origin_acknowledged_count"] == 1
    assert incomplete["offline_origin_backlog_completion_seconds"] is None


def test_resource_trends_use_actual_elapsed_timestamps():
    result = _summary_with_elapsed([10.0, 20.0, 30.0], [0.0, 2.0, 12.0])
    assert result["trend_per_hour"] == 6000.0
    assert result["trend_elapsed_seconds"] == 12.0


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
