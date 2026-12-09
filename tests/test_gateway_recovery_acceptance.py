import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from gateway_recovery_acceptance import (  # noqa: E402
    QUEUE_COUNT_FIELDS,
    recovery_acceptance,
    targeted_idempotency_acceptance,
    validated_count,
)


def complete_snapshot(**overrides):
    value = {"exists": True, **{field: 0 for field in QUEUE_COUNT_FIELDS}}
    value.update(overrides)
    return value


def assess(snapshot=None, **kwargs):
    return recovery_acceptance(
        complete_snapshot() if snapshot is None else snapshot,
        sqlite_integrity="ok",
        graceful_shutdown=True,
        generated_ids=set(),
        acknowledged_ids=set(),
        **kwargs,
    )


def test_actual_recovery_predicate_accepts_measured_integer_zero():
    assert (int(0 or -1) == 0) is False  # exact reported cloud predicate defect
    assert recovery_acceptance(complete_snapshot(), sqlite_integrity="ok",
        graceful_shutdown=True, generated_ids={"acknowledged"},
        acknowledged_ids={"acknowledged"})["passed"] is True


def test_positive_queue_counts_fail_closed():
    for field in QUEUE_COUNT_FIELDS:
        result = assess(complete_snapshot(**{field: 2}))
        assert result["passed"] is False
        assert f"queue_not_empty:{field}" in result["failed_conditions"]


def test_negative_missing_null_boolean_and_malformed_counts_are_unavailable():
    for value in (-1, None, True, False, "0", "not-a-count", 0.0, [], {}):
        assert validated_count({"total": value}, "total") is None
        result = assess(complete_snapshot(total=value))
        assert result["passed"] is False
        assert "queue_measurement_unavailable:total" in result["failed_conditions"]
        assert result["final_queue_measurements"]["total"] is None


def test_missing_sqlite_snapshot_is_never_a_zero_queue(tmp_path):
    from gateway_backlog_harness import queue_snapshot

    snapshot = queue_snapshot(tmp_path / "not-created.sqlite3")
    assert snapshot["exists"] is False
    assert all(snapshot[field] is None for field in QUEUE_COUNT_FIELDS)
    result = assess(snapshot)
    assert result["passed"] is False
    assert "sqlite_snapshot_unavailable" in result["failed_conditions"]
    assert result["final_queue_measurements"]["total"] is None


def test_nonempty_error_queue_fails_with_measured_count():
    result = assess(complete_snapshot(failed=1))
    assert result["passed"] is False
    assert "queue_not_empty:failed" in result["failed_conditions"]
    assert result["final_queue_measurements"]["failed"] == 1


def test_incomplete_ack_reconciliation_fails():
    result = recovery_acceptance(complete_snapshot(), sqlite_integrity="ok",
        graceful_shutdown=True, generated_ids={"id-1", "id-2"}, acknowledged_ids={"id-1"})
    assert result["passed"] is False
    assert "generated_ids_without_valid_ack" in result["failed_conditions"]


def test_failed_shutdown_and_bad_integrity_fail():
    stopped = recovery_acceptance(complete_snapshot(), sqlite_integrity="ok",
        graceful_shutdown=False, generated_ids=set(), acknowledged_ids=set())
    assert "graceful_shutdown_failed" in stopped["failed_conditions"]
    integrity = recovery_acceptance(complete_snapshot(), sqlite_integrity=None,
        graceful_shutdown=True, generated_ids=set(), acknowledged_ids=set())
    assert "sqlite_integrity_not_ok" in integrity["failed_conditions"]


def test_targeted_lost_ack_id_requires_exactly_one_telemetry_and_receipt():
    target = {"lost-ack-target"}
    good = targeted_idempotency_acceptance(target, {"lost-ack-target": 1}, {"lost-ack-target": 1})
    assert good["passed"] is True
    duplicate = targeted_idempotency_acceptance(target, {"lost-ack-target": 2}, {"lost-ack-target": 1})
    assert duplicate["passed"] is False
    assert "targeted_telemetry_cardinality_not_one" in duplicate["failed_conditions"]
    missing = targeted_idempotency_acceptance(target, {}, {})
    assert missing["passed"] is False
    assert "targeted_receipt_cardinality_not_one" in missing["failed_conditions"]


def test_production_report_writer_keeps_counts_nulls_and_per_scenario_reasons(tmp_path, monkeypatch):
    import cloud_gateway_offline_recovery_e2e as recovery

    report_path = tmp_path / "report.json"
    monkeypatch.setenv("ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT", str(report_path))
    report = {
        "status": "failed", "queue_empty": False,
        "scenario_a": {"status": "failed", "acceptance_failed_conditions": [
            "queue_measurement_unavailable:total"], "final_queue_measurements": {
                "total": None, "history": 0, "live": 0, "blocked": 0, "in_flight": 0, "failed": 0}},
        "scenario_final_queue_measurements": {"scenario_a": {"total": None}},
        "scenario_acceptance_failed_conditions": {"scenario_a": ["queue_measurement_unavailable:total"]},
    }
    recovery._write_report(report)
    saved = json.loads(report_path.read_text())
    assert saved["scenario_final_queue_measurements"]["scenario_a"]["total"] is None
    assert saved["scenario_acceptance_failed_conditions"]["scenario_a"] == [
        "queue_measurement_unavailable:total"]
    markdown = report_path.with_suffix(".md").read_text()
    assert "null means unavailable" in markdown
    assert "not retry audit events" in markdown
