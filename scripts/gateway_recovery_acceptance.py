"""Shared fail-closed acceptance and safe queue measurement for recovery scenarios."""
from __future__ import annotations

from typing import Any

QUEUE_COUNT_FIELDS = ("total", "history", "live", "blocked", "in_flight", "failed")


def validated_count(snapshot: dict[str, Any], field: str) -> int | None:
    """Return a measured nonnegative integer; bools and coercible strings are not measurements."""
    value = snapshot.get(field)
    if type(value) is not int or value < 0:
        return None
    return value


def queue_measurements(snapshot: dict[str, Any]) -> dict[str, int | None]:
    """Expose exact measured counts, preserving missing/unavailable values as null."""
    return {field: validated_count(snapshot, field) for field in QUEUE_COUNT_FIELDS}


def recovery_acceptance(
    snapshot: dict[str, Any],
    *,
    sqlite_integrity: str | None,
    graceful_shutdown: bool,
    generated_ids: set[str] | None = None,
    acknowledged_ids: set[str] | None = None,
    additional_failures: tuple[str, ...] | list[str] = (),
) -> dict[str, Any]:
    """The production recovery predicate used by each A/B/C scenario and tests.

    Queue emptiness is accepted only from an existing, readable, post-stop SQLite snapshot
    with every count measured as an actual nonnegative int. No truthiness/coercion defaults.
    """
    reasons: list[str] = []
    if snapshot.get("exists") is not True:
        reasons.append("sqlite_snapshot_unavailable")
    counts = queue_measurements(snapshot)
    for field, value in counts.items():
        if value is None:
            reasons.append(f"queue_measurement_unavailable:{field}")
        elif value != 0:
            reasons.append(f"queue_not_empty:{field}")
    if sqlite_integrity != "ok":
        reasons.append("sqlite_integrity_not_ok")
    if graceful_shutdown is not True:
        reasons.append("graceful_shutdown_failed")
    if generated_ids is not None and acknowledged_ids is not None:
        if not generated_ids <= acknowledged_ids:
            reasons.append("generated_ids_without_valid_ack")
    elif generated_ids is not None or acknowledged_ids is not None:
        reasons.append("ack_reconciliation_unavailable")
    reasons.extend(additional_failures)
    return {"passed": not reasons, "failed_conditions": reasons,
            "final_queue_measurements": counts,
            "queue_measurement_available": all(value is not None for value in counts.values())
                and snapshot.get("exists") is True}


def targeted_idempotency_acceptance(
    target_ids: set[str], telemetry_counts: dict[str, int], receipt_counts: dict[str, int]
) -> dict[str, Any]:
    """Require one and only one persisted telemetry row and receipt for every targeted ID."""
    reasons = []
    if not target_ids:
        reasons.append("lost_ack_target_ids_unavailable")
    for message_id in target_ids:
        if telemetry_counts.get(message_id) != 1:
            reasons.append("targeted_telemetry_cardinality_not_one")
        if receipt_counts.get(message_id) != 1:
            reasons.append("targeted_receipt_cardinality_not_one")
    return {"passed": not reasons, "failed_conditions": reasons,
            "target_count": len(target_ids),
            "telemetry_exactly_one_count": sum(telemetry_counts.get(mid) == 1 for mid in target_ids),
            "receipt_exactly_one_count": sum(receipt_counts.get(mid) == 1 for mid in target_ids)}
