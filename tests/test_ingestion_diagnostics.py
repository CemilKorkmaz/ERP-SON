import json
import logging
import time

from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError

from backend.app import main


class FakeDriverError(Exception):
    def __init__(self, message, sqlstate):
        super().__init__(message)
        self.sqlstate = sqlstate


class WrappedDatabaseError(Exception):
    def __init__(self, message, sqlstate):
        super().__init__(message)
        self.orig = FakeDriverError(message, sqlstate)


def test_postgres_sqlstate_categories_are_distinct_and_allowlisted():
    cases = {
        "40P01": "deadlock",
        "40001": "serialization_failure",
        "55P03": "lock_timeout",
        "55P02": "unexpected_application_error",
        "23505": "integrity_violation",
        "08006": "connection_failure",
        "57014": "statement_timeout",
    }
    for sqlstate, expected in cases.items():
        assert main.classify_ingestion_error(WrappedDatabaseError("DO_NOT_LOG secret", sqlstate)) == (
            expected, sqlstate)
    assert main.classify_ingestion_error(SQLAlchemyTimeoutError("pool secret"))[0] == "pool_timeout"
    assert main.classify_ingestion_error(RuntimeError("private payload"))[0] == "unexpected_application_error"


def test_structured_failure_diagnostic_never_logs_exception_message_or_parameters(caplog):
    caplog.set_level(logging.ERROR, logger="erp.telemetry.ingestion")
    started = time.perf_counter()
    diagnostic = main.record_ingestion_failure(
        WrappedDatabaseError("DSN=DO_NOT_LOG password=DO_NOT_LOG", "40P01"),
        "advisory_lock", started, "a1b2c3d4e5f6")
    rendered = "\n".join(record.message for record in caplog.records)
    parsed = json.loads(rendered)
    assert diagnostic == {"error_category": "deadlock", "failure_stage": "advisory_lock", "sqlstate": "40P01"}
    assert parsed["event"] == "telemetry_ingestion_failure"
    assert parsed["category"] == "deadlock"
    assert parsed["stage"] == "advisory_lock"
    assert parsed["benchmark_run_id"] == "a1b2c3d4e5f6"
    assert isinstance(parsed["duration_ms"], (int, float))
    assert "DO_NOT_LOG" not in rendered and "password" not in rendered
