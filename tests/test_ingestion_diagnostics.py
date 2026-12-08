import json
import logging
import time

from sqlalchemy.exc import OperationalError, TimeoutError as SQLAlchemyTimeoutError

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


def test_gateway_authorization_database_failure_is_not_reported_as_bad_gateway_credentials(monkeypatch):
    from fastapi.testclient import TestClient
    original_env = main.APP_ENV
    original_session = main.SessionLocal

    class BrokenSession:
        def connection(self):
            raise OperationalError("SELECT", {}, OSError("connection refused private-host password=NEVER_ECHO"))
        def in_transaction(self):
            return False
        def close(self):
            return None

    monkeypatch.setattr(main, "APP_ENV", "cloud_test")
    monkeypatch.setattr(main, "SessionLocal", lambda: BrokenSession())
    body = {"messages": [{
        "schema_version": 1, "message_id": "ab6a5d2f-13c4-4c76-9d2a-6a20e4df018f",
        "tenant_id": "phase231-ci-tenant", "factory_id": "phase231-ci-factory",
        "gateway_id": "phase231-ci-gateway", "machine_id": "phase231-ci-machine",
        "timestamp": "2026-12-05T12:00:00+00:00", "source": "simulation", "quality": "GOOD",
        "values": {"temperature_actual": 700},
    }]}
    try:
        with TestClient(main.app) as api:
            unavailable = api.post("/api/telemetry/ingest/batch", json=body,
                headers={"X-Gateway-Token": "synthetic-token"})
            assert unavailable.status_code == 503
            failure = unavailable.json()["detail"]
            assert failure["error_category"] == "connection_failure"
            assert failure["failure_stage"] == "auth_pool_checkout"
            assert failure["failure_subtype"] == "connection_refused"
            assert failure["retryable"] is True
            assert failure["sqlstate"] is None
            assert "private-host" not in unavailable.text and "NEVER_ECHO" not in unavailable.text

            class TooManyConnections(Exception):
                sqlstate = "53300"

            class ExhaustedSession:
                def connection(self):
                    raise OperationalError("CONNECT", {}, TooManyConnections("private host database detail"))
                def in_transaction(self):
                    return False
                def close(self):
                    return None

            monkeypatch.setattr(main, "SessionLocal", lambda: ExhaustedSession())
            limited = api.post("/api/telemetry/ingest/batch", json=body,
                headers={"X-Gateway-Token": "synthetic-token"})
            assert limited.status_code == 503
            limited_detail = limited.json()["detail"]
            assert limited_detail["error_category"] == "postgres_connection_limit"
            assert limited_detail["failure_subtype"] == "postgres_connection_limit"
            assert limited_detail["sqlstate"] == "53300"
            assert limited_detail["retryable"] is False
            assert "private host" not in limited.text

            class BrokenQuerySession:
                active = False
                def connection(self):
                    self.active = True
                    return self
                def execute(self, *_args, **_kwargs):
                    raise OperationalError("SELECT", {}, OSError("connection reset by peer password=NEVER_ECHO"))
                def in_transaction(self):
                    return self.active
                def rollback(self):
                    self.active = False
                def close(self):
                    self.active = False

            monkeypatch.setattr(main, "SessionLocal", lambda: BrokenQuerySession())
            query_failure = api.post("/api/telemetry/ingest/batch", json=body,
                headers={"X-Gateway-Token": "synthetic-token"})
            assert query_failure.status_code == 503
            assert query_failure.json()["detail"]["failure_stage"] == "auth_query"
            assert query_failure.json()["detail"]["failure_subtype"] == "connection_reset"
            assert "NEVER_ECHO" not in query_failure.text

            main.APP_ENV = "test"
            invalid = api.post("/api/telemetry/ingest/batch", json=body,
                headers={"X-Gateway-Token": "not-the-fixture-token"})
            assert invalid.status_code == 401
            assert invalid.json()["detail"] == "Gateway kimlik doğrulaması başarısız"
    finally:
        main.APP_ENV = original_env
        main.SessionLocal = original_session


def test_structured_failure_diagnostic_never_logs_exception_message_or_parameters(caplog):
    caplog.set_level(logging.ERROR, logger="erp.telemetry.ingestion")
    started = time.perf_counter()
    diagnostic = main.record_ingestion_failure(
        WrappedDatabaseError("DSN=DO_NOT_LOG password=DO_NOT_LOG", "40P01"),
        "advisory_lock", started, "a1b2c3d4e5f6")
    rendered = "\n".join(record.message for record in caplog.records)
    parsed = json.loads(rendered)
    assert diagnostic == {"error_category": "deadlock", "failure_stage": "advisory_lock", "sqlstate": "40P01",
        "exception_class": "Other", "driver_exception_class": "Other",
        "failure_subtype": "other_database_error", "connection_invalidated": False, "retryable": True}
    assert parsed["event"] == "telemetry_ingestion_failure"
    assert parsed["category"] == "deadlock"
    assert parsed["stage"] == "advisory_lock"
    assert parsed["benchmark_run_id"] == "a1b2c3d4e5f6"
    assert isinstance(parsed["duration_ms"], (int, float))
    assert "DO_NOT_LOG" not in rendered and "password" not in rendered
