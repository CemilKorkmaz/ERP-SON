"""Characterize pre-Phase-2.4.1 crash boundaries; these are not recovery fixes."""
from __future__ import annotations

import asyncio
import json
import socket
import sqlite3
import sys
import time
from pathlib import Path
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from gateway.core import StoreAndForward


def _sample(message_id: str) -> dict:
    return {
        "schema_version": 1,
        "message_id": message_id,
        "tenant_id": "tenant-test",
        "factory_id": "factory-test",
        "gateway_id": "gateway-test",
        "machine_id": "machine-test",
        "timestamp": (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
        "gateway_received_at": datetime.now(timezone.utc).isoformat(),
        "source": "opcua",
        "values": {"temperature": 42.0},
        "quality": "GOOD",
    }


def test_runner_local_proxy_fails_transport_and_withholds_committed_ack():
    from gateway_recovery_harness import GatewayFaultProxy
    import httpx
    import uvicorn

    async def upstream(scope, receive, send):
        if scope["type"] == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        elif scope["type"] == "http":
            while True:
                message = await receive()
                if not message.get("more_body"):
                    break
            body = b'{"accepted":true}'
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", b"application/json"),
                                    (b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})

    async def exercise():
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        sock.listen(128)
        sock.setblocking(False)
        port = int(sock.getsockname()[1])
        server = uvicorn.Server(uvicorn.Config(upstream, host="127.0.0.1", port=port, log_level="error"))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        while not server.started:
            await asyncio.sleep(.01)
        proxy = GatewayFaultProxy(f"http://127.0.0.1:{port}", lost_ack_delay_seconds=.3)
        await proxy.start()
        try:
            async with httpx.AsyncClient(timeout=.1, trust_env=False) as client:
                ok = await client.post(proxy.url + "/api/telemetry/ingest/batch",
                                       json={"messages": [{"message_id": "committed-id"}]})
                assert ok.status_code == 200
                proxy.blocked = True
                failed = await client.post(proxy.url + "/api/telemetry/ingest/batch", json={"messages": []})
                assert failed.status_code == 503
                proxy.blocked = False
                proxy.drop_next_ack = True
                with pytest.raises(httpx.TimeoutException):
                    await client.post(proxy.url + "/api/telemetry/ingest/batch",
                                      json={"messages": [{"message_id": "lost-ack-id"}]})
                assert proxy.dropped_ack_ids == ["lost-ack-id"]
                assert proxy.dropped_ack_statuses == [200]
                assert proxy.blocked_request_count == 1 and proxy.dropped_ack_count == 1
                assert proxy.upstream_transport_error_count == 0 and proxy.upstream_http_error_count == 0
        finally:
            await proxy.close()
            server.should_exit = True
            await asyncio.wait_for(task, timeout=5)

    import pytest
    asyncio.run(exercise())


def test_polling_diagnostics_are_test_gated_and_committed_with_enqueue(tmp_path):
    enabled = StoreAndForward(str(tmp_path / "audit-on.sqlite3"), audit_enabled=True)
    message = _sample("timing-id")
    try:
        enabled.source_read(message)
        enabled.audit_measurement("opcua_machine_read_ms", "timing-id", 8.25)
        enabled.audit_measurement("poll_start_drift_ms", "timing-id", 175.0)
        enabled.enqueue(message)
        rows = enabled.db.execute(
            "SELECT event,duration_ms FROM gateway_audit WHERE message_id=? AND duration_ms IS NOT NULL ORDER BY event_id",
            ("timing-id",)).fetchall()
        assert rows == [("opcua_machine_read_ms", 8.25), ("poll_start_drift_ms", 175.0)]
    finally:
        enabled.close()

    disabled = StoreAndForward(str(tmp_path / "audit-off.sqlite3"), audit_enabled=False)
    try:
        disabled.audit_measurement("opcua_machine_read_ms", "timing-id", 8.25)
        disabled.enqueue(_sample("timing-id"))
        assert "gateway_audit" not in {row[0] for row in disabled.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        disabled.close()


def test_source_read_witness_is_not_a_committed_queue_message(tmp_path):
    """Simulate death at the existing witness-before-enqueue boundary."""
    db_path = tmp_path / "read-enqueue-window.sqlite3"
    manifest_path = tmp_path / "source-read.jsonl"
    message = _sample("read-before-commit")

    store = StoreAndForward(str(db_path), audit_enabled=True)
    store.source_read(message, str(manifest_path))
    # Process terminates here, before enqueue; closing preserves the committed witness only.
    store.close()

    reopened = StoreAndForward(str(db_path), audit_enabled=True)
    try:
        assert reopened.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert reopened.count() == 0
        witnesses = [json.loads(line) for line in manifest_path.read_text().splitlines()]
        assert [row["message_id"] for row in witnesses] == ["read-before-commit"]
        assert reopened.audit_summary()["generated_ids"] == set()
    finally:
        reopened.close()


def test_abrupt_restart_waits_for_unexpired_committed_lease(tmp_path):
    """A replacement sender cannot claim an in-flight row before its lease expires."""
    db_path = tmp_path / "lease-recovery.sqlite3"
    store = StoreAndForward(str(db_path), audit_enabled=True)
    message = _sample("committed-in-flight")
    store.enqueue(message)
    claimed = store.claim("history", 1, "old-process", lease_seconds=45)
    assert [row[0] for row in claimed] == ["committed-in-flight"]
    store.close()  # abrupt process exit: the committed lease remains in SQLite

    restarted = StoreAndForward(str(db_path), audit_enabled=True)
    try:
        assert restarted.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert restarted.queue_ids() == {"committed-in-flight"}
        assert restarted.claim("history", 1, "replacement", lease_seconds=45) == []

        # Expire the persisted lease as the clock would after the remaining lease interval.
        with sqlite3.connect(db_path) as connection:
            connection.execute(
                "UPDATE outbound SET lease_until=? WHERE message_id=?",
                (time.time() - 1, "committed-in-flight"),
            )
        reclaimed = restarted.claim("history", 1, "replacement", lease_seconds=45)
        assert [row[0] for row in reclaimed] == ["committed-in-flight"]
        assert restarted.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        restarted.close()
