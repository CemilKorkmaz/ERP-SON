"""Check the packaged production path without a network connection."""
from contextlib import nullcontext
from datetime import datetime, timezone
import ssl

from gateway import core
from windows import production_runtime as runtime


def test_production_recovery_batches_keep_fifo_and_one_sender(tmp_path, monkeypatch):
    config = dict(backend_url="https://example.invalid", https_ca_file=None,
                  tenant_id="tenant", factory_id="factory", gateway_id="gateway")
    monkeypatch.setattr(runtime, "validate", lambda _: config)
    monkeypatch.setattr(runtime, "fingerprint", lambda _: "fixture")
    monkeypatch.setattr(runtime, "verify_gateway_config", lambda *_: None)

    async def probe(_):
        pass

    monkeypatch.setattr(runtime, "probe_opcua", probe)
    observed = []

    def run(_, *, config_override, gateway_token, secure_http_context, **kwargs):
        store = core.StoreAndForward(config_override["sqlite_path"])
        delivery = core.create_delivery(config_override, store, gateway_token,
                                        secure_http_context=secure_http_context)
        try:
            assert secure_http_context.verify_mode == ssl.CERT_REQUIRED
            assert delivery.live_sender_workers == 1
            assert delivery.client.timeout.read == 9.8
            assert config_override["live_flush_interval_seconds"] <= .05
            assert delivery.client.timeout.read + config_override["live_flush_interval_seconds"] < 10
            assert delivery.batch_size <= 500
            for index in range(251):
                store.enqueue(dict(message_id=f"m{index:03d}",
                                   timestamp=datetime.now(timezone.utc).isoformat()))
            claimed = store.claim("live", delivery.batch_size, "owner")
            observed.extend(mid for mid, _ in claimed)
            assert store.count() == 251  # No deletion before acknowledgement.
            assert len(store.claim("live", delivery.batch_size, "next")) == 1
        finally:
            delivery.close()
            store.close()

    monkeypatch.setattr(core, "run_http_gateway", run)
    monkeypatch.setenv("GATEWAY_LOG_LEVEL", "INFO")
    runtime.run_production(tmp_path / "commissioning.json", "test-only",
                           tmp_path / "production-data" / "stop.request",
                           lambda _: nullcontext())
    assert observed == [f"m{i:03d}" for i in range(250)]
