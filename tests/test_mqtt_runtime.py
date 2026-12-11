from __future__ import annotations

import ssl

import pytest

from mqtt_runtime import configure_client


class _FakeMqttClient:
    def __init__(self) -> None:
        self.tls_options = None
        self.calls = []

    def tls_set(self, **kwargs) -> None:
        self.tls_options = kwargs

    def tls_insecure_set(self, value: bool) -> None:
        self.calls.append(("tls_insecure_set", value))

    def username_pw_set(self, username: str, password: str) -> None:
        self.calls.append(("username_pw_set", username, password))

    def max_inflight_messages_set(self, value: int) -> None:
        self.calls.append(("max_inflight_messages_set", value))

    def max_queued_messages_set(self, value: int) -> None:
        self.calls.append(("max_queued_messages_set", value))


def test_configure_client_treats_empty_optional_client_cert_paths_as_unset(tmp_path):
    ca_file = tmp_path / "test-ca.pem"
    ca_file.write_text("synthetic test CA", encoding="utf-8")
    client = _FakeMqttClient()

    configure_client(client, app_env="cloud_test", username="ingestion-user",
        password="synthetic-password", tls_ca_file=str(ca_file),
        tls_cert_file="", tls_key_file="")

    assert client.tls_options == {
        "ca_certs": str(ca_file),
        "certfile": None,
        "keyfile": None,
        "cert_reqs": ssl.CERT_REQUIRED,
        "tls_version": ssl.PROTOCOL_TLS_CLIENT,
    }
    assert ("tls_insecure_set", False) in client.calls


def test_configure_client_rejects_one_sided_optional_client_certificate(tmp_path):
    ca_file = tmp_path / "test-ca.pem"
    ca_file.write_text("synthetic test CA", encoding="utf-8")

    with pytest.raises(ValueError, match="client certificate and private key"):
        configure_client(_FakeMqttClient(), app_env="cloud_test", username="ingestion-user",
            password="synthetic-password", tls_ca_file=str(ca_file),
            tls_cert_file="client.pem", tls_key_file="")
