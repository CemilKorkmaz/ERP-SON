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


def test_reconnecting_loop_defers_publish_socket_write_to_loop_owner_thread(monkeypatch):
    import socket
    import threading

    import paho.mqtt.client as mqtt

    from mqtt_runtime import ReconnectingMqttLoop

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="runtime-write-test",
                         protocol=mqtt.MQTTv5)
    broker_socket, client_socket = socket.socketpair()
    wake_reader, wake_writer = socket.socketpair()
    wake_reader.settimeout(1)
    client._sock = client_socket
    client._sockpairR, client._sockpairW = wake_reader, wake_writer
    loop_write_threads = []
    monkeypatch.setattr(client, "loop_write", lambda: (
        loop_write_threads.append(threading.current_thread().name)
        or mqtt.MQTTErrorCode.MQTT_ERR_SUCCESS))

    network = ReconnectingMqttLoop(client, "127.0.0.1", 1883)
    publish_results = []
    publisher = threading.Thread(target=lambda: publish_results.append(
        client.publish("test/telemetry", "payload", qos=1)), name="mqtt-sender-test")
    try:
        assert client._thread is None  # ReconnectingMqttLoop drives loop() on its own thread.
        publisher.start()
        publisher.join(timeout=1)

        assert not publisher.is_alive()
        assert len(publish_results) == 1
        assert publish_results[0].rc == mqtt.MQTTErrorCode.MQTT_ERR_SUCCESS
        assert loop_write_threads == []
        assert wake_reader.recv(16)  # publish() woke the loop owner through Paho's socket pair.
    finally:
        for sock in (broker_socket, client_socket, wake_reader, wake_writer):
            sock.close()


def test_reconnecting_loop_disconnects_on_the_network_loop_thread():
    import threading

    from mqtt_runtime import ReconnectingMqttLoop

    class _FakeLoopClient:
        on_socket_register_write = None

        def __init__(self):
            self.connected = False
            self.loop_entered = threading.Event()
            self.disconnect_requested = threading.Event()
            self.disconnect_thread_id = None
            self.loop_thread_id = None

        def connect(self, *_args, **_kwargs):
            self.connected = True

        def reconnect(self):
            self.connected = True

        def is_connected(self):
            return self.connected

        def loop(self, timeout=1.0):
            self.loop_thread_id = threading.get_ident()
            if not self.disconnect_requested.is_set():
                self.loop_entered.set()
                self.disconnect_requested.wait(timeout)
            return 0

        def disconnect(self):
            self.disconnect_thread_id = threading.get_ident()
            self.connected = False
            self.disconnect_requested.set()
            return 0

    client = _FakeLoopClient()
    network = ReconnectingMqttLoop(client, "127.0.0.1", 1883)
    network.start()
    assert client.loop_entered.wait(timeout=1)

    network.close(timeout=3)

    assert network.thread is not None
    assert not network.thread.is_alive()
    assert client.disconnect_thread_id == client.loop_thread_id == network.thread.ident
