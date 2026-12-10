"""Real-broker ACL, authentication, retained-message, and TLS-negative probes."""
from __future__ import annotations
import subprocess
import threading
from pathlib import Path
import paho.mqtt.client as mqtt


def _connect(host, port, ca_file, username, password, *, client_id):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv5)
    client.username_pw_set(username, password)
    client.tls_set(ca_certs=ca_file)
    client.tls_insecure_set(False)
    result = {"connect_reason": None}
    connected = threading.Event()
    client.on_connect = lambda _c, _u, _f, reason, _p: (result.update(connect_reason=int(getattr(reason, "value", reason))), connected.set())
    client.connect(host, port, keepalive=10, clean_start=True)
    client.loop_start()
    connected.wait(4)
    return client, result


def probe(host, port, ca_file, username, password, consumer_username, consumer_password, tmp_path: Path):
    result = {}
    client, connection = _connect(host, port, ca_file, username, password,
                                  client_id="phase251-security-valid")
    try:
        assert connection["connect_reason"] == 0
        published = {}
        publish_done = threading.Event()
        def on_publish(_client, _userdata, mid, reason_code, _properties):
            published[mid] = int(getattr(reason_code, "value", reason_code))
            publish_done.set()
        client.on_publish = on_publish
        denied_topic = "v1/other-tenant/other-factory/other-gateway/telemetry"
        info = client.publish(denied_topic, b"{}", qos=1, retain=False)
        info.wait_for_publish(timeout=4)
        publish_done.wait(2)
        result["cross_tenant_publish_denied"] = published.get(info.mid, 0) >= 0x80

        subscribed = {}; subscribe_done = threading.Event()
        def on_subscribe(_client, _userdata, mid, reason_codes, _properties):
            subscribed[mid] = [int(getattr(code, "value", code)) for code in reason_codes]
            subscribe_done.set()
        client.on_subscribe = on_subscribe
        _rc, sub_mid = client.subscribe("v1/other-tenant/+/+/telemetry", qos=1)
        subscribe_done.wait(4)
        result["cross_tenant_subscribe_denied"] = bool(subscribed.get(sub_mid)) and all(
            code >= 0x80 for code in subscribed[sub_mid])

        publish_done.clear()
        retained = client.publish("v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/telemetry",
                                  b"{}", qos=1, retain=True)
        retained.wait_for_publish(timeout=4); publish_done.wait(2)
        result["retained_publish_denied"] = published.get(retained.mid, 0) >= 0x80

        publish_done.clear()
        ack_publish = client.publish("v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/ingestion-ack",
                                     b"{}", qos=1, retain=False)
        ack_publish.wait_for_publish(timeout=4); publish_done.wait(2)
        result["gateway_ack_publish_denied"] = published.get(ack_publish.mid, 0) >= 0x80
    finally:
        client.loop_stop(); client.disconnect()

    ack_client, ack_connection = _connect(host, port, ca_file, consumer_username, consumer_password,
                                           client_id="phase251-security-retained-ack")
    try:
        assert ack_connection["connect_reason"] == 0
        retained_ack = {}
        retained_done = threading.Event()
        def on_ack_publish(_client, _userdata, mid, reason_code, _properties):
            retained_ack[mid] = int(getattr(reason_code, "value", reason_code))
            retained_done.set()
        ack_client.on_publish = on_ack_publish
        retained = ack_client.publish(
            "v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/ingestion-ack",
            b"{}", qos=1, retain=True)
        retained.wait_for_publish(timeout=4); retained_done.wait(2)
        result["retained_ack_publish_denied"] = retained_ack.get(retained.mid, 0) >= 0x80
    finally:
        ack_client.loop_stop(); ack_client.disconnect()

    invalid_client, invalid_auth = _connect(host, port, ca_file, username, "incorrect-ci-password",
                                             client_id="phase251-security-invalid-auth")
    try:
        result["invalid_credentials_rejected"] = invalid_auth["connect_reason"] is not None and invalid_auth["connect_reason"] != 0
    finally:
        invalid_client.loop_stop(); invalid_client.disconnect()

    wrong_ca = tmp_path / "untrusted-test-ca.pem"
    wrong_key = tmp_path / "untrusted-test-ca.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(wrong_key), "-out", str(wrong_ca), "-days", "1",
        "-subj", "/CN=Untrusted ERP-SON Test CA"], check=True, capture_output=True)
    bad_tls = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="phase251-security-invalid-tls", protocol=mqtt.MQTTv5)
    bad_tls.username_pw_set(username, password)
    bad_tls.tls_set(ca_certs=str(wrong_ca)); bad_tls.tls_insecure_set(False)
    bad_connected = threading.Event(); bad_success = []
    bad_tls.on_connect = lambda _c, _u, _f, reason, _p: (bad_success.append(reason == 0), bad_connected.set())
    tls_rejected = False
    try:
        bad_tls.connect(host, port, keepalive=10, clean_start=True)
        bad_tls.loop_start()
        bad_connected.wait(4)
        tls_rejected = not (bad_success and bad_success[-1])
    except (OSError, ValueError):
        tls_rejected = True
    finally:
        try: bad_tls.loop_stop(); bad_tls.disconnect()
        except Exception: pass
    result["invalid_tls_ca_rejected"] = tls_rejected
    return result
