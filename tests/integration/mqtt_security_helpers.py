"""Real Mosquitto ACL, authentication, retained-message, and TLS-negative probes."""
from __future__ import annotations
import subprocess
import threading
import time
from pathlib import Path
import paho.mqtt.client as mqtt


def _connect(host, port, ca_file, username, password, *, client_id, protocol=mqtt.MQTTv5):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=protocol)
    client.username_pw_set(username, password)
    client.tls_set(ca_certs=ca_file)
    client.tls_insecure_set(False)
    result = {"connect_reason": None, "disconnect_reason_codes": [],
              "disconnect_event": threading.Event()}
    connected = threading.Event()
    client.on_connect = lambda _c, _u, _f, reason, _p: (result.update(
        connect_reason=int(getattr(reason, "value", reason))), connected.set())
    def on_disconnect(_c, _u, _flags, reason, _p):
        result["disconnect_reason_codes"].append(int(getattr(reason, "value", reason)))
        result["disconnect_event"].set()
    client.on_disconnect = on_disconnect
    if protocol == mqtt.MQTTv5:
        client.connect(host, port, keepalive=10, clean_start=True)
    else:
        # MQTT 3.1.1 clean-session is configured on Client; Paho rejects v5 clean_start here.
        client.connect(host, port, keepalive=10)
    client.loop_start()
    connected.wait(4)
    return client, result


def _close(client):
    try:
        client.disconnect()
    finally:
        client.loop_stop()


def _publish_denial(client, topic, payload, connection, *, retain=False):
    published = {}
    done = threading.Event()
    def on_publish(_client, _userdata, mid, reason_code, _properties):
        published[mid] = int(getattr(reason_code, "value", reason_code))
        done.set()
    client.on_publish = on_publish
    publish_accepted_by_client = False
    try:
        info = client.publish(topic, payload, qos=1, retain=retain)
        publish_accepted_by_client = info.rc == mqtt.MQTT_ERR_SUCCESS
        info.wait_for_publish(timeout=4)
        done.wait(2)
        denied_by_puback = published.get(info.mid, 0) >= 0x80
    except RuntimeError:
        denied_by_puback = False
    if not done.is_set():
        connection["disconnect_event"].wait(1)
    # Accept broker disconnection only when MQTT 5 explicitly supplies one of the
    # negative reason codes relevant to these ACL/retained-message probes.
    explicit_disconnect_denial = any(code in {0x87, 0x9A}
        for code in connection["disconnect_reason_codes"])
    return (denied_by_puback or explicit_disconnect_denial,
        list(published.values()), publish_accepted_by_client)


def _cross_tenant_subscription_denied(host, port, ca_file, subscriber_username,
                                     subscriber_password, publisher_username,
                                     publisher_password, topic):
    """Verify a forbidden subscription cannot receive a known-authorized live publication."""
    subscriber, connection = _connect(host, port, ca_file, subscriber_username,
        subscriber_password, client_id="phase251-security-cross-tenant-subscribe")
    if connection["connect_reason"] != 0:
        _close(subscriber)
        return False, [], False
    messages = []
    subscribed = {}
    subscribe_done = threading.Event()
    def on_message(_client, _userdata, message):
        messages.append(message.payload)
    def on_subscribe(_client, _userdata, mid, reason_codes, _properties):
        subscribed[mid] = [int(getattr(code, "value", code)) for code in reason_codes]
        subscribe_done.set()
    subscriber.on_message = on_message
    subscriber.on_subscribe = on_subscribe
    try:
        _rc, sub_mid = subscriber.subscribe(topic, qos=1)
        if not subscribe_done.wait(4):
            return False, [], False
        suback = subscribed.get(sub_mid, [])
        publisher, pub_connection = _connect(host, port, ca_file, publisher_username,
            publisher_password, client_id="phase251-security-cross-tenant-live-publish")
        if pub_connection["connect_reason"] != 0:
            _close(publisher)
            return False, suback, False
        try:
            puback_codes = {}
            published = threading.Event()
            def on_publish(_client, _userdata, mid, reason_code, _properties):
                puback_codes[mid] = int(getattr(reason_code, "value", reason_code))
                published.set()
            publisher.on_publish = on_publish
            payload = b"phase251-acl-live-subscription-probe"
            info = publisher.publish(topic, payload, qos=1, retain=False)
            published.wait(4)
            puback_ok = (info.rc == mqtt.MQTT_ERR_SUCCESS and
                         puback_codes.get(info.mid, 0x80) < 0x80)
            time.sleep(.25)
            blocked = bool(suback) and all(code >= 0x80 for code in suback)
            return blocked or (puback_ok and not messages), suback, puback_ok
        finally:
            _close(publisher)
    finally:
        _close(subscriber)


def _no_retained_delivery(host, port, ca_file, username, password, topic, *, client_id):
    """Prove a new authorized subscriber receives no retained copy after a retained publish probe."""
    client, connection = _connect(host, port, ca_file, username, password, client_id=client_id)
    if connection["connect_reason"] != 0:
        _close(client)
        return False, [], []
    retained_messages = []
    subscribed = {}
    subscribe_done = threading.Event()
    def on_message(_client, _userdata, message):
        if message.retain:
            retained_messages.append(True)
    def on_subscribe(_client, _userdata, mid, reason_codes, _properties):
        subscribed[mid] = [int(getattr(code, "value", code)) for code in reason_codes]
        subscribe_done.set()
    client.on_message = on_message
    client.on_subscribe = on_subscribe
    try:
        _rc, mid = client.subscribe(topic, qos=1)
        subscribe_done.wait(4)
        reason_codes = subscribed.get(mid, [])
        time.sleep(.25)
        allowed_subscription = bool(reason_codes) and all(code < 0x80 for code in reason_codes)
        return allowed_subscription and not retained_messages, reason_codes, list(retained_messages)
    finally:
        _close(client)


def probe(host, port, ca_file, username, password, consumer_username, consumer_password, tmp_path: Path):
    result = {}
    identity_topic = "v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a"

    # Keep every ACL-negative operation on its own client: some brokers close a
    # connection after a denied publish/subscribe, which must not mask later probes.
    client, connection = _connect(host, port, ca_file, username, password,
                                  client_id="phase251-security-cross-tenant-publish")
    try:
        assert connection["connect_reason"] == 0
        denied, reason_codes, _accepted = _publish_denial(client,
            "v1/other-tenant/other-factory/other-gateway/telemetry", b"{}",
            connection)
        result["cross_tenant_publish_denied"] = denied
        result["cross_tenant_publish_reason_codes"] = reason_codes
        result["cross_tenant_publish_disconnect_reason_codes"] = list(connection["disconnect_reason_codes"])
    finally:
        _close(client)

    subscribe_denied, subscribe_codes, authorized_publish_acked = _cross_tenant_subscription_denied(
        host, port, ca_file, consumer_username, consumer_password, "gw-other",
        "gw-other-ci-password", "v1/other-tenant/other-factory/other-gateway/telemetry")
    result["cross_tenant_subscribe_denied"] = subscribe_denied
    result["cross_tenant_subscribe_reason_codes"] = subscribe_codes
    result["cross_tenant_authorized_publish_acked"] = authorized_publish_acked

    client, connection = _connect(host, port, ca_file, username, password,
        client_id="phase251-security-retained-publish")
    try:
        assert connection["connect_reason"] == 0
        denied, reason_codes, publish_accepted = _publish_denial(client, identity_topic + "/telemetry", b"{}",
            connection, retain=True)
        no_retained_copy, subscribe_codes, retained_messages = _no_retained_delivery(host, port,
            ca_file, consumer_username, consumer_password, identity_topic + "/telemetry",
            client_id="phase251-security-retained-telemetry-check")
        accepted_puback = bool(reason_codes) and all(code < 0x80 for code in reason_codes)
        result["retained_publish_denied"] = denied or (accepted_puback and no_retained_copy)
        result["retained_publish_client_accepted"] = publish_accepted
        result["retained_publish_reason_codes"] = reason_codes
        result["retained_publish_disconnect_reason_codes"] = list(connection["disconnect_reason_codes"])
        result["retained_publish_verification_suback_codes"] = subscribe_codes
        result["retained_publish_retained_deliveries"] = retained_messages
        result["retained_publish_no_retained_copy"] = no_retained_copy
    finally:
        _close(client)

    client, connection = _connect(host, port, ca_file, username, password,
                                  client_id="phase251-security-gateway-ack-publish")
    try:
        assert connection["connect_reason"] == 0
        denied, reason_codes, _accepted = _publish_denial(client, identity_topic + "/ingestion-ack", b"{}",
            connection)
        result["gateway_ack_publish_denied"] = denied
        result["gateway_ack_publish_reason_codes"] = reason_codes
        result["gateway_ack_publish_disconnect_reason_codes"] = list(connection["disconnect_reason_codes"])
    finally:
        _close(client)

    client, connection = _connect(host, port, ca_file, consumer_username, consumer_password,
        client_id="phase251-security-retained-ack")
    try:
        assert connection["connect_reason"] == 0
        denied, reason_codes, publish_accepted = _publish_denial(client, identity_topic + "/ingestion-ack", b"{}",
            connection, retain=True)
        no_retained_copy, subscribe_codes, retained_messages = _no_retained_delivery(host, port,
            ca_file, username, password, identity_topic + "/ingestion-ack",
            client_id="phase251-security-retained-ack-check")
        accepted_puback = bool(reason_codes) and all(code < 0x80 for code in reason_codes)
        result["retained_ack_publish_denied"] = denied or (accepted_puback and no_retained_copy)
        result["retained_ack_client_accepted"] = publish_accepted
        result["retained_ack_publish_reason_codes"] = reason_codes
        result["retained_ack_publish_disconnect_reason_codes"] = list(connection["disconnect_reason_codes"])
        result["retained_ack_verification_suback_codes"] = subscribe_codes
        result["retained_ack_retained_deliveries"] = retained_messages
        result["retained_ack_no_retained_copy"] = no_retained_copy
    finally:
        _close(client)

    invalid_client, invalid_auth = _connect(host, port, ca_file, username, "incorrect-ci-password",
                                             client_id="phase251-security-invalid-auth")
    try:
        result["invalid_credentials_rejected"] = (invalid_auth["connect_reason"] is not None
            and invalid_auth["connect_reason"] != 0)
        result["invalid_credentials_connect_reason"] = invalid_auth["connect_reason"]
    finally:
        _close(invalid_client)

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
