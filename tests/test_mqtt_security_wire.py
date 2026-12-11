from __future__ import annotations

import socket
import threading

from tests.integration.mqtt_security_helpers import (
    _mqtt_remaining_length,
    _mqtt_utf8,
    _read_mqtt_packet,
)


def test_mqtt5_retained_publish_denial_disconnect_reason_is_read_from_wire():
    client, server = socket.socketpair()
    try:
        # Mosquitto's MQTT 5 DISCONNECT may contain only the reason byte. Paho
        # currently reports that minimal packet as normal code 0, so retain the
        # raw protocol reason when validating the broker's enforcement.
        server.sendall(b"\xe0\x01\x9a")
        assert _read_mqtt_packet(client) == (14, b"\x9a")
    finally:
        client.close()
        server.close()


def test_mqtt_remaining_length_supports_multibyte_packet_sizes():
    assert _mqtt_remaining_length(127) == b"\x7f"
    assert _mqtt_remaining_length(128) == b"\x80\x01"
    assert _mqtt_remaining_length(16_384) == b"\x80\x80\x01"
    assert _mqtt_utf8("gw-demo") == b"\x00\x07gw-demo"


def test_mqtt_packet_reader_handles_fragmented_header_and_body():
    client, server = socket.socketpair()
    packet = b"\x40\x04\x00\x01\x00\x00"
    sender = threading.Thread(target=lambda: [server.sendall(bytes((byte,))) for byte in packet])
    try:
        sender.start()
        assert _read_mqtt_packet(client) == (4, b"\x00\x01\x00\x00")
        sender.join(timeout=2)
        assert not sender.is_alive()
    finally:
        client.close()
        server.close()
