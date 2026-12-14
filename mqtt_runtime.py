"""Bounded Paho MQTT v5 client setup and reconnect loop shared by Gateway and API consumer."""
from __future__ import annotations

import os
import random
import ssl
import threading
import time
from pathlib import Path
from typing import Any


def configure_client(client: Any, *, app_env: str, username: str | None, password: str | None,
                     tls_ca_file: str | None, tls_cert_file: str | None = None,
                     tls_key_file: str | None = None, max_inflight: int = 16,
                     max_queued: int = 32) -> None:
    if not 1 <= max_inflight <= 32 or not max_inflight <= max_queued <= 128:
        raise ValueError("MQTT in-flight and queued message limits are outside bounded ranges")
    production = app_env.lower() not in {"local", "demo", "test"}
    if production and (not username or not password or not tls_ca_file):
        raise RuntimeError("Production MQTT requires broker credentials and a trusted TLS CA")
    # Environment-backed callers commonly represent an absent optional client certificate
    # as an empty string. Paho treats "" as a configured filename and attempts to load it.
    tls_cert_file = tls_cert_file or None
    tls_key_file = tls_key_file or None
    if bool(tls_cert_file) != bool(tls_key_file):
        raise ValueError("MQTT client certificate and private key must be configured together")
    if tls_ca_file:
        if not Path(tls_ca_file).is_file():
            raise RuntimeError("Configured MQTT TLS CA file is unavailable")
        client.tls_set(ca_certs=tls_ca_file, certfile=tls_cert_file,
                       keyfile=tls_key_file, cert_reqs=ssl.CERT_REQUIRED,
                       tls_version=ssl.PROTOCOL_TLS_CLIENT)
        client.tls_insecure_set(False)
    elif production:
        raise RuntimeError("Production MQTT TLS certificate verification is required")
    if username:
        if not password:
            raise RuntimeError("MQTT password is required when a username is configured")
        client.username_pw_set(username, password)
    elif production:
        raise RuntimeError("Anonymous production MQTT access is forbidden")
    client.max_inflight_messages_set(max_inflight)
    client.max_queued_messages_set(max_queued)
    # No Paho disk cache or unbounded offline queue: SQLite remains the durable source of truth.


class ReconnectingMqttLoop:
    """Own one Paho network loop with capped exponential reconnect delay and jitter."""
    def __init__(self, client: Any, host: str, port: int, *, keepalive: int = 30,
                 session_expiry_seconds: int = 3600, reconnect_min_seconds: float = 0.25,
                 reconnect_max_seconds: float = 15.0):
        if not host or not 1 <= int(port) <= 65535:
            raise ValueError("invalid MQTT broker endpoint")
        if not 5 <= keepalive <= 120 or not 60 <= session_expiry_seconds <= 604800:
            raise ValueError("MQTT session settings are outside bounded ranges")
        if not 0.05 <= reconnect_min_seconds <= reconnect_max_seconds <= 60:
            raise ValueError("MQTT reconnect backoff is outside bounded ranges")
        self.client, self.host, self.port = client, host, int(port)
        self.keepalive = keepalive
        self.session_expiry_seconds = session_expiry_seconds
        self.reconnect_min_seconds, self.reconnect_max_seconds = reconnect_min_seconds, reconnect_max_seconds
        self.stop_event = threading.Event()
        self.close_requested = threading.Event()
        self.thread: threading.Thread | None = None
        self.ever_connected = False
        self.last_error_category: str | None = None
        # This class drives Client.loop() itself from mqtt-network-loop. Paho leaves
        # Client._thread unset for that arrangement, so publish() otherwise calls
        # loop_write() synchronously on whichever sender thread published the packet.
        # Paho queues the packet and wakes loop() via its socket pair before invoking
        # this callback; the loop thread polls want_write() and remains the only socket
        # writer. Registering the callback disables that unsafe synchronous shortcut.
        self.client.on_socket_register_write = self._defer_socket_write_to_owner

    @staticmethod
    def _defer_socket_write_to_owner(_client: Any, _userdata: Any, _sock: Any) -> None:
        """Let the sole loop() owner drain Paho's queued packet and socket-pair wakeup."""

    def start(self) -> None:
        if self.thread and self.thread.is_alive():
            return
        self.thread = threading.Thread(target=self._run, name="mqtt-network-loop", daemon=True)
        self.thread.start()

    def _disconnect_on_network_thread(self) -> None:
        """Disconnect and flush from the same thread that owns Paho's socket loop."""
        try:
            rc = self.client.disconnect()
            if rc == 0:
                # disconnect() queues a packet. The socket-pair wakes this thread's
                # loop, which sends it and runs on_disconnect before the socket closes.
                self.client.loop(timeout=0.1)
        except Exception as exc:
            self.last_error_category = f"{type(exc).__name__}@disconnect"[:96]
        finally:
            self.stop_event.set()

    def _run(self) -> None:
        import paho.mqtt.client as mqtt
        import paho.mqtt.packettypes as packettypes
        delay = self.reconnect_min_seconds
        first = True
        while not self.stop_event.is_set():
            if self.close_requested.is_set():
                self._disconnect_on_network_thread()
                break
            try:
                if first:
                    props = mqtt.Properties(packettypes.PacketTypes.CONNECT)
                    props.SessionExpiryInterval = self.session_expiry_seconds
                    self.client.connect(self.host, self.port, keepalive=self.keepalive,
                        clean_start=mqtt.MQTT_CLEAN_START_FIRST_ONLY, properties=props)
                    first = False
                else:
                    self.client.reconnect()
                connect_deadline = time.monotonic() + 8.0
                while not self.stop_event.is_set():
                    if self.close_requested.is_set():
                        self._disconnect_on_network_thread()
                        return
                    rc = self.client.loop(timeout=1.0)
                    if self.close_requested.is_set():
                        self._disconnect_on_network_thread()
                        return
                    if rc != mqtt.MQTT_ERR_SUCCESS:
                        self.last_error_category = "network_loop_error"
                        break
                    if self.client.is_connected():
                        self.ever_connected = True
                        delay = self.reconnect_min_seconds
                        continue
                    if time.monotonic() >= connect_deadline:
                        self.last_error_category = "connect_timeout"
                        break
            except Exception as exc:
                import traceback
                frame = traceback.extract_tb(exc.__traceback__)[-1] if exc.__traceback__ else None
                location = f"@{frame.name}:{frame.lineno}" if frame else ""
                self.last_error_category = f"{type(exc).__name__}{location}"[:96]
            if self.close_requested.is_set():
                self._disconnect_on_network_thread()
                break
            if self.stop_event.is_set():
                break
            try:
                self.client.disconnect()
            except Exception:
                pass
            wait = min(self.reconnect_max_seconds,
                       random.uniform(delay * 0.75, min(self.reconnect_max_seconds, delay * 1.25)))
            if self.close_requested.wait(wait):
                self._disconnect_on_network_thread()
                break
            delay = min(self.reconnect_max_seconds, delay * 2)

    def close(self, timeout: float = 3.0) -> None:
        self.close_requested.set()
        thread = self.thread
        if thread is None:
            self.stop_event.set()
            return
        if thread is threading.current_thread():
            return
        thread.join(timeout=max(0.1, min(timeout, 10.0)))
        if thread.is_alive():
            # Do not call Paho from this caller thread while loop() may still own the
            # TLS socket. The close request is checked after every bounded loop call.
            self.stop_event.set()
            thread.join(timeout=0.1)
