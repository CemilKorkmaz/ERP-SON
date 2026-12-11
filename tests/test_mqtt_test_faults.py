from __future__ import annotations

import hashlib
import json
import threading
import time

import pytest

from backend.app.mqtt_test_faults import MqttTestFaults


def test_ack_drop_is_targeted_one_shot_and_records_only_a_fingerprint(tmp_path):
    target = "message-id-used-only-by-this-test"
    fingerprint = hashlib.sha256(target.encode()).hexdigest()
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "drop_application_ack_sha256": fingerprint,
    }))
    faults = MqttTestFaults(tmp_path)

    faults.before_ack_publish("different-id")
    with pytest.raises(RuntimeError, match="intentionally withheld"):
        faults.before_ack_publish(target)
    faults.before_ack_publish(target)

    evidence = json.loads(tmp_path.joinpath("application-ack-dropped.json").read_text())
    assert evidence["message_id_sha256"] == fingerprint
    assert evidence["after_database_commit"] is True
    assert target not in json.dumps(evidence)
    assert tmp_path.joinpath("application-ack-drop.claimed").exists()


def test_precommit_hold_covers_same_id_redeliveries_until_runner_release(tmp_path):
    target = "held-message-id"
    fingerprint = hashlib.sha256(target.encode()).hexdigest()
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "hold_before_persist_sha256": fingerprint,
    }))
    faults = MqttTestFaults(tmp_path)
    entered = [threading.Event(), threading.Event()]
    done = [threading.Event(), threading.Event()]
    errors = []

    def hold_target(index, batch_id):
        try:
            entered[index].set()
            faults.before_persist(target, batch_id)
        except Exception as exc:  # pragma: no cover - reported below for a clearer assertion
            errors.append(type(exc).__name__)
        finally:
            done[index].set()

    faults.before_persist("not-the-target", "batch-identity")
    workers = [threading.Thread(target=hold_target, args=(0, "batch-one")),
               threading.Thread(target=hold_target, args=(1, "batch-two"))]
    for worker in workers:
        worker.start()
    for event in entered:
        assert event.wait(1)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and not tmp_path.joinpath("persist-hold-entered.json").exists():
        time.sleep(0.01)
    assert tmp_path.joinpath("persist-hold-entered.json").is_file()
    assert not any(event.is_set() for event in done)
    evidence = json.loads(tmp_path.joinpath("persist-hold-entered.json").read_text())
    assert evidence["message_id_sha256"] == fingerprint
    assert evidence["batch_id_sha256"] == hashlib.sha256(b"batch-one").hexdigest() or \
        evidence["batch_id_sha256"] == hashlib.sha256(b"batch-two").hexdigest()
    assert "batch_id" not in evidence
    assert target not in json.dumps(evidence)
    tmp_path.joinpath("release-persist-hold").touch(mode=0o600)
    for worker in workers:
        worker.join(timeout=3)
    assert all(event.is_set() for event in done) and errors == []


def test_precommit_hold_can_target_next_real_delivery_and_publish_a_forged_ack(tmp_path):
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "hold_before_persist_next": True,
        "publish_forged_ack_for_hold": True,
    }))
    faults = MqttTestFaults(tmp_path)
    published = []
    faults.set_forged_ack_publisher(lambda message_id, batch_id: published.append(
        (message_id, batch_id)) is None)
    entered = threading.Event()
    done = threading.Event()

    def hold():
        entered.set()
        faults.before_persist("runtime-generated-message-id", "runtime-generated-batch-id")
        done.set()

    worker = threading.Thread(target=hold)
    worker.start()
    assert entered.wait(1)
    evidence_path = tmp_path / "persist-hold-entered.json"
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and not evidence_path.is_file():
        time.sleep(.01)
    assert evidence_path.is_file()
    evidence = json.loads(evidence_path.read_text())
    assert evidence["message_id_sha256"] == hashlib.sha256(b"runtime-generated-message-id").hexdigest()
    assert published == [("runtime-generated-message-id", "runtime-generated-batch-id")]
    forged = json.loads((tmp_path / "forged-ack-published.json").read_text())
    assert forged["message_id_sha256"] == evidence["message_id_sha256"]
    assert forged["broker_puback_observed"] is True
    assert "runtime-generated" not in json.dumps(evidence | forged)
    assert not done.is_set()
    (tmp_path / "release-persist-hold").touch(mode=0o600)
    worker.join(timeout=3)
    assert done.is_set()


def test_fault_injection_is_opt_in_and_refuses_non_cloud_test_or_out_of_runner_paths(monkeypatch, tmp_path):
    monkeypatch.setenv("ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED", "false")
    assert MqttTestFaults.from_environment() is None

    monkeypatch.setenv("ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED", "true")
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("ERPSON_MQTT_TEST_FAULT_CONTROL_DIR", str(tmp_path / "control"))
    with pytest.raises(RuntimeError, match="APP_ENV=cloud_test"):
        MqttTestFaults.from_environment()

    monkeypatch.setenv("APP_ENV", "cloud_test")
    monkeypatch.setenv("ERPSON_MQTT_TEST_FAULT_CONTROL_DIR", str(tmp_path.parent / "outside"))
    with pytest.raises(RuntimeError, match="contained in RUNNER_TEMP"):
        MqttTestFaults.from_environment()
