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


def test_sustained_persistence_delay_targets_a_bounded_set_of_distinct_ids(tmp_path):
    delay_ms = 40
    delay_count = 3
    target_ids = [f"delayed-message-{index}" for index in range(delay_count)]
    other_id = "not-delayed-message"
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "delay_before_persist_next": True,
        "delay_before_persist_ms": delay_ms,
        "delay_before_persist_count": delay_count,
    }))
    faults = MqttTestFaults(tmp_path)

    durations = []
    for message_id in target_ids + [other_id, target_ids[0]]:
        started = time.monotonic()
        faults.before_persist(message_id, "batch-id-used-only-by-test")
        durations.append(time.monotonic() - started)

    entered = json.loads((tmp_path / "persist-delay-entered.json").read_text())
    applied = json.loads((tmp_path / "persist-delay-applied.json").read_text())
    target = json.loads((tmp_path / "persist-delay-target.json").read_text())
    assert entered["entered_count"] == applied["applied_count"] == delay_count
    assert entered["requested_delay_count"] == applied["requested_delay_count"] == delay_count
    assert applied["total_observed_delay_ms"] >= delay_count * (delay_ms - 5)
    assert applied["observed_delay_ms"] >= delay_ms - 5
    assert len(target["message_id_sha256s"]) == delay_count
    assert set(target["message_id_sha256s"]) == {
        hashlib.sha256(message_id.encode()).hexdigest() for message_id in target_ids}
    assert all(duration >= (delay_ms - 5) / 1000 for duration in durations[:delay_count])
    all_evidence = json.dumps({"entered": entered, "applied": applied, "target": target})
    assert all(message_id not in all_evidence for message_id in target_ids + [other_id])


@pytest.mark.parametrize("invalid_count", [0, -1, 9, True, "3"])
def test_sustained_delay_count_is_fail_closed_and_bounded(tmp_path, invalid_count):
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "delay_before_persist_next": True,
        "delay_before_persist_ms": 10,
        "delay_before_persist_count": invalid_count,
    }))
    faults = MqttTestFaults(tmp_path)
    faults.before_persist("bounded-delay-invalid-count", "batch")
    assert not (tmp_path / "persist-delay-entered.json").exists()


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


def test_forged_ack_publisher_failure_is_recorded_without_exception_text_or_ids(tmp_path):
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "hold_before_persist_next": True,
        "publish_forged_ack_for_hold": True,
    }))
    faults = MqttTestFaults(tmp_path)

    def fail_publish(_message_id, _batch_id):
        raise RuntimeError("private message id and payload")

    faults.set_forged_ack_publisher(fail_publish)
    with pytest.raises(RuntimeError, match="forged ACK probe could not be published"):
        faults.before_persist("private-message-id", "private-batch-id")

    failure = json.loads(tmp_path.joinpath("forged-ack-publish-failed.json").read_text())
    assert failure["failure_reason"] == "publisher_exception"
    assert failure["publisher_exception_class"] == "RuntimeError"
    rendered = json.dumps(failure)
    assert "private-message-id" not in rendered
    assert "private-batch-id" not in rendered
    assert "private message id and payload" not in rendered


def test_forged_ack_publisher_false_result_has_explicit_failure_reason(tmp_path):
    tmp_path.joinpath("fault-plan.json").write_text(json.dumps({
        "hold_before_persist_next": True,
        "publish_forged_ack_for_hold": True,
    }))
    faults = MqttTestFaults(tmp_path)
    faults.set_forged_ack_publisher(lambda _message_id, _batch_id: False)

    with pytest.raises(RuntimeError, match="forged ACK probe could not be published"):
        faults.before_persist("private-message-id", "private-batch-id")

    failure = json.loads(tmp_path.joinpath("forged-ack-publish-failed.json").read_text())
    assert failure["failure_reason"] == "publisher_returned_false"
    assert "publisher_exception_class" not in failure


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
