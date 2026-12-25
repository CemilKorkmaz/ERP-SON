"""Windows simulation mappings stay local and keep the original pilot readable."""
from copy import deepcopy
import json

import pytest

from simulator.server import ALARM_EVENTS
from windows import gateway_launcher as launcher


def test_generated_and_legacy_demo_alarm_maps(tmp_path):
    path = tmp_path / "config.json"
    launcher.init_demo(path, 4840, 8000)
    current = launcher.validate(path)
    assert len(current["machines"]) == 3
    for machine in current["machines"]:
        tags = {tag["name"]: tag["node_id"] for tag in machine["tags"]}
        assert len(tags) == len(machine["tags"])
        for tag in ["alarm_active", *(f"{event}_alarm" for event in ALARM_EVENTS)]:
            assert tags[tag] == f"ns=2;s={machine['machine_id']}.{tag}"

    legacy = deepcopy(current)
    legacy["machines"] = deepcopy(launcher.LEGACY_MACHINES)
    path.write_text(json.dumps(legacy), encoding="utf-8")
    before = path.read_bytes()
    assert launcher.validate(path) == current
    assert path.read_bytes() == before
    for profile in (legacy, current):
        profile["machines"][0]["tags"][0]["node_id"] = "ns=2;s=unknown"
        path.write_text(json.dumps(profile), encoding="utf-8")
        with pytest.raises(ValueError):
            launcher.validate(path)


def test_windows_version_matches_release_bundle():
    import runpy
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    version = runpy.run_path(str(root / "scripts/package_release_candidate.py"))["VERSION"]
    assert launcher.VERSION == version
    installer = (root / "windows/installer/ForgeOS-Gateway.iss").read_text(encoding="utf-8")
    assert f'#define ProductVersion "{version}"' in installer.splitlines()


@pytest.mark.parametrize("protocol", ["modbus_tcp", "s7"])
def test_windows_field_profile(tmp_path, protocol):
    path = tmp_path / "config.json"
    port = launcher.PORTS[protocol]
    launcher.init_demo(path, port, 18000, protocol)
    cfg = launcher.validate(path)
    assert cfg["input_protocol"] == protocol
    assert cfg["endpoint"] == f"tcp://127.0.0.1:{port}"
    with pytest.raises(FileExistsError):
        launcher.init_demo(path, port, 18000, protocol)
    for endpoint in ("tcp://192.0.2.1:15020", "tcp://127.0.0.1:102"):
        path.write_text(json.dumps(dict(cfg, endpoint=endpoint)))
        with pytest.raises(ValueError):
            launcher.validate(path)
    cfg["machines"][0]["tags"][0]["read_only"] = False
    path.write_text(json.dumps(cfg))
    with pytest.raises(ValueError):
        launcher.validate(path)
