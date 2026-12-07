import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from gateway.core import run_http_gateway
from backend.scripts import local_env, provision_phase22_auth_users, setup_cloud
from backend.app.supabase_keys import supabase_admin_key

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("phase22_cloud_demo", ROOT / "scripts/cloud_demo.py")
cloud_demo = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(cloud_demo)


def test_new_supabase_secret_key_is_preferred_with_legacy_fallback(monkeypatch):
    monkeypatch.setenv("SUPABASE_SECRET_KEY", "sb_secret_placeholder")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "legacy_placeholder")
    assert supabase_admin_key() == "sb_secret_placeholder"
    monkeypatch.delenv("SUPABASE_SECRET_KEY")
    assert supabase_admin_key() == "legacy_placeholder"


def test_fixture_rls_policy_scopes_only_synthetic_tenant_rows():
    assert setup_cloud.fixture_scope_predicate("tenants", {}) == "id IN ('phase22-int-tenant-a','phase22-int-tenant-b')"
    assert setup_cloud.fixture_scope_predicate("profiles", {}) is not None
    assert "phase22-platform-admin@erp-son.example.com" in setup_cloud.fixture_scope_predicate("profiles", {})
    assert setup_cloud.fixture_scope_predicate("machines", {"machines": {"tenant_id"}}) == \
        "tenant_id IN ('phase22-int-tenant-a','phase22-int-tenant-b')"
    assert setup_cloud.fixture_scope_predicate("telemetry", {"telemetry": {"tenant_id"}}) is None
    assert setup_cloud.fixture_scope_predicate("role_permissions", {"role_permissions": {"role_id"}}) is None


def test_generated_runtime_dsns_enforce_pooler_tls_and_secret_key_is_server_only(tmp_path):
    ca = tmp_path / "root.crt"
    ca.write_text("test CA placeholder", encoding="utf-8")
    runtime, fixture = setup_cloud.make_dsns("aws-0-test.pooler.supabase.com", 5432, "postgres", ca,
        "runtime-test-password-1234567890123456", "fixture-test-password-1234567890123456")
    assert "sslmode=verify-full" in runtime and "sslrootcert=" in runtime
    assert "erp_runtime.dycumykhciwzplyiqftz" in runtime
    assert "erp_fixture.dycumykhciwzplyiqftz" in fixture
    env_text = setup_cloud.build_env("aws-0-test.pooler.supabase.com", 5432, "postgres", ca,
        runtime, fixture, "sb_publishable_test", "sb_secret_test", "random-gateway-token")
    assert "SUPABASE_SECRET_KEY=sb_secret_test" in env_text
    assert "VITE_SUPABASE_SECRET_KEY" not in env_text
    assert "VITE_SUPABASE_PUBLISHABLE_KEY=sb_publishable_test" in env_text


def test_local_cloud_env_loader_preserves_shell_override_and_parses_quotes(tmp_path, monkeypatch):
    (tmp_path / ".env.cloud.local").write_text("\n".join([
        "ERPSON_CLOUD_TEST_ENABLE=1", 'SUPABASE_URL="local-url"',
    ]) + "\n", encoding="utf-8")
    monkeypatch.setenv("ERPSON_CLOUD_TEST_ENABLE", "0")
    monkeypatch.delenv("SUPABASE_URL", raising=False)
    local_env.load_cloud_local_env(tmp_path)
    assert os.environ["ERPSON_CLOUD_TEST_ENABLE"] == "0"
    assert os.environ["SUPABASE_URL"] == "local-url"

def test_cloud_supervisor_accepts_validated_exact_project_configuration(tmp_path, monkeypatch):
    config = tmp_path / "gateway" / "config.json"
    config.parent.mkdir()
    config.write_text(json.dumps({"transport": "http", "source": "simulation",
        "backend_url": "http://127.0.0.1:8000"}), encoding="utf-8")
    env_file = tmp_path / ".env.cloud.local"
    env_file.write_text("\n".join([
        "ERPSON_CLOUD_TEST_ENABLE=1",
        "ERPSON_SUPABASE_PROJECT_REF=dycumykhciwzplyiqftz",
        "ERPSON_EXPECTED_DB_HOST=db.example.invalid",
        "SUPABASE_URL=https://dycumykhciwzplyiqftz.supabase.co",
        "SUPABASE_JWT_ISSUER=https://dycumykhciwzplyiqftz.supabase.co/auth/v1",
        "SUPABASE_JWT_AUDIENCE=authenticated",
        "DATABASE_URL=postgresql+psycopg://runtime:secret@db.example.invalid/app?sslmode=verify-full&sslrootcert=/ca.pem",
        "GATEWAY_TOKEN=" + "g" * 40,
        "GATEWAY_CONFIG=gateway/config.json",
        "VITE_SUPABASE_URL=https://dycumykhciwzplyiqftz.supabase.co",
        "VITE_SUPABASE_PUBLISHABLE_KEY=public-placeholder",
    ]) + "\n", encoding="utf-8")
    monkeypatch.setattr(cloud_demo, "ROOT", tmp_path)
    monkeypatch.setattr(cloud_demo, "ENV_FILE", env_file)
    values = cloud_demo.load_env()
    assert values["APP_ENV"] == "cloud_test"
    assert values["VITE_APP_ENV"] == "cloud"
    assert values["VITE_SIM_CONTROL_ENABLED"] == "true"


def test_cloud_preflight_requires_explicit_opt_in_and_does_not_connect():
    env = {key: value for key, value in os.environ.items() if not key.startswith(("ERPSON_", "SUPABASE_", "DATABASE_URL"))}
    result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/cloud_preflight.py")],
        cwd=ROOT, env=env, text=True, capture_output=True, check=False)
    assert result.returncode == 2
    assert "Set ERPSON_CLOUD_TEST_ENABLE=1" in result.stderr
    assert "no database access attempted" in result.stderr
    assert "DATABASE_URL" not in result.stderr


def test_cloud_demo_rejects_missing_or_wrong_project_before_start(monkeypatch, tmp_path):
    missing = tmp_path / "missing.env"
    monkeypatch.setattr(cloud_demo, "ENV_FILE", missing)
    with pytest.raises(RuntimeError, match="Missing .env.cloud.local"):
        cloud_demo.load_env()

    config = tmp_path / "cloud.env"
    config.write_text("\n".join([
        "ERPSON_CLOUD_TEST_ENABLE=1", "ERPSON_SUPABASE_PROJECT_REF=wrong-project",
        "ERPSON_EXPECTED_DB_HOST=host", "SUPABASE_URL=https://wrong-project.supabase.co",
        "SUPABASE_JWT_ISSUER=https://wrong-project.supabase.co/auth/v1",
        "SUPABASE_JWT_AUDIENCE=authenticated", "DATABASE_URL=postgresql://unused",
        "GATEWAY_TOKEN=not-a-real-token", "GATEWAY_CONFIG=unused.json",
        "VITE_SUPABASE_URL=https://wrong-project.supabase.co", "VITE_SUPABASE_PUBLISHABLE_KEY=placeholder",
    ]), encoding="utf-8")
    monkeypatch.setattr(cloud_demo, "ENV_FILE", config)
    with pytest.raises(RuntimeError, match="ERPSON_SUPABASE_PROJECT_REF must be"):
        cloud_demo.load_env()


def test_auth_user_provisioning_refuses_to_call_admin_api_without_service_role(monkeypatch, tmp_path):
    (tmp_path / ".env.cloud.local").write_text("", encoding="utf-8")
    monkeypatch.setattr(provision_phase22_auth_users, "ROOT", tmp_path)
    monkeypatch.setenv("ERPSON_CLOUD_TEST_ENABLE", "1")
    monkeypatch.setenv("ERPSON_SUPABASE_PROJECT_REF", "dycumykhciwzplyiqftz")
    monkeypatch.setenv("SUPABASE_URL", "https://dycumykhciwzplyiqftz.supabase.co")
    monkeypatch.delenv("SUPABASE_SERVICE_ROLE_KEY", raising=False)
    monkeypatch.delenv("SUPABASE_SECRET_KEY", raising=False)
    with pytest.raises(RuntimeError, match="SUPABASE_SECRET_KEY.*legacy SUPABASE_SERVICE_ROLE_KEY"):
        provision_phase22_auth_users.require_config()


def test_gateway_cloud_http_mode_never_falls_back_to_demo_token(monkeypatch, tmp_path):
    config_path = tmp_path / "gateway.json"
    queue_path = tmp_path / "queue.sqlite3"
    config_path.write_text(json.dumps({
        "transport": "http", "backend_url": "http://127.0.0.1:8000",
        "sqlite_path": str(queue_path),
    }), encoding="utf-8")
    monkeypatch.setenv("APP_ENV", "cloud_test")
    monkeypatch.delenv("GATEWAY_TOKEN", raising=False)
    with pytest.raises(RuntimeError, match="GATEWAY_TOKEN is required"):
        run_http_gateway(str(config_path))
    assert not queue_path.exists()
