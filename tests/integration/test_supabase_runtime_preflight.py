"""Explicitly gated, read-only check of the real SQLAlchemy runtime connection."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1":
    pytest.skip("Cloud DB integration is opt-in; no remote connection attempted.", allow_module_level=True)

pytestmark = pytest.mark.cloud_db


def test_fastapi_runtime_dsn_reaches_only_the_authorized_supabase_project():
    result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/cloud_preflight.py")],
        cwd=ROOT, env=os.environ.copy(), text=True, capture_output=True, check=False)
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["ok"] is True
    assert report["project_ref"] == "dycumykhciwzplyiqftz"
    assert report["alembic_revision"] == "91485b87d171"
    assert report["runtime_role"] == "erp_runtime"
    assert report["runtime_is_superuser"] is False
    assert report["runtime_bypasses_rls"] is False
    assert report["table_select_probe"] is True
    assert report["application_tables_visible"] == 29
    assert report["writes_performed"] is False
    assert report["migrations_run"] is False
