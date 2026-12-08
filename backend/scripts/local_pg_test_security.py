"""Strict TLS exception used only by disposable local PostgreSQL regression databases."""
from __future__ import annotations

import os
from sqlalchemy.engine import make_url


def is_disposable_ci_pg_url(url, expected_role: str) -> bool:
    if os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1" or expected_role not in {
        "erp_cloud_ci_runtime", "erp_cloud_ci_cleanup", "erp_fixture"
    }:
        return False
    if url.host not in {"localhost", "127.0.0.1", "::1"}:
        return False
    if not str(url.database or "").startswith("ci_role_e2e_") or dict(url.query).get("sslmode") != "disable":
        return False
    try:
        admin = make_url(os.getenv("ERPSON_CI_ROLE_TEST_URL", ""))
    except Exception:
        return False
    return (admin.host == url.host and admin.port == url.port
            and admin.database == "erp_phase231" and admin.username == "postgres")
