#!/usr/bin/env python3
"""Real Supabase password-grant/JWT and ERP tenant-isolation smoke test.

Only pre-provisioned synthetic A/B users are used. Tokens and credentials stay in memory;
reports contain role labels, HTTP statuses, booleans and timings only.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import httpx

REF = "dycumykhciwzplyiqftz"
EXPECTED = {"a": "phase22-int-tenant-a", "b": "phase22-int-tenant-b"}


def main() -> int:
    base = os.environ.get("SUPABASE_URL", "").rstrip("/")
    api = os.environ.get("ERPSON_API_URL", "http://127.0.0.1:8000").rstrip("/")
    key = os.environ.get("ERPSON_CLOUD_TEST_PUBLISHABLE_KEY", "")
    users = {role: (os.environ.get(f"ERPSON_CLOUD_TEST_{role.upper()}_EMAIL", ""),
                    os.environ.get(f"ERPSON_CLOUD_TEST_{role.upper()}_PASSWORD", "")) for role in ("a", "b")}
    report_path = Path(os.environ.get("ERPSON_CLOUD_AUTH_REPORT", "/tmp/cloud-auth-report.json"))
    report = {"test": "supabase_auth_jwt_tenant_isolation", "project_ref": REF,
              "duration_seconds": 0.0, "login": {"a": False, "b": False},
              "tenant_isolation": {"a_only_a": False, "b_only_b": False},
              "http_statuses": {}, "secrets_written": False, "passed": False}
    started = time.monotonic()
    try:
        if base != f"https://{REF}.supabase.co" or not key or any(not all(pair) for pair in users.values()):
            raise RuntimeError("required auth smoke configuration is missing or targets another project")
        with httpx.Client(timeout=20, follow_redirects=False) as client:
            for role in ("a", "b"):
                email, password = users[role]
                login = client.post(f"{base}/auth/v1/token", params={"grant_type": "password"},
                                    headers={"apikey": key}, json={"email": email, "password": password})
                report["http_statuses"][f"auth_{role}"] = login.status_code
                if login.status_code != 200:
                    raise RuntimeError(f"synthetic user {role.upper()} sign-in failed (HTTP {login.status_code})")
                token = login.json().get("access_token")
                if not isinstance(token, str) or not token:
                    raise RuntimeError(f"synthetic user {role.upper()} response did not contain an access token")
                report["login"][role] = True
                response = client.get(f"{api}/api/tenants", headers={"Authorization": f"Bearer {token}"})
                report["http_statuses"][f"erp_tenants_{role}"] = response.status_code
                if response.status_code != 200:
                    raise RuntimeError(f"ERP rejected synthetic user {role.upper()} JWT (HTTP {response.status_code})")
                visible = {str(item.get("id")) for item in response.json() if isinstance(item, dict)}
                own, other = EXPECTED[role], EXPECTED["b" if role == "a" else "a"]
                exact = own in visible and other not in visible
                report["tenant_isolation"][f"{role}_only_{role}"] = exact
                if not exact:
                    raise RuntimeError(f"tenant scope assertion failed for synthetic user {role.upper()}")
        report["passed"] = True
    except Exception as exc:
        # Restrict exception text to our own fixed messages and status numbers; never serialize
        # HTTP bodies, request URLs, credentials or JWTs.
        report["failure"] = type(exc).__name__
    finally:
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
        print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
