"""Minimal loader for the ignored local cloud-test env file; never echoes values."""
from __future__ import annotations

import os
from pathlib import Path


def load_cloud_local_env(root: Path) -> None:
    """Load KEY=VALUE settings from .env.cloud.local without overriding shell secrets.

    Quoting is optional. Inline comments are intentionally not interpreted, so values
    containing ``#`` remain intact; operators should not wrap values with shell syntax.
    """
    path = root / ".env.cloud.local"
    if not path.is_file():
        return
    for line_no, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if not key or not key.replace("_", "").isalnum() or key[0].isdigit():
            raise RuntimeError(f"Invalid environment key in .env.cloud.local at line {line_no}.")
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        os.environ.setdefault(key, value)
