"""Run cloud read-only verification and serve the API from the same bounded engine.

The preflight must complete before Uvicorn accepts requests. On success its checked-in
connection stays in the API's QueuePool; on failure the process exits without workload.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def main() -> int:
    if os.getenv("ERPSON_CLOUD_STARTUP_PREFLIGHT") != "1":
        print("Integrated cloud startup requires ERPSON_CLOUD_STARTUP_PREFLIGHT=1.", file=sys.stderr)
        return 2
    # The database engine is imported only by cloud_preflight.main(), after these
    # values are in place. It is then reused by the FastAPI app in this process.
    os.environ["ERPSON_DB_PROCESS_LABEL"] = "cloud_api"
    from backend.scripts.cloud_preflight import main as run_preflight

    status = run_preflight(dispose_engine=False, preserve_api_identity=True)
    if status != 0:
        return status

    import uvicorn

    uvicorn.run("backend.app.main:app", host="127.0.0.1", port=8000,
        log_level="warning", access_log=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
