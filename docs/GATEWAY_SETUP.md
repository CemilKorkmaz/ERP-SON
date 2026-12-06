# Factory Gateway core setup and status

## What exists

`gateway/core.py` is a Python gateway core, not a desktop application. It includes OPC UA read polling, a SQLite WAL/FULL store-and-forward queue, HTTP commit-ACK delivery for local demo, MQTT QoS delivery/ACK handling, queue identity checks, and acknowledgement verification. `gateway/config.example.json` is an example mapping for the local simulator; it is not a site configuration. Physical PLC writes/control/reset do not exist and must not be added.

## Local simulator demo

Prerequisites: Python 3.11+, Node.js 20+, package access. From repository root:

macOS/Linux:
```bash
bash start-demo.sh
```

Windows PowerShell:
```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\start-demo.ps1
```

The scripts create `.demo-gateway.json` using a local HTTP endpoint, run the OPC UA simulator and local API, and store gateway queue in `gateway-data/gateway.sqlite3`. Viewer token and simulator controls are demo-only. Stop with `bash stop-demo.sh` or `./stop-demo.ps1`. These scripts have not been run on Windows/macOS in this report session; only the Python test suite and build checks ran here.

## MQTT configuration boundary

The example JSON shows a demo loopback broker and topic path. The actual local Compose Mosquitto config allows unauthenticated demo access and is not safe for production. Production requires:

- TLS with certificate validation, broker credentials/cert identity, strict per-gateway publish/subscribe topic ACL.
- Allowlisted tenant/factory/gateway identity and provisioned per-gateway ACK signing secret in a secret manager.
- Restricted network placement; no broker or PLC endpoint publicly exposed.
- ACK accepted only after committed transaction, receipt/message identity verification, and authorized worker access.
- Recorded tests for broker outage, worker commit-before-ACK crash, PostgreSQL outage, duplicate QoS delivery and queue recovery.

No real broker, TLS, ACL or end-to-end ACK test has been performed. The repository tests exercise mocked/unit ACK behavior only.

## Queue operations and Windows limitations

SQLite durable queue code exists, but no 10-minute or restart/outage performance figures have been measured. No queue drain/latency/loss rate is reported. There is no Gateway Desktop UI, Background Service, credential vault integration, IPC interface, OPC UA node browser, Windows EXE, installer or service install/uninstall script. Do not treat `start-demo.ps1` as a Windows Service.

A field gateway must not be installed until the server, broker, secret rotation, queue capacity, local disk protection, recovery, and read-only PLC commissioning are validated. See `docs/WINDOWS_SETUP.md` and `docs/PHASE2_1_TECHNICAL_REPORT.md`.
