# Windows setup and Gateway delivery status

## Local demo — not a Windows Service

Requirements: Python 3.11+, Node.js 20+ with npm, PowerShell 5.1 or 7. From repository root:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\start-demo.ps1
```

The script starts local API, simulator, Vite UI, and Python Gateway as child processes. It uses a local SQLite application database and gateway queue. UI `http://localhost:5173`, backend `http://localhost:8000/docs`, simulator `http://localhost:8001/docs`, OPC UA simulator `opc.tcp://localhost:4840/freeopcua/server/`. Demo token `demo-viewer-token` is local-only. Stop in another PowerShell window using `./stop-demo.ps1`; inspect `.demo-logs` if startup fails.

This command is not a service installer, desktop app, production gateway or secure plant configuration. The Windows script has not been executed in this engineering environment.

## Deliverables status

- Python Gateway Core: source exists.
- Desktop UI: not implemented.
- Windows Service and authorized IPC: not implemented.
- `FactoryGateway.exe`, `GatewayService.exe`, installer: not generated.
- PyInstaller/Inno Setup workflow: not added.
- Windows service lifecycle, queue sharing/locking, OPC UA simulator connection and uninstall retention: not tested.
- Real PLC or MQTT transfer from Windows: not tested.

No instruction below claims that the project has been built or run on Windows. A future reproducible build should use a manually triggered Windows CI workflow, pinned toolchain/dependencies, artifact provenance, code-signing decision, and actual Windows install/uninstall/service tests. Do not let UI and service concurrently write the SQLite queue without an explicit single-writer/IPC design.

## Safety

Do not configure a real PLC until the approved endpoint/certificate/node list is available and read-only access is proven. Do not expose PLC to internet, disable OPC UA certificate checking, add output writes, or use demo credentials in a factory.
