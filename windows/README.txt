ForgeOS Gateway - Phase 4.1.3
Windows x64 simulation-only prototype, not production-ready.
GUI: open UI\ForgeOS-Gateway-UI.exe (keep the complete package intact).
The GUI uses a separate %LOCALAPPDATA%\ForgeOS\demo-ui profile and the same packaged CLI.
Start the local simulator (4840) and local API (8000) separately, then click Baslat.
Ayarlar: edit loopback OPC UA/API ports (1-65535) and polling interval (1-60 seconds).
Machine/tag mappings are displayed read-only in this simulation prototype.
Settings are saved atomically only while the worker is stopped; endpoint changes also require an empty outbound and error queue.
Existing profiles remain compatible. Changing ports does not start a new simulator/API; arrange the local services separately.
CLI equivalent: update-demo --config <existing config> --opcua-port 4840 --api-port 8000 --poll-interval 2
Durdur or window close requests cooperative shutdown. Wait for verification; never delete the queue.
The API indicator measures local API accessibility, not cloud delivery; furnace values are last backend snapshots.
Counters are actual worker session metrics; stale or missing metrics display a dash.
No installer, Windows service, production credentials, real PLC or cloud configuration.

Legacy console commands:
Extract the whole ZIP. Keep ForgeOS-Gateway.exe and _internal together.
Open PowerShell inside the extracted folder:
.\ForgeOS-Gateway.exe self-test
.\ForgeOS-Gateway.exe init-demo --config "$env:LOCALAPPDATA\ForgeOS\demo\config.json"
.\ForgeOS-Gateway.exe check-config --config "$env:LOCALAPPDATA\ForgeOS\demo\config.json"
.\ForgeOS-Gateway.exe run --config "$env:LOCALAPPDATA\ForgeOS\demo\config.json" --stop-file "$env:LOCALAPPDATA\ForgeOS\demo\stop.request"

Run requires a separate local simulator (OPC UA port 4840) and local ForgeOS API (port 8000).
It uses an isolated demo queue and local demo token only. No real PLC or cloud connection.
To request a graceful stop from another terminal, create the stop.request file:
New-Item "$env:LOCALAPPDATA\ForgeOS\demo\stop.request" -ItemType File
Remove only that stop request file after the process has exited, before next run.
Never delete the queue database to recover from a failed connection.
This unsigned developer build is not a Windows service, installer, or production gateway.
