ForgeOS Gateway 0.1.0 - Phase 4.1.1
Windows x64 console prototype, not production-ready.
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
This unsigned developer build is not a Windows service, installer, GUI, or production gateway.
