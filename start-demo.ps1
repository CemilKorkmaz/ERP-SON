$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
if (-not (Get-Command python -ErrorAction SilentlyContinue)) { throw 'Python 3.11+ is required.' }
if ((python -c "import sys; print(int(sys.version_info >= (3,11)))") -ne '1') { throw 'Python 3.11+ is required.' }
if (-not (Get-Command node -ErrorAction SilentlyContinue)) { throw 'Node.js 20+ is required.' }
if ((node -e "process.stdout.write(String(Number(process.versions.node.split('.')[0]) >= 20))") -ne 'true') { throw 'Node.js 20+ is required.' }
if (-not (Test-Path '.venv')) { python -m venv .venv }
$py = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
$pip = Join-Path $PSScriptRoot '.venv\Scripts\pip.exe'
& $pip install -q -r backend/requirements.txt
$env:APP_ENV = 'local'
if (-not $env:DATABASE_URL) { $env:DATABASE_URL = 'sqlite:///./industrial_erp.db' }
$alembic = Join-Path $PSScriptRoot '.venv\Scripts\alembic.exe'
& $alembic upgrade head
if (-not (Test-Path 'frontend\node_modules')) { Push-Location frontend; npm install; Pop-Location }
New-Item -ItemType Directory -Force .demo-logs, .demo-pids, gateway-data | Out-Null
$config = Get-Content gateway/config.example.json -Raw | ConvertFrom-Json
$config.transport = 'http'; $config.backend_url = 'http://127.0.0.1:8000'; $config.endpoint = 'opc.tcp://127.0.0.1:4840/freeopcua/server/'; $config.sqlite_path = 'gateway-data/gateway.sqlite3'
$config | ConvertTo-Json -Depth 20 | Set-Content .demo-gateway.json -Encoding ascii
function Start-DemoProcess($name, $exe, $arguments, $workingDir=$PSScriptRoot) {
  $out = Join-Path $PSScriptRoot ".demo-logs\$name.log"
  $err = Join-Path $PSScriptRoot ".demo-logs\$name.err.log"
  $proc = Start-Process -FilePath $exe -ArgumentList $arguments -WorkingDirectory $workingDir -PassThru -WindowStyle Hidden -RedirectStandardOutput $out -RedirectStandardError $err
  $proc.Id | Set-Content (Join-Path $PSScriptRoot ".demo-pids\$name.pid")
}
Start-DemoProcess 'backend' $py '-m uvicorn app.main:app --app-dir backend --host 0.0.0.0 --port 8000'
Start-DemoProcess 'simulator' $py '-m uvicorn simulator.app:app --host 0.0.0.0 --port 8001'
Start-DemoProcess 'frontend' 'npm.cmd' 'run dev -- --host 0.0.0.0' (Join-Path $PSScriptRoot 'frontend')
Write-Host 'Waiting for backend and OPC UA simulator...'
$ready = $false
for ($i=0; $i -lt 30; $i++) { try { Invoke-RestMethod http://127.0.0.1:8001/health | Out-Null; Invoke-RestMethod http://127.0.0.1:8000/health | Out-Null; $ready=$true; break } catch { Start-Sleep 1 } }
if (-not $ready) { throw 'Services did not become ready. Inspect .demo-logs.' }
Start-DemoProcess 'gateway' $py 'gateway/core.py --config .demo-gateway.json'
Write-Host "ERP: http://localhost:5173`nBackend docs: http://localhost:8000/docs`nSimulator control: http://localhost:8001/docs`nDemo viewer token (local only): demo-viewer-token`nStop: .\stop-demo.ps1"
