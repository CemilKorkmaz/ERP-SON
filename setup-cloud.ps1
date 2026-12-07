$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$venvPython = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
$python = if (Test-Path $venvPython) { $venvPython } else { (Get-Command python -ErrorAction Stop).Source }
& $python -c "import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)"
if ($LASTEXITCODE -ne 0) { throw 'Python 3.11+ is required.' }
& $python -c "import psycopg, sqlalchemy" 2>$null
if ($LASTEXITCODE -ne 0) { throw 'Install backend requirements first: python -m pip install -r backend/requirements.txt' }
& $python backend/scripts/setup_cloud.py
exit $LASTEXITCODE
