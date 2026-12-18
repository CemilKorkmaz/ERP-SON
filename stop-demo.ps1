$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    & .\.demo-venv\Scripts\python.exe -m scripts.local_demo stop
    if ($LASTEXITCODE) { throw 'Check demo processes before restarting' }
} finally { Pop-Location }
