$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    python -c "import sys; sys.exit(sys.version_info < (3,11))"
    if ($LASTEXITCODE) { throw 'Python 3.11+ required' }
    $py = '.\.demo-venv\Scripts\python.exe'
    if (!(Test-Path $py)) {
        python -m venv .demo-venv
        if ($LASTEXITCODE) { throw 'Cannot create demo environment' }
    }
    & $py -m pip install -q -r backend/requirements.txt
    if ($LASTEXITCODE) { throw 'Dependency installation failed' }
    & $py -m scripts.local_demo start
    if ($LASTEXITCODE) { throw 'Demo failed. Check .demo-logs' }
} finally { Pop-Location }
