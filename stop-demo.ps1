Set-Location $PSScriptRoot
foreach ($name in @('gateway','frontend','simulator','backend')) {
  $file = Join-Path $PSScriptRoot ".demo-pids\$name.pid"
  if (Test-Path $file) {
    $id = [int](Get-Content $file)
    try { Stop-Process -Id $id -Force -ErrorAction Stop; Write-Host "Stopped $name ($id)" } catch { Write-Warning "Could not stop $name ($id): $_" }
    Remove-Item $file -ErrorAction SilentlyContinue
  }
}
