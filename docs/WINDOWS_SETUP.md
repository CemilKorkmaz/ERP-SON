# Windows yerel demo kurulumu

Ön koşullar: Python 3.11+ (PATH'e ekli), Node.js 20+ (npm dahil), PowerShell 5.1 veya PowerShell 7. PowerShell `make` gerektirmez. İlk çalıştırmada PyPI/npm'den paket indirileceği için internet gerekir.

```powershell
cd C:\path\to\ERP-SON
# Script execution engellenirse yalnızca mevcut terminalde izin verin:
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\start-demo.ps1
```

UI `http://localhost:5173`, API docs `http://localhost:8000/docs`, Simulator API `http://localhost:8001/docs`, OPC UA `opc.tcp://localhost:4840/freeopcua/server/`. Viewer token: `demo-viewer-token` (yerel demo only). Startup Alembic migration'ını çalıştırır. Phase 1 telemetry DB mevcutsa eski satırlar `legacy_telemetry_archive` içinde korunur; uygulama yeni tenant-scoped telemetry tablosunu kullanır. Önce DB yedeği alın. Demo HTTP app-ACK path kullanır; gateway OPC UA okur ve SQLite queue'da saklar.

Durdurma: yeni PowerShell penceresinde `./stop-demo.ps1`. Loglar `.demo-logs\` altında. SQLite gateway kuyruğu `gateway-data\gateway.sqlite3`; demo DB `industrial_erp.db`.

Sorun giderme: `python --version`, `node --version`, `npm --version`; 8000/8001/4840/5173 portlarının boş olduğunu doğrulayın. İlk kurulum tzdata'yı requirements ile yükler. Windows Service, GUI, EXE ve installer bu branch'te oluşturulmamıştır/Windows üzerinde test edilmemiştir. Tesis kullanımı için demo token ve config'i kullanmayın.
