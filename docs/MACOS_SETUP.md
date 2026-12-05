# macOS / Apple Silicon yerel demo kurulumu

macOS terminalinde Python 3.11+ ve Node.js 20+ kurulu olmalıdır. Apple Silicon (M1/M2/M3) için native arm64 Python/Node tercih edilir. Kurulum internet erişimi gerektirir.

```bash
cd /path/to/ERP-SON
bash start-demo.sh
```

UI: <http://localhost:5173> · API docs: <http://localhost:8000/docs> · simulator API: <http://localhost:8001/docs> · OPC UA: `opc.tcp://localhost:4840/freeopcua/server/`. Viewer demo token `demo-viewer-token`.

Durdur: `bash stop-demo.sh`. Loglar `.demo-logs/`. Demo DB `industrial_erp.db`, gateway durable queue `gateway-data/gateway.sqlite3`.

Port çakışması varsa süreçleri durdurup serbest portlarla servisleri manuel başlatın; start script portları `.env` üzerinden tam yönetmiyor. SQLite demo için; production PostgreSQL/TLS/kimlik yönetimi gerekir. macOS demo Apple Silicon üzerinde bu oturumda çalıştırılarak doğrulanmış değildir.
