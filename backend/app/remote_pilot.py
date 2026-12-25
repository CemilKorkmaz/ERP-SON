"""Single-origin HTTPS pilot. Ingress must terminate TLS and restrict direct port access."""
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import Request
from fastapi.responses import Response
from fastapi.staticfiles import StaticFiles
from sqlalchemy.engine import make_url
from starlette.middleware.trustedhost import TrustedHostMiddleware

panel = Path("/srv/panel")
origin = os.environ.get("ERPSON_PUBLIC_ORIGIN") or os.environ["RENDER_EXTERNAL_URL"]
os.environ["ERPSON_PUBLIC_ORIGIN"] = origin
project = os.environ["SUPABASE_URL"]
if not re.fullmatch(r"https://[a-z0-9.-]+", origin):
    raise RuntimeError("Set the exact public HTTPS origin without a trailing slash")
if not re.fullmatch(r"https://[a-z0-9]{20}\.supabase\.co", project):
    raise RuntimeError("Invalid Supabase project origin")
if project != Path("/srv/panel-origin").read_text().strip():
    raise RuntimeError("Panel and server project mismatch")
db = make_url(os.environ["DATABASE_URL"])
ref = urlsplit(project).hostname.split(".")[0]
direct = db.username == "erp_runtime" and db.host == "db." + urlsplit(project).hostname
session = (db.username == "erp_runtime." + ref and db.port == 5432
           and db.host == "aws-1-eu-west-1.pooler.supabase.com")
if (db.drivername != "postgresql+psycopg" or not (direct or session)
        or db.database != "postgres"
        or db.query.get("sslmode") != "verify-full"
        or set(db.query) - {"sslmode", "sslrootcert", "application_name"}):
    raise RuntimeError("Expected restricted, certificate-verified test database and restricted role")
if session:
    import tempfile
    with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".crt") as ca:
        ca.write(os.environ["SUPABASE_CA_PEM"])
    db = db.update_query_dict({"sslrootcert": ca.name})
    os.environ["DATABASE_URL"] = db.render_as_string(hide_password=False)
if os.getenv("SUPABASE_JWT_ISSUER", project + "/auth/v1") != project + "/auth/v1":
    raise RuntimeError("Unexpected JWT issuer")
if os.getenv("SUPABASE_JWT_AUDIENCE", "authenticated") != "authenticated":
    raise RuntimeError("Unexpected JWT audience")
os.environ.update(APP_ENV="production", MQTT_INGESTION_ENABLED="false", SIM_CONTROL_ENABLED="false",
                  ERPSON_DB_POOL_SIZE="3", ERPSON_DB_MAX_OVERFLOW="0")
from .main import app
from .management import router

from .mes import router as mes_router

from .stock import router as stock_router

app.include_router(router)
app.include_router(mes_router)
app.include_router(stock_router)
from .purchasing import router as purchasing_router
app.include_router(purchasing_router)
from .operations import router as operations_router
app.include_router(operations_router)
from .finance import router as finance_router
app.include_router(finance_router)

app.add_middleware(TrustedHostMiddleware, allowed_hosts=[urlsplit(origin).hostname])
allowed = {"/api/gateway/update-report", "/api/gateway/verify", "/api/gateway/heartbeat", "/api/telemetry/ingest/batch"}
reads = {"/api/gateway/health", "/api/tenants", "/api/factories", "/api/machines",
         "/api/telemetry/history", "/api/alarms", "/live", "/ready"}


@app.middleware("http")
async def pilot_surface(request: Request, call_next):
    path = request.url.path
    if request.method in ("GET", "HEAD"):
        permitted = path in reads or path in ("/", "/index.html") or path.startswith("/assets/")
    else:
        permitted = request.method == "POST" and path in allowed
    if request.method == "GET" and re.fullmatch(r"/api/management/[a-zA-Z0-9-]{1,36}", path):
        permitted = True
    if request.method == "POST" and re.fullmatch(r"/api/management/[a-zA-Z0-9-]{1,36}/draft", path):
        permitted = True
    if request.method in ("GET", "POST") and re.fullmatch(r"/api/(?:mes|stock|purchases|operations|finance)/[a-zA-Z0-9-]{1,36}/[a-zA-Z0-9-]{1,36}", path):
        permitted = True
    if not permitted:
        return Response(status_code=404)
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; "
        "style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self' "
        + project + " " + origin.replace("https://", "wss://"))
    if path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    return response


app.mount("/", StaticFiles(directory=panel, html=True), name="panel")
