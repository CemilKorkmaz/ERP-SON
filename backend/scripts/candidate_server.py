"""Child process for the isolated candidate launcher. No implicit demo/local fallback."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys
from urllib.parse import urlsplit

from fastapi.staticfiles import StaticFiles
from fastapi.responses import JSONResponse
from starlette.middleware.trustedhost import TrustedHostMiddleware
from sqlalchemy import text

from backend.scripts import supabase_activate as activate
from backend.scripts import supabase_candidate as candidate
from backend.scripts import candidate_release as release


def child_settings(env):
    flags={"APP_ENV":"production","MQTT_INGESTION_ENABLED":"false","SIM_CONTROL_ENABLED":"false",
           "ERPSON_DB_POOL_SIZE":str(activate.POOL_SIZE),"ERPSON_DB_MAX_OVERFLOW":"0",
           "SUPABASE_JWT_AUDIENCE":"authenticated"}
    if any(env.get(k)!=v for k,v in flags.items()):
        raise activate.ActivationError("isolated_production_flags_required")
    # Child must receive explicit allowlisted settings, never silently pick up a
    # legacy/demo startup switch or libpq route override.
    forbidden=("SUPABASE_SERVICE_ROLE_KEY","ERPSON_CLOUD_TEST_ENABLE","ERPSON_DISPOSABLE_PG_E2E",
               "PGHOSTADDR","PGSERVICE","PGSERVICEFILE","AUTHORIZED_GATEWAYS","GATEWAY_TOKEN",
               "ERPSON_TEST_DB_RTT_MS","MQTT_ACK_SECRETS")
    if any(env.get(k) for k in forbidden):
        raise activate.ActivationError("legacy_or_demo_environment_forbidden")
    config=candidate.validate(dict(project_ref=env.get("ERPSON_CANDIDATE_REF",""),
        url=env.get("SUPABASE_URL",""),db_host=env.get("ERPSON_CANDIDATE_DB_HOST",""),
        publishable=env.get("ERPSON_CANDIDATE_PUBLISHABLE_KEY",""),
        secret=env.get("SUPABASE_SECRET_KEY",""),database_url=env.get("DATABASE_URL",""),
        ca=env.get("ERPSON_CANDIDATE_CA","")))
    activate.guard(config,parent=False)
    origin=activate.validate_origin(env.get("ERPSON_CANDIDATE_ORIGIN",""))
    port=activate.validate_port(int(env.get("ERPSON_CANDIDATE_PORT","0")))
    if env.get("SUPABASE_JWT_ISSUER")!=config.url+"/auth/v1" or env.get("SUPABASE_AUTH_INVITE_REDIRECT_URL")!=origin:
        raise activate.ActivationError("candidate_auth_configuration_mismatch")
    # Check the exact SQLAlchemy URL that the active engine will consume.
    from sqlalchemy.engine import make_url
    url=make_url(config.database_url)
    if url.drivername!="postgresql+psycopg" or url.query.get("sslmode")!="verify-full" or url.query.get("sslrootcert")!=config.ca:
        raise activate.ActivationError("explicit_runtime_tls_required")
    dist=Path(env.get("ERPSON_CANDIDATE_DIST",""))
    ready=Path(env.get("ERPSON_CANDIDATE_READY_FILE",""))
    if (not dist.is_absolute() or not ready.is_absolute() or ready.exists()
            or ready.is_symlink() or not dist.resolve().is_relative_to(ready.parent.resolve())
            or ready.resolve().is_relative_to(dist.resolve())):
        raise activate.ActivationError("invalid_candidate_work_directory")
    activate.verify_frontend(config,dist)
    return config,origin,port,dist,ready


def mount_frontend(app,dist,origin,info=None):
    host=urlsplit(origin).hostname
    app.add_middleware(TrustedHostMiddleware,allowed_hosts=[host,"localhost","127.0.0.1"])
    # No publicly exposed interactive API docs in the candidate distribution.
    app.router.routes[:]=[route for route in app.router.routes
                         if getattr(route,"path",None) not in ("/docs","/docs/oauth2-redirect","/redoc","/openapi.json")]
    if info is not None:
        @app.get("/api/deployment/info",include_in_schema=False)
        def deployment_info():
            return JSONResponse(info,headers={"Cache-Control":"no-store"})
    app.mount("/",StaticFiles(directory=dist,html=True),name="candidate_frontend")


async def run_server(app,port,ready):
    import uvicorn
    server=uvicorn.Server(uvicorn.Config(app,host="127.0.0.1",port=port,log_level="warning",
        access_log=False,proxy_headers=True,forwarded_allow_ips="127.0.0.1",workers=1))
    task=asyncio.create_task(server.serve())
    while not server.started:
        if task.done():
            await task
            return 2
        await asyncio.sleep(.05)
    # The marker is outside the web root and is created only when Uvicorn has
    # actually bound its own listening socket and startup completed.
    with ready.open("x",encoding="utf-8") as stream:
        stream.write("ready\n")
    await task
    return 0


def main():
    try:
        config,origin,port,dist,ready=child_settings(os.environ)
        info=None
        expected=os.getenv("ERPSON_CANDIDATE_ARTIFACT_SHA256")
        if expected is not None:
            actual=release.artifact_digest(release.inventory(dist))
            if actual!=expected:
                raise activate.ActivationError("service_artifact_digest_mismatch")
            info={"project_ref":config.project_ref,"artifact_sha256":actual}
        # Fresh read-only guard after frontend build, before importing the ERP
        # global engine. Phase 2 protected cloud-test preflight is not relaxed.
        activate.runtime_preflight(config)
        from backend.app.main import app,engine
        with engine.connect() as conn:
            if tuple(conn.execute(text("SELECT current_user,current_database()")).one())!=("erp_runtime","postgres"):
                raise activate.ActivationError("application_engine_identity_mismatch")
        mount_frontend(app,dist,origin,info)
        return asyncio.run(run_server(app,port,ready))
    except Exception:
        print("candidate_server_failed",file=sys.stderr)
        return 2


if __name__=="__main__":
    raise SystemExit(main())
